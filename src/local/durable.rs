// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! The write operations of a [`LocalFileSystem`] with fsync enabled, on the directory handles of
//! [`dir_cache`]: every entry change is recorded on its directory before it becomes visible, and
//! every handle on the changed chains that still owes an fsync gets one before the operation
//! returns, also when it fails.

use std::ffi::{OsStr, OsString};

use nix::errno::Errno;

#[cfg(test)]
use super::dir_cache::Refusal;
use super::dir_cache::{self, CreateStaging, DirCache, DirError, DirHandle};
use super::*;

/// Errors of one attempt of an operation: a stale handle (the operation is retried) or a final
/// error.
enum Attempt {
    Stale(Arc<DirHandle>),
    Failed(crate::Error),
}

impl From<DirError> for Attempt {
    fn from(e: DirError) -> Self {
        match e {
            DirError::Stale { dir } => Self::Stale(dir),
            e => Self::Failed(e.into()),
        }
    }
}

impl From<crate::Error> for Attempt {
    fn from(e: crate::Error) -> Self {
        Self::Failed(e)
    }
}

impl From<Error> for Attempt {
    fn from(e: Error) -> Self {
        Self::Failed(e.into())
    }
}

impl From<DirError> for crate::Error {
    fn from(e: DirError) -> Self {
        match e {
            // A second attempt from the root still found the directory gone.
            DirError::Stale { dir } => Error::NotFound {
                source: io::Error::from(ErrorKind::NotFound),
                path: dir.path().to_path_buf(),
            },
            DirError::Open { dir, source } if source.kind() == ErrorKind::NotFound => {
                Error::NotFound { source, path: dir }
            }
            DirError::Open { dir, source } => Error::UnableToOpenFile { source, path: dir },
            DirError::Create { dir, source } => Error::UnableToCreateDir { source, path: dir },
            DirError::Sync { dir, source } => Error::UnableToSyncFile { source, path: dir },
            DirError::RootParentSync { dir, source } => {
                Error::UnableToSyncRootParent { source, path: dir }
            }
        }
        .into()
    }
}

/// Retries an operation makes at most, beyond one per directory on its chain (a cascade of
/// removed ancestors evicts one per retry), so an operation ends if a directory looks removed on
/// every attempt.
const MAX_RETRIES: usize = 16;

/// Runs `op`, an operation on chains `depth` directories long at most, retrying it from the root
/// each time it finds a cached directory removed. A handle is evicted at most once per operation;
/// a fresh one found removed is another removal.
fn retrying<T>(
    cache: &DirCache,
    depth: &std::path::Path,
    mut op: impl FnMut() -> Result<T, Attempt>,
) -> Result<T> {
    let limit = depth.components().count() + MAX_RETRIES;
    let mut evicted: Vec<Arc<DirHandle>> = Vec::new();
    loop {
        match op() {
            Ok(value) => return Ok(value),
            Err(Attempt::Failed(e)) => return Err(e),
            Err(Attempt::Stale(dir)) => {
                if evicted.len() >= limit || evicted.iter().any(|seen| Arc::ptr_eq(seen, &dir)) {
                    return Err(DirError::Stale { dir }.into());
                }
                cache.evict(&dir);
                evicted.push(dir);
            }
        }
    }
}

/// `e` from an entry operation through `dir`: a stale `dir` to retry, or `other`.
fn entry_error(
    cache: &DirCache,
    dir: &Arc<DirHandle>,
    e: Errno,
    other: impl FnOnce(io::Error) -> Error,
) -> Attempt {
    cache
        .stale(dir, e)
        .map(Attempt::from)
        .unwrap_or_else(|| other(e.into()).into())
}

/// The parent directory of `path` relative to the store root, and its file name.
fn split<'a>(
    cache: &DirCache,
    path: &'a std::path::Path,
) -> Result<(&'a std::path::Path, &'a OsStr)> {
    cache.split(path).ok_or_else(|| {
        Error::UnableToOpenFile {
            source: io::Error::from(ErrorKind::InvalidInput),
            path: path.to_path_buf(),
        }
        .into()
    })
}

fn last(chain: &[Arc<DirHandle>]) -> &Arc<DirHandle> {
    chain.last().expect("the root is always present")
}

/// The handles down to the existing directory `rel`; a missing one is reported as `path` not found.
fn resolve_existing(
    cache: &DirCache,
    best_effort_root: bool,
    rel: &std::path::Path,
    path: &std::path::Path,
) -> Result<Vec<Arc<DirHandle>>, Attempt> {
    cache
        .resolve(rel, false, best_effort_root)
        .map_err(|e| match e {
            DirError::Open { source, .. } if source.kind() == ErrorKind::NotFound => {
                Error::NotFound {
                    path: path.to_path_buf(),
                    source,
                }
                .into()
            }
            e => e.into(),
        })
}

/// The handles down to `rel`, the destination directory of a copy or rename of `from`, made only
/// when `from` exists so a missing source leaves no directories behind.
fn resolve_destination(
    cache: &DirCache,
    best_effort_root: bool,
    rel: &std::path::Path,
    from: &std::path::Path,
) -> Result<Vec<Arc<DirHandle>>, Attempt> {
    match cache.resolve(rel, false, best_effort_root) {
        Err(DirError::Open { source, .. }) if source.kind() == ErrorKind::NotFound => {
            if !from.exists() {
                return Err(Error::NotFound {
                    path: from.to_path_buf(),
                    source,
                }
                .into());
            }
            Ok(cache.resolve(rel, true, best_effort_root)?)
        }
        chain => Ok(chain?),
    }
}

/// A staging entry `name#N` in a directory, removed when dropped unless it was published by
/// rename. The removal is best effort, as every staging cleanup is: a failed removal or a crash
/// leaves the entry behind, and `list` hides it by its name.
struct Staging {
    dir: Arc<DirHandle>,
    name: OsString,
    keep: bool,
}

impl Staging {
    /// Creates the first free `name#N` in `dir` with `create`, returning its result and the entry.
    fn new<T>(
        dir: &Arc<DirHandle>,
        name: &OsStr,
        mut create: impl FnMut(&OsStr) -> nix::Result<T>,
    ) -> nix::Result<(T, Self)> {
        let mut id = 1;
        loop {
            let mut staging = name.to_os_string();
            staging.push("#");
            staging.push(id.to_string());
            match create(&staging) {
                Ok(created) => {
                    return Ok((
                        created,
                        Self {
                            dir: Arc::clone(dir),
                            name: staging,
                            keep: false,
                        },
                    ));
                }
                Err(Errno::EEXIST) => id += 1,
                Err(e) => return Err(e),
            }
        }
    }

    fn path(&self) -> PathBuf {
        self.dir.path().join(&self.name)
    }

    /// Publishes the entry as `name`: by rename for `Overwrite`, by hard link for `Create`
    /// (`EEXIST` when `name` exists).
    fn publish(mut self, mode: &PutMode, name: &OsStr) -> nix::Result<()> {
        match mode {
            PutMode::Overwrite => {
                dir_cache::rename_between(&self.dir, &self.name, &self.dir, name)?;
                self.keep = true;
                Ok(())
            }
            PutMode::Create => dir_cache::link_within(&self.dir, &self.name, name),
            PutMode::Update(_) => unreachable!(),
        }
    }
}

impl Drop for Staging {
    fn drop(&mut self) {
        if !self.keep {
            let _ = dir_cache::unlink_unsynced(&self.dir, &self.name);
        }
    }
}

/// Creates a staging file for `path` in `parent`, the directory of `path`.
fn stage_file(
    cache: &DirCache,
    parent: &Arc<DirHandle>,
    name: &OsStr,
    path: &std::path::Path,
) -> Result<(File, Staging), Attempt> {
    Staging::new(parent, name, |s| dir_cache::create_new(parent, s)).map_err(|e| {
        entry_error(cache, parent, e, |source| Error::UnableToOpenFile {
            source,
            path: path.to_path_buf(),
        })
    })
}

/// `e` from publishing `path` in create mode: `AlreadyExists` for `EEXIST`, else `other`.
fn exists_or(e: Errno, path: &std::path::Path, other: impl FnOnce(io::Error) -> Error) -> Error {
    match e {
        Errno::EEXIST => Error::AlreadyExists {
            path: path.to_string_lossy().to_string(),
            source: e.into(),
        },
        e => other(e.into()),
    }
}

/// Fsyncs `chain` after `result`, whatever it is: the changes a failed operation made would
/// otherwise keep the handles dirty, and dirty handles are never evicted.
fn synced<T, E: From<DirError>>(chain: &[Arc<DirHandle>], result: Result<T, E>) -> Result<T, E> {
    let synced = dir_cache::sync_chain(chain);
    let value = result?;
    synced?;
    Ok(value)
}

/// [`synced`] for a create-mode publish (put, copy, and so `rename_if_not_exists`): on
/// `AlreadyExists` every directory of `chain` is recorded as changed and fsynced, and a failed
/// fsync replaces the error. The entry found may be an earlier attempt's whose fsync failed, or
/// another writer's not yet durable, as may the directories that attempt created; the caller may
/// adopt the entry as its own write, and from another store or after a restart the handles are
/// clean, so nothing else would fsync them.
fn synced_create<T>(chain: &[Arc<DirHandle>], result: Result<T, Attempt>) -> Result<T, Attempt> {
    if let Err(Attempt::Failed(crate::Error::AlreadyExists { .. })) = &result {
        chain.iter().for_each(|dir| dir_cache::mark_changed(dir));
        dir_cache::sync_chain(chain)?;
        return result;
    }
    synced(chain, result)
}

fn put_result(metadata: Metadata) -> PutResult {
    PutResult {
        e_tag: Some(get_etag(&metadata)),
        version: None,
    }
}

/// Writes `payload` to a staging file in `path`'s directory, syncs and closes it, and publishes
/// it as `path`: by rename for `Overwrite` ([`put_named`]); for `Create` by hard link of an
/// unnamed file where the store can ([`put_create`]), else of a named staging entry.
pub(super) fn put(
    config: &Config,
    best_effort_root: bool,
    path: &std::path::Path,
    payload: PutPayload,
    mode: &PutMode,
) -> Result<PutResult> {
    let cache = &config.dirs;
    let (rel_parent, name) = split(cache, path)?;
    let metadata = retrying(cache, rel_parent, || {
        let (chain, parent_existed) = cache.resolve_marked(rel_parent, true, best_effort_root)?;
        let parent = last(&chain);
        match mode {
            PutMode::Create => {
                let published = put_create(cache, parent, parent_existed, name, path, &payload);
                synced_create(&chain, published)
            }
            _ => synced(&chain, put_named(cache, parent, name, path, &payload, mode)),
        }
    })?;
    Ok(put_result(metadata))
}

/// Writes `payload` to a named staging file in `parent` and publishes it as `name` by rename
/// (`Overwrite`) or hard link (`Create`).
fn put_named(
    cache: &DirCache,
    parent: &Arc<DirHandle>,
    name: &OsStr,
    path: &std::path::Path,
    payload: &PutPayload,
    mode: &PutMode,
) -> Result<Metadata, Attempt> {
    let (mut file, staging) = stage_file(cache, parent, name, path)?;
    let staging_path = staging.path();
    write_payload(&mut file, payload).map_err(|source| Error::UnableToCopyDataToFile { source })?;
    let metadata = staged_metadata(&file, &staging_path)?;
    sync_and_close(file, &staging_path, true)?;
    let rename_error = |source| Error::UnableToRenameFile { source };
    staging.publish(mode, name).map_err(|e| match mode {
        PutMode::Create => exists_or(e, path, rename_error),
        _ => rename_error(e.into()),
    })?;
    Ok(metadata)
}

/// A create-mode put: through an unnamed file when `parent` existed before this call and the
/// store's [`CreateStaging`] allows it, else through a named staging entry. A directory this call
/// made is empty and new, and takes the named route.
///
/// A step the unnamed route finds refused is remembered for the store, but only once the route
/// fallen back to has succeeded in this call ([`CreateStaging`]). Until then every call pays the
/// refused attempt, which has written and fsynced the payload once already.
fn put_create(
    cache: &DirCache,
    parent: &Arc<DirHandle>,
    parent_existed: bool,
    name: &OsStr,
    path: &std::path::Path,
    payload: &PutPayload,
) -> Result<Metadata, Attempt> {
    let staging = cache.create_staging();
    let refused = if parent_existed && staging != CreateStaging::Named {
        match put_unnamed(cache, parent, name, path, payload, staging)? {
            Unnamed::Linked(metadata, refused) => {
                if !refused.is_empty() {
                    cache.downgrade_create_staging(
                        CreateStaging::UnnamedViaProc,
                        parent.path(),
                        &refused,
                    );
                }
                return Ok(metadata);
            }
            Unnamed::Refused(causes) => Some(causes),
        }
    } else {
        None
    };
    #[cfg(test)]
    cache.record_route(CreateStaging::Named);
    let metadata = put_named(cache, parent, name, path, payload, &PutMode::Create)?;
    if let Some(causes) = refused {
        cache.downgrade_create_staging(CreateStaging::Named, parent.path(), &causes);
    }
    Ok(metadata)
}

/// The outcome of [`put_unnamed`] short of an error.
enum Unnamed {
    /// Published; with the errno that refused linking by descriptor when the procfs route did
    /// it instead.
    Linked(Metadata, Vec<Errno>),
    /// Nothing published, the directory unchanged: `O_TMPFILE` is unsupported, or linking by
    /// descriptor and through `/proc/self/fd` were both refused, with these errnos in that order.
    Refused(Vec<Errno>),
}

/// Writes `payload` to an unnamed file (`O_TMPFILE`) in `parent`, syncs it and links it in as
/// `name`, `AlreadyExists` when `name` exists: no staging entry is made, fsynced or unlinked, and
/// the file is gone with its descriptor if the link fails. A close error after the link leaves
/// `name` published, as a failed directory fsync does. The directories are fsynced by the caller
/// ([`synced_create`]), on `AlreadyExists` too.
///
/// Until the link, `parent` has no entry of this call's. A `delete` with automatic cleanup that
/// finds it empty meanwhile removes it; the link then reports the handle stale, and the retry
/// recreates the directory and writes the payload again. The result is the same.
fn put_unnamed(
    cache: &DirCache,
    parent: &Arc<DirHandle>,
    name: &OsStr,
    path: &std::path::Path,
    payload: &PutPayload,
    staging: CreateStaging,
) -> Result<Unnamed, Attempt> {
    let mut file = match create_unnamed(cache, parent) {
        Ok(file) => file,
        // `O_TMPFILE` needs the file system's support, and the kernel's.
        Err(e @ (Errno::EOPNOTSUPP | Errno::EISDIR | Errno::EINVAL)) => {
            return Ok(Unnamed::Refused(vec![e]));
        }
        Err(e) => {
            return Err(entry_error(cache, parent, e, |source| {
                Error::UnableToOpenFile {
                    source,
                    path: path.to_path_buf(),
                }
            }));
        }
    };
    write_payload(&mut file, payload).map_err(|source| Error::UnableToCopyDataToFile { source })?;
    let metadata = staged_metadata(&file, path)?;
    sync_file(&file, path)?;
    let mut via_proc = staging == CreateStaging::UnnamedViaProc;
    let mut refused = Vec::new();
    #[cfg(test)]
    let route = |via_proc| {
        if via_proc {
            CreateStaging::UnnamedViaProc
        } else {
            CreateStaging::Unnamed
        }
    };
    while let Err(e) = link_unnamed(cache, parent, &file, name, via_proc) {
        // Before anything else: a removed directory reports `ENOENT` too.
        if let Some(stale) = cache.stale(parent, e) {
            return Err(stale.into());
        }
        match e {
            Errno::EEXIST => {
                #[cfg(test)]
                cache.record_route(route(via_proc));
                return Err(
                    exists_or(e, path, |source| Error::UnableToRenameFile { source }).into(),
                );
            }
            // Refused, the directory being there: linking by descriptor may need a privilege the
            // process lacks (`ENOENT`, `EPERM`); `/proc` may be missing (`ENOENT`) or restricted.
            Errno::ENOENT | Errno::EPERM | Errno::EACCES if !via_proc => {
                via_proc = true;
                refused.push(e);
            }
            Errno::ENOENT | Errno::EPERM | Errno::EACCES => {
                refused.push(e);
                return Ok(Unnamed::Refused(refused));
            }
            e => return Err(Error::UnableToRenameFile { source: e.into() }.into()),
        }
    }
    #[cfg(test)]
    cache.record_route(route(via_proc));
    close_file(file).map_err(|source| Error::UnableToCopyDataToFile { source })?;
    Ok(Unnamed::Linked(metadata, refused))
}

fn create_unnamed(cache: &DirCache, parent: &DirHandle) -> nix::Result<File> {
    #[cfg(test)]
    if cache.refuses(Refusal::Open) {
        return Err(Errno::EOPNOTSUPP);
    }
    #[cfg(not(test))]
    let _ = cache;
    dir_cache::create_unnamed(parent)
}

fn link_unnamed(
    cache: &DirCache,
    parent: &DirHandle,
    file: &File,
    name: &OsStr,
    via_proc: bool,
) -> nix::Result<()> {
    #[cfg(test)]
    if cache.refuses(if via_proc {
        Refusal::Link
    } else {
        Refusal::LinkByFd
    }) {
        return Err(Errno::ENOENT);
    }
    #[cfg(not(test))]
    let _ = cache;
    dir_cache::link_unnamed(parent, file, name, via_proc)
}

/// Hard-links `from` to `to`, via a staging link and a rename for `Overwrite`.
pub(super) fn copy(
    config: &Config,
    best_effort_root: bool,
    from: &std::path::Path,
    to: &std::path::Path,
    mode: CopyMode,
) -> Result<()> {
    let cache = &config.dirs;
    let (rel_parent, name) = split(cache, to)?;
    retrying(cache, rel_parent, || {
        let chain = resolve_destination(cache, best_effort_root, rel_parent, from)?;
        let parent = last(&chain);
        let linked = match mode {
            CopyMode::Create => dir_cache::link_from_path(parent, from, name),
            CopyMode::Overwrite => {
                Staging::new(parent, name, |s| dir_cache::link_from_path(parent, from, s))
                    .and_then(|((), staging)| staging.publish(&PutMode::Overwrite, name))
            }
        };
        let linked = linked.map_err(|e| match e {
            Errno::ENOENT => entry_error(cache, parent, e, |source| Error::NotFound {
                path: from.to_path_buf(),
                source,
            }),
            e => {
                let copy_error = |source| Error::UnableToCopyFile {
                    from: from.to_path_buf(),
                    to: to.to_path_buf(),
                    source,
                };
                match mode {
                    CopyMode::Create => exists_or(e, to, copy_error),
                    CopyMode::Overwrite => copy_error(e.into()),
                }
                .into()
            }
        });
        match mode {
            CopyMode::Create => synced_create(&chain, linked),
            CopyMode::Overwrite => synced(&chain, linked),
        }
    })
}

/// Renames `from` to `to`, replacing `to`, and fsyncs both directories.
pub(super) fn rename(
    config: &Config,
    best_effort_root: bool,
    from: &std::path::Path,
    to: &std::path::Path,
) -> Result<()> {
    let cache = &config.dirs;
    let (from_rel, from_name) = split(cache, from)?;
    let (to_rel, to_name) = split(cache, to)?;
    let deeper = std::cmp::max_by_key(from_rel, to_rel, |rel| rel.components().count());
    retrying(cache, deeper, || {
        let from_chain = resolve_existing(cache, best_effort_root, from_rel, from)?;
        let to_chain = resolve_destination(cache, best_effort_root, to_rel, from)?;
        let (from_dir, to_dir) = (last(&from_chain), last(&to_chain));
        let renamed =
            dir_cache::rename_between(from_dir, from_name, to_dir, to_name).map_err(|e| match e {
                Errno::ENOENT => cache
                    .stale(from_dir, e)
                    .or_else(|| cache.stale(to_dir, e))
                    .map(Attempt::from)
                    .unwrap_or_else(|| {
                        Error::NotFound {
                            path: from.to_path_buf(),
                            source: e.into(),
                        }
                        .into()
                    }),
                e => Error::UnableToCopyFile {
                    from: from.to_path_buf(),
                    to: to.to_path_buf(),
                    source: e.into(),
                }
                .into(),
            });
        // A renamed directory's handle still answers to its old path, whatever the fsyncs do.
        let renamed = renamed.and_then(|()| {
            cache
                .evict_moved(&from_rel.join(from_name))
                .map_err(Attempt::from)
        });
        synced(&from_chain, synced(&to_chain, renamed))
    })
}

/// Deletes `path`; with `sync` its directory is fsynced afterwards, with `automatic_cleanup` the
/// directories left empty are removed (and leave the cache). Without `sync` no directory below
/// the cached chain needs a handle: the object and the directories left empty are removed through
/// the deepest cached ancestor.
pub(super) fn delete(
    config: &Config,
    best_effort_root: bool,
    path: &std::path::Path,
    automatic_cleanup: bool,
    sync: bool,
) -> Result<()> {
    let cache = &config.dirs;
    let (rel_parent, name) = split(cache, path)?;
    retrying(cache, rel_parent, || {
        let (chain, below) = if sync {
            (
                resolve_existing(cache, best_effort_root, rel_parent, path)?,
                PathBuf::new(),
            )
        } else {
            cache.resolve_cached(rel_parent, best_effort_root)?
        };
        let parent = last(&chain);
        let unlink = if sync {
            dir_cache::unlink_in
        } else {
            dir_cache::unlink_unsynced
        };
        unlink(parent, below.join(name).as_os_str()).map_err(|e| match e {
            Errno::ENOENT => entry_error(cache, parent, e, |source| Error::NotFound {
                path: path.to_path_buf(),
                source,
            }),
            e => Error::UnableToDeleteFile {
                path: path.to_path_buf(),
                source: e.into(),
            }
            .into(),
        })?;
        if sync {
            dir_cache::sync_chain(&chain)?;
        }
        if automatic_cleanup {
            // Deepest first, stopping at the first directory that is not empty (or is the root).
            let below_removed = below
                .ancestors()
                .filter(|dir| !dir.as_os_str().is_empty())
                .all(|dir| {
                    let removed = dir_cache::rmdir_in(parent, dir.as_os_str()).is_ok();
                    if removed {
                        // A handle below an evicted level may still be cached.
                        cache.evict_removed(&parent.rel().join(dir));
                    }
                    removed
                });
            if !below_removed {
                return Ok(());
            }
            for (dir, grandparent) in chain.iter().skip(1).zip(chain.iter()).rev() {
                let Some(name) = dir.rel().file_name() else {
                    break;
                };
                if dir_cache::rmdir_in(grandparent, name).is_err() {
                    break;
                }
                cache.evict(dir);
            }
        }
        Ok(())
    })
}

/// A multipart upload's staging file, published by [`Upload::complete`]. One dropped before it
/// completed or was discarded (its future cancelled) is cleaned up like [`Upload::discard`], best
/// effort.
pub(super) struct Upload {
    chain: Vec<Arc<DirHandle>>,
    /// Taken by `complete` and `discard`.
    staging: Option<Staging>,
    name: OsString,
}

impl std::fmt::Debug for Upload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Upload")
            .field("staging", &self.staging.as_ref().map(Staging::path))
            .finish_non_exhaustive()
    }
}

impl Drop for Upload {
    fn drop(&mut self) {
        if let Some(staging) = self.staging.take() {
            let _ = remove_staging(staging);
            let _ = dir_cache::sync_chain(&self.chain);
        }
    }
}

/// Removes the staging file `staging` itself, unrecorded.
fn remove_staging(mut staging: Staging) -> Result<()> {
    staging.keep = true;
    dir_cache::unlink_unsynced(&staging.dir, &staging.name).map_err(|e| {
        Error::UnableToDeleteFile {
            source: e.into(),
            path: staging.path(),
        }
        .into()
    })
}

/// Creates the staging file for a multipart upload to `dest`. Its directory stays dirty until the
/// upload completes or is discarded.
pub(super) fn stage(
    config: &Config,
    best_effort_root: bool,
    dest: &std::path::Path,
) -> Result<(File, Upload)> {
    let cache = &config.dirs;
    let (rel_parent, name) = split(cache, dest)?;
    retrying(cache, rel_parent, || {
        let chain = cache.resolve(rel_parent, true, best_effort_root)?;
        let parent = last(&chain);
        match stage_file(cache, parent, name, dest) {
            Ok((file, staging)) => Ok((
                file,
                Upload {
                    chain,
                    staging: Some(staging),
                    name: name.to_os_string(),
                },
            )),
            Err(e) => synced(&chain, Err(e)),
        }
    })
}

impl Upload {
    /// Syncs and closes `file`, renames it into place and fsyncs the chain.
    pub(super) fn complete(mut self, file: File) -> Result<Metadata> {
        let staging = self.staging.take().expect("published or discarded once");
        let staging_path = staging.path();
        let published = staged_metadata(&file, &staging_path).and_then(|metadata| {
            sync_and_close(file, &staging_path, true)?;
            staging
                .publish(&PutMode::Overwrite, &self.name)
                .map_err(|e| Error::UnableToRenameFile { source: e.into() })?;
            Ok(metadata)
        });
        synced(&self.chain, published)
    }

    /// Removes the staging file and fsyncs the chain, leaving the handles clean.
    pub(super) fn discard(mut self) -> Result<()> {
        let staging = self.staging.take().expect("published or discarded once");
        synced(&self.chain, remove_staging(staging))
    }
}
