# InfluxData fork of `object_store`

This fork carries InfluxData patches on top of
[apache/arrow-rs-object-store](https://github.com/apache/arrow-rs-object-store).
`main` is an old mirror of upstream plus this file; the patched releases live in the branches below.

## Branches

Each release gets a branch pair, named by the release without dots (0.14.3 -> `0143`):

- `base-object-store-<NNNN>`: starts at the upstream tag `v<X.Y.Z>`, with no patches.
  It is the PR base, so the PR diff shows only our commits.
- `upgrade-object-store-ver<NNNN>-a` (`-b`, `-c` for later revisions): the base plus our patches,
  opened as a PR into `base-object-store-<NNNN>`.

After the PR merges, influxdb_pro pins the merged head of `base-object-store-<NNNN>` by full commit
SHA in `[patch.crates-io]` in `oss/Cargo.toml` and `ent/Cargo.toml`, then runs
`cargo update -p object_store` in `oss/` and `ent/`.
Check the lock diff: the update can move unrelated crates to other locked versions that also match
their requirements, so restore those entries.
The comment above that patch line lists the fork patches still carried.

## Which version

0.x minor releases are semver-incompatible (each has its own `ObjectStore` trait), so influxdb_pro
can only take the minor that its DataFusion and parquet versions require.
A patch release (0.14.2 to 0.14.3) can be taken on its own.

## Forward-port

1. Create `base-object-store-<new>` at `v<new>` and `upgrade-object-store-ver<new>-a` from it.
2. Start from the latest `upgrade-` revision of the previous version.
   For each commit in `base-object-store-<old>..upgrade-object-store-ver<old>-<latest>`:
   - drop it if upstream has it (`git cherry v<new>`, `git log v<new> --grep <upstream PR number>`);
   - redo dependency bumps and lockfile-audit fixes against the new release, do not cherry-pick;
   - otherwise cherry-pick it.
3. Delete any stale untracked `Cargo.lock` so dependencies resolve fresh.
   A stale lock causes spurious clippy failures.
4. Run `cargo fmt --all -- --check`, `cargo clippy --all-features --all-targets -- -D warnings`
   and `cargo test --lib --all-features`.
5. Open the PR; fork CI must be green before it merges.

The DataFusion fork uses the same process: see Stage 0 of influxdb_pro
`docs/datafusion-upgrade-validation.md`.
