# feat(raft): snapshot transfer and install (ODB-RAFT-09e)

## Objective
Build lot ODB-RAFT-09e ("Transfer and install (multi-node)") of
`docs/specs/2026-12-16-raft-snapshots-design.md` (r4, section 12 lot 09e;
sections 2.5/S-8, 5.2/5.3, 8.1-8.3, 8.6 R0'(a), 9.2, 10.1), stacked on
`feat/raft-snapshot-purge-v2` (lot 09d), including:
- Prerequisite ODB-RAFT-14 (09a decoder hardening): cross-pointer checks in
  `ArchiveManifest::from_snapshot_parts`, `UNIQUE`/non-PK `NOT NULL`/`FOREIGN KEY`
  and legacy projected-key collision checks in `RowProjection::from_snapshot_parts`,
  and refusal of redundant trailing empty `KIND_TABLE_ROWS` sections in
  `raft/snapshot.rs` (golden fixture unchanged).
- Three 09b P2 items: keep no unused `lend()` on background builds, Case 3
  `already_covered` preflight clears `watchdog_pending` and wakes `watchdog_notify`,
  and `snapshot_forwarder_loop` backs off on non-`Stopped` `Fatal` and polls less
  while idle.
- Multi-node transfer and install: `snapshots_permitted` vs
  `snapshot_build_enabled` gates (gated-off builds keep exact pre-lot JSON refusal
  and serve no binary dispatch), binary snapshot framing (`first_byte == b'S'`)
  in `TcpRaftNetwork::full_snapshot` and `handle_peer_rpc`, full receiver
  pre-validation before `install_full_snapshot` (strict decode, bootstrap/meta
  agreement, both panic preconditions via `with_raft_state`, committed-vote and
  non-self checks), `install_snapshot` I1-I5 with `pending_snapshot_install`
  (I2 keep/overwrite rule, I3 completed-slot clear and prior-generation
  retirement, I4 empty-WAL shortcut and any-failure `apply_failed`), and R0'(a)
  in-memory resolution of `pending_snapshot_install`.

## Scope / Guardrails
- Scope limited to the paths below. Make-only workflow; worktree `tmp/raft09e`
  on branch `feat/raft-snapshot-install` (stacked on
  `origin/feat/raft-snapshot-purge-v2`). Never push, never rebase.
- Commits via `make commit SCOPE_RANGE=origin/feat/raft-snapshot-purge-v2..HEAD`
  with selective `git add` by name; no AI attribution.
- ZERO PYTHON. All new text in English.
- Clean-room: never read pgrust code. Never touch `.track` or real kube context.
- Gates one at a time inside the fleet and rust-build locks. No new dependency.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-storage/src/archive_manifest.rs` (ODB-RAFT-14 cross-pointer checks in `from_snapshot_parts` + unit tests)
  - `crates/opendb-storage/src/row_projection.rs` (ODB-RAFT-14 UNIQUE/FK/NOT NULL/legacy-PK-collision checks in `from_snapshot_parts` + unit tests)
  - `crates/opendb-consensus/src/raft/snapshot.rs` (ODB-RAFT-14 refusal of redundant trailing empty `KIND_TABLE_ROWS` sections + unit tests)
  - `crates/opendb-consensus/src/raft.rs` (09b P2s, gates, binary framing, sender, receiver with full pre-validation, install I1-I5, R0'(a), unit & multi-node tests)
  - `crates/opendb-consensus/src/root_range.rs` (harness accessors / test fixtures)
  - `.h2a/RAFT09E-REPORT.md` (builder report, gitignored)
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `Cargo.lock`
  - `rust-toolchain.toml`
  - `docker-compose*.yml`
  - `Dockerfile*`
  - `tools/**`
  - `tests/**`
  - `deploy/**`
  - `packages/**`
  - `admission/**`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
  - `plan/**`
  - `spec/**`
  - `rules/**`
  - `docs/**`
  - `crates/opendb-common/**`
  - `crates/opendb-sql/**`
  - `crates/opendb-operator/**`
  - `crates/opendb-storage/src/wal.rs`
  - `crates/opendb-storage/src/commit_stream.rs`
  - `crates/opendb-storage/src/range_catalog.rs`
  - `crates/opendb-consensus/src/lib.rs`
  - `crates/opendb-consensus/src/forward.rs`
  - `crates/opendb-consensus/src/write_unit.rs`
  - `crates/opendb-consensus/src/not_leader_retry.rs`
  - `crates/opendb-consensus/src/commit_worker.rs`
  - `crates/opendb-consensus/src/raft/retained_log.rs`
  - `crates/opendb-consensus/src/raft/fixtures/**`
  - `crates/opendb-node/**`
  - `.track/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `crates/opendb-node/src/database.rs`
- **Exception process**:
  - Declare exception ID `BR09e-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- No exceptions declared for this lot.
- 09f blocker (P2-1): `SnapshotGates::default_for_build()` defaults `cfg(any(test, feature = "test-forward-auth"))` to `install_only()` (and `RootRangePeerServer::trigger_snapshot_fixture` opts its caller into `enabled()` for the pre-09e `database.rs` WAL-rotation test); shipping builds stay `disabled()`. Lot 09f must delete `default_for_build()` and the `trigger_snapshot_fixture` opt-in, thread `SnapshotConfig` from `NodeConfig`, and enforce `validate_snapshot_gates()` (`OPENDB_TEST_RAFT_SNAPSHOTS` + `OPENDB_RAFT_SNAPSHOTS`, default `off`/`off`) per §10.1.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & scope**
  - [x] Confirm worktree `tmp/raft09e` on `feat/raft-snapshot-install` stacked on `origin/feat/raft-snapshot-purge-v2`.
  - [x] Declare scope boundaries in `BRANCH.md`.
- [x] **Lot 1 — ODB-RAFT-14 decoder hardening**
  - [x] `ArchiveManifest::from_snapshot_parts` cross-pointer checks + tests.
  - [x] `RowProjection::from_snapshot_parts` UNIQUE / non-PK NOT NULL / FK / legacy-PK-collision checks + tests.
  - [x] `raft/snapshot.rs` refusal of redundant trailing empty `KIND_TABLE_ROWS` sections + tests (golden unchanged).
- [x] **Lot 2 — 09b P2 fixes**
  - [x] Confirm no unused `lend()` on background builds.
  - [x] Case 3 `already_covered` preflight clears `watchdog_pending` and wakes `watchdog_notify`.
  - [x] `snapshot_forwarder_loop` backs off on non-`Stopped` `Fatal` and polls less while idle.
- [x] **Lot 3 — Gates, binary framing, sender, and pre-validated receiver**
  - [x] `SnapshotGates` (`snapshots_permitted` vs `snapshot_build_enabled`); gated-off builds keep exact pre-lot JSON refusal and serve no binary dispatch.
  - [x] Binary snapshot framing (`first_byte == b'S'`) in `TcpRaftNetwork::full_snapshot` and `handle_peer_rpc`.
  - [x] Receiver state machine with vote observation, staging caps, and full pre-validation before `install_full_snapshot` (strict decode, bootstrap/meta agreement, both panic preconditions via `with_raft_state`).
- [x] **Lot 4 — State-machine install (I1-I5) and startup R0'(a)**
  - [x] `install_snapshot` I1-I5 with `pending_snapshot_install`, I2 keep/overwrite rule, I3 completed-slot clear + prior-generation retirement, I4 empty-WAL shortcut and any-failure `apply_failed`.
  - [x] Startup R0'(a) in-memory resolution of `pending_snapshot_install` (test `old_wal_len` first; adopt on length 0; validate before mutation; R3' single persist).
- [x] **Lot 5 — Acceptance & regression tests**
  - [x] Every 09e acceptance item + ODB-RAFT-14 tests + 09b P2 tests + UNVERIFIED-4 + adapted `install_snapshot_surfaces_vote_and_backs_off`.
- [x] **Lot 6 — Final validation**
  - [x] Gates inside locks: `make lint`, `make test`, `make test-test-forward`, `make check`, `make scope-check`, `make check-no-python`, `make check-attribution`.
  - [x] Report in `.h2a/RAFT09E-REPORT.md` and `make clean-target`.
- [x] **Lot 7 — Cross-family review r1 fixes**
  - [x] P2-2: replace quadratic loops in `ArchiveManifest::from_snapshot_parts` with hash/sort-adjacent checks + large-manifest test.
  - [x] P1-1: serialize peer `AppendEntries` against snapshot pre-validation + `install_full_snapshot` window + flood regression test.
  - [x] P2-3: compare all `SnapshotBase` / selection-pinned header fields before keeping an existing I2 file + regression test.
  - [x] P2-4: re-check `snapshots_permitted()` right before `install_full_snapshot` + mid-transfer gate-flip regression test.
  - [x] P2-5: set `apply_failed = true` on empty-WAL shortcut `truncate_and_sync(0)` failure + regression test.
  - [x] P2-1: default fixture build gate to `install_only()` (explicit `enabled()` in local-build suites) + record 09f `SnapshotConfig`/`NodeConfig` replacement blocker.
  - [x] Re-run all gates sequentially inside locks, append "Review r1 fixes" to `.h2a/RAFT09E-REPORT.md`, and `make clean-target`.
