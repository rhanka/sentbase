# feat(raft): local snapshot building and get_current_snapshot (ODB-RAFT-09b, rework)

## Objective
Rework lot ODB-RAFT-09b of the Raft snapshots design
(`docs/specs/2026-12-16-raft-snapshots-design.md`, merged on `main` at
revision r4, section 12 lot 09b "Rework (r2, extended in r3) — all
blocking for 09d" items 1-3) on top of the r1 build already in this
branch. The synchronous builder is replaced wholesale by the section
6.3 design: all fallible B2-B5 work runs in a store-owned background
task, `try_create_snapshot_builder(false)` implements completed-slot /
running / idle-spawn and never returns an `Err` to openraft (Rule S-8,
section 2.5: any build `Err` stops `RaftCore` with `Fatal`),
`PrebuiltBuilder::build_snapshot()` does no I/O, and a harness
forwarder loops on the store predicates until openraft takes the
completed slot. `SnapshotData` becomes the section 5.3 `SnapshotFile`
wrapper with RAII loans opened under the store mutex. Selection stays
in memory only (`current_snapshot` still persisted as null): durable
selection is lot 09c, purge is lot 09d, transfer is lot 09e.
`SnapshotPolicy` stays `Never`; builds happen only via
`raft.trigger().snapshot()` from tests. Production behaviour does not
change.

## Scope / Guardrails
- Scope limited to the paths below. Make-only workflow; branch work in
  worktree `tmp/raft09b` on branch `feat/raft-snapshot-build-v2`, stacked
  on `feat/raft-snapshot-codec-v2` (PR #112, lot 09a). Never push, never
  rebase.
- Commits via `make commit` with selective `git add` by name; no AI/agent
  attribution (hook + CI).
- Zero Python (no python, python3, or any Python script, in any form).
  All new text in English.
- Clean-room: no pgrust code read. Never touch `.track`.
- Lock order for Rust builds: kiri fleet lock outside, sentbase Rust
  build lock inside, `DOCKER_CONTEXT=kiri` without `BUILDX_BUILDER`;
  one cargo build at a time; gates run one at a time inside the locks.
- No new dependency (`tokio::fs::File`, `tokio::sync::Notify` and the
  09a codec are already in the workspace).

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-consensus/src/raft.rs`
  - `crates/opendb-consensus/src/raft/snapshot.rs`
  - `crates/opendb-consensus/src/root_range.rs`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `Cargo.lock`
  - `rust-toolchain.toml`
  - `tools/**`
  - `tests/**`
  - `deploy/**`
  - `packages/**`
  - `admission/**`
  - `.github/**`
  - `.githooks/**`
  - `LICENSE`
  - `plan/**`
  - `spec/**`
  - `rules/**`
  - `docs/**`
  - `crates/opendb-common/**`
  - `crates/opendb-sql/**`
  - `crates/opendb-node/**`
  - `crates/opendb-operator/**`
  - `crates/opendb-storage/**`
  - `crates/opendb-consensus/src/lib.rs`
  - `crates/opendb-consensus/src/commit_worker.rs`
  - `crates/opendb-consensus/src/forward.rs`
  - `crates/opendb-consensus/src/write_unit.rs`
  - `crates/opendb-consensus/src/not_leader_retry.rs`
  - `crates/opendb-consensus/src/raft/retained_log.rs`
  - `crates/opendb-consensus/src/fixtures/**`
  - `crates/opendb-consensus/src/raft/fixtures/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - none beyond the Allowed Paths above
- **Exception process**:
  - Declare exception ID `BR09b-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- No exceptions declared for this lot.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft09b` on `feat/raft-snapshot-build-v2`, stacked on `feat/raft-snapshot-codec-v2` (PR #112).
  - [x] Read the merged spec r4 whole (sections 2.5, 3 Rule S-8, 5.3, 6.1, 6.2, 6.3, 6.4, 12 lot 09b) and the cross-family review `.h2a/REVIEW-raft09abc-hydrogen.md` (09b section).
  - [x] Declare scope boundaries above (allowed paths trimmed to the four rework paths); no exceptions.
- [x] **Lot 1 — Rework item 2: SnapshotFile wrapper and RAII loans (section 5.3)**
  - [x] `SnapshotData = SnapshotFile` on all three sites (state machine, builder, network); forwards `AsyncRead + AsyncWrite + AsyncSeek + Unpin`.
  - [x] `SnapshotLoan` holds the generation's `Arc<AtomicUsize>` counter; drop decrements. Every lend opens `std::fs::File` under the store mutex with the loan already incremented and rolls the increment back on open failure; no open-by-path after unlocking.
  - [x] Retired generations are unlinked only under the mutex at a selection sweep once drained (`loans == 0`); never from `Drop`, never while lent, never the selected generation.
- [x] **Lot 2 — Rework item 1: background build with prebuilt handoff (sections 6.3, 6.4)**
  - [x] Build flag + completed slot under the store mutex; `try_create_snapshot_builder(false)`: case 1 hands out the completed slot as `PrebuiltBuilder` (no I/O in `build_snapshot()`), case 2 returns `None` while running, case 3 preflights, pins (B1), clears `watchdog_pending`, spawns B2-B5 and returns `None`.
  - [x] Background B2-B5: encode to staging (counted writer), sync + self-verify, rename + directory sync, in-memory selection with the supersede check; every B2-B5 failure deletes staging, counts `snapshot_build_failures`, records `lastError`, clears the slot and never reaches openraft.
  - [x] `force = true` implements section 6.4 (completed/selected covering the purge point lends a `PrebuiltBuilder`; otherwise a synchronous builder whose error may abort startup).
  - [x] Delete `probe_snapshot_staging_writable`; nothing probes by creating files on the worker thread.
  - [x] Harness forwarder loops while `has_completed_snapshot() || has_watchdog_pending()` (trigger, wait on `completed_drained`/watchdog `Notify` or a short backoff, re-trigger; exits on `Fatal::Stopped` or shutdown); `RootRangeRaftHarness::shutdown()` signals it and awaits its join handle. The byte watchdog itself (flag setting in `apply()`, config, armed levels) joins in lot 09f per section 12; in 09b the threshold is disabled so the predicate is always false and B5 assigns the flag under the same lock hold.
- [x] **Lot 3 — Rework item 3: hygiene**
  - [x] Gate both test-only fields (`snapshot_build_gate`, `snapshot_build_parked`, their stores and the harness parking helpers) behind `#[cfg(any(test, feature = "test-forward-auth"))]` like `apply_gate`; production builds compile neither field.
  - [x] Route every build-path error through the failure counter, including the final lend; no error-path loan leaks.
  - [x] Adapt `build_failure_unwritable_directory_leaves_apply_green` to the background failure (no probe).
- [x] **Lot 4 — Tests (section 12 acceptance + failure tests)**
  - [x] Single-node build decodes to the applied state; `get_current_snapshot()` lends at offset 0; persisted selection stays null.
  - [x] Apply continues during a parked build; snapshot describes the pinned prefix.
  - [x] Restart with an unselected generation file present does not affect R1-R3.
  - [x] (a) Mid-encode failure after staging creation (size-cap test hook) leaves apply green, increments `snapshot_build_failures`, `RaftMetrics::snapshot` untouched, next trigger succeeds.
  - [x] (b) Loan test: a held `get_current_snapshot()` handle keeps the old `.odsn` on disk after a newer build; after dropping it, the next selection sweep unlinks it.
  - [x] (c) Builds racing `get_current_snapshot()` in a loop never yield `ENOENT`; the final lend never fails.
  - [x] (d) Double trigger while building defers and completion still reaches openraft via the looping forwarder without a second manual trigger; 50 fast trigger/complete cycles under `SnapshotPolicy::Never` all reach `RaftMetrics::snapshot`; shutdown with a populated-but-undrained completed slot terminates the forwarder without hanging.
- [x] **Lot 5 — Final validation**
  - [x] `make lint`, `make test`, `make check`, `make scope-check SCOPE_RANGE=origin/feat/raft-snapshot-codec-v2..HEAD`, `make check-no-python`, `make check-attribution ATTRIBUTION_RANGE=origin/feat/raft-snapshot-codec-v2..HEAD` — one at a time, inside the locks. Known load flakes (`install_snapshot_*` timing, root_range replicate tests) rerun once and noted, not edited.
  - [x] Small atomic commits via `make commit` (stage by name); report at `.h2a/RAFT09B-R2-REPORT.md`; `make clean-target`.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
