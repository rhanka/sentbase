# feat(raft): local snapshot building and get_current_snapshot (ODB-RAFT-09b)

## Objective
Land lot ODB-RAFT-09b of the Raft snapshots design
(`docs/specs/2026-12-16-raft-snapshots-design.md`, section 12): the local
snapshot builder really encodes the pinned applied view (crash points
B1-B4, section 6.3) onto the ODS1 codec from lot 09a, generation
bookkeeping lives in memory only (`current_snapshot` still persisted as
null, purge still refused), and `get_current_snapshot()` returns the
in-process generation. `SnapshotPolicy` stays `Never`; builds happen only
via `raft.trigger().snapshot()` from tests. Nothing is selected
durably, purged or transferred, and production behaviour does not change.

## Scope / Guardrails
- Scope limited to the paths below. Make-only workflow; branch work in
  worktree `tmp/raft09b` on branch `feat/raft-snapshot-build`, stacked on
  `feat/raft-snapshot-codec` (PR #109, lot 09a). Never push, never rebase.
- Commits via `make commit` with selective `git add`; no AI/agent
  attribution (hook + CI).
- Zero Python (no python, python3, or any Python script, in any form).
  All new text in English.
- Clean-room: no pgrust code read. Never touch `.track`.
- Lock order for Rust builds: kiri fleet lock outside, sentbase Rust
  build lock inside, `DOCKER_CONTEXT=kiri` without `BUILDX_BUILDER`;
  one cargo build at a time; `TMPDIR=<worktree>/.h2a/tmp`.
- No new dependency (`tokio::fs::File` and the 09a codec are already in
  the workspace).

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-consensus/src/raft.rs`
  - `crates/opendb-consensus/src/raft/snapshot.rs`
  - `crates/opendb-consensus/src/root_range.rs` (snapshot trigger test
    helper only, gated like `elect_fixture`)
  - `crates/opendb-consensus/src/raft/fixtures/**` (consensus test
    fixtures, only if a test needs one)
  - `crates/opendb-consensus/src/fixtures/**` (consensus test fixtures,
    only if a test needs one)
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
  - [x] Confirm worktree `tmp/raft09b` on `feat/raft-snapshot-build`, stacked on `feat/raft-snapshot-codec` (PR #109).
  - [x] Read `build-common.md`, design sections 3, 4, 5, 6.2-6.3, 12 (09b), 14, 15.
  - [x] Declare scope boundaries above; no exceptions.
- [x] **Lot 1 — Builder and in-memory generation (B1-B4)**
  - [x] `SnapshotData = tokio::fs::File` on the state machine, the builder and the network (openraft requires the network handle to equal the state machine handle; transfer stays refused).
  - [x] `get_snapshot_builder` pins `(last_applied, membership, A, Arc<SemanticAppendSnapshot>)` under the store mutex and releases it; `build_snapshot` encodes to `.odsn.tmp`, syncs, self-verifies header/trailer, renames to the generation file and syncs the directory (B1-B4). B5 selection persist is lot 09c, deliberately absent.
  - [x] Generation registry in memory only under the store mutex (section 5.3 handle tracking): current generation pointer, per-generation loan count, superseded file unlinked only after the pointer moves. `current_snapshot` persisted stays null; purge and install stay refused.
  - [x] `get_current_snapshot()` returns the in-process generation; staging cleanup on open removes `.odsn.tmp` orphans only.
  - [x] `snapshot.rs`: cheap header/trailer verify helper for B3.
- [x] **Lot 2 — Trigger helper**
  - [x] `raft.trigger().snapshot()` wrappers on the harness and on `RootRangePeerServer`, gated like `elect_fixture` (`test-forward-auth` feature; harness also under `cfg(test)`).
- [x] **Lot 3 — Tests**
  - [x] Single-node: write records, trigger, generation file decodes to the applied state (Rules S-1, S-4).
  - [x] Apply continues during a build parked on the test gate; snapshot describes the pinned prefix.
  - [x] Restart with a generation file present but unselected does not affect R1-R3.
  - [x] Build failure injection (unwritable directory) leaves apply green (F-1).
- [x] **Lot 4 — Final validation**
  - [x] `make lint`, `make test`, `make check`, `make scope-check`, `make check-no-python`, `make check-attribution ATTRIBUTION_RANGE=origin/feat/raft-snapshot-codec..HEAD` — one at a time.
  - [x] Small atomic commits via `make commit`; report at `.h2a/RAFT09B-REPORT.md`; `make clean-target`.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
