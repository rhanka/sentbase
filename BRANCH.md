# fix(raft): snapshot install review round-2 follow-ups (ODB-RAFT-15)

## Objective
Close the four minor findings from the round-2 cross-family review of ODB-RAFT-09e
(PR #119) against `docs/specs/2026-12-16-raft-snapshots-design.md` (r4) and
`openraft 0.10.2` before lot 09f enables snapshot policy:
1. **New P2-1**: release `append_entries_install_gate` upon SM `install_snapshot`
   entry (instead of holding through I1-I4 decode/fsync) and prevent follower
   self-election disruption during large installs (with post-install lease
   refresh and documented trade-off vs etcd).
2. **New P2-2**: bound `AppendEntries` gate waiters (count + wait timeout,
   dropping/erring early instead of accumulating tasks) and bound post-acquisition
   gate hold (`with_raft_state` and store lock bounded before SM handoff).
3. **New P2-3**: eliminate the P2-4 residual race where flipping
   `snapshots_permitted` off between the receiver re-check and SM
   `install_snapshot` execution returns `Err` to openraft (Rule S-8), by
   capturing the admission gate decision once per install on `SnapshotFile`.
4. **New P2-4**: stop `RootRangePeerServer::trigger_snapshot_fixture()` from
   permanently mutating `SnapshotGates` to `enabled()`, using a one-shot fixture
   build permit that preserves the prior gate state.

## Scope / Guardrails
- Scope limited to the paths below. Make-only workflow; worktree `tmp/raft15`
  on branch `fix/raft-install-review-followups` from `origin/main`. Never push,
  never rebase.
- Commits via `export DOCKER_CONTEXT=kiri; make commit MSG="..."` with selective
  `git add` by name; no AI/agent attribution (hook + CI).
- ZERO PYTHON. All new text in English.
- Clean-room: never read pgrust code. Never touch `.track` or the real kube
  context.
- Gates one at a time inside the fleet and rust-build locks. No new dependency.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-consensus/src/raft.rs`
  - `crates/opendb-consensus/src/root_range.rs`
  - `.h2a/RAFT15-REPORT.md`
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
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `crates/opendb-consensus/src/raft/snapshot.rs`
  - `crates/opendb-node/**`
  - `crates/opendb-storage/**`
- **Exception process**:
  - Declare exception ID `BR15-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft15` on `fix/raft-install-review-followups` from `origin/main`.
  - [x] Verify all four findings against `raft.rs`, `root_range.rs`, and `openraft 0.10.2` sources.
  - [x] Declare scope boundaries in `BRANCH.md`.
- [x] **Lot 1 — Finding 3 (P2-3): Capture gate decision once per install (Rule S-8)**
  - [x] Stamp `install_permitted` once on `SnapshotFile` in receiver admission; honor it in `RaftStateMachine::install_snapshot`.
  - [x] Add regression test: gate flip between re-check and SM execution never returns `Err` to openraft.
- [x] **Lot 2 — Finding 1 (P2-1): Release install gate at SM entry and keep elections stable**
  - [x] Move write guard + epoch bump into `InstallGateRelease` on `SnapshotFile` released on `install_snapshot` entry (or `Drop`).
  - [x] Pause follower self-election during `install_full_snapshot` (restoring prior setting after post-install lease refresh) and document the trade-off vs etcd.
  - [x] Add regression test: 3-node cluster heartbeat/election stays stable across a slow SM install past election timeout.
- [x] **Lot 3 — Finding 2 (P2-2): Bound AppendEntries gate waiters and post-acquisition hold**
  - [x] Cap concurrent `AppendEntries` gate waiters and wait timeout in `handle_peer_rpc`, dropping/erring early instead of piling up.
  - [x] Bound post-acquisition `with_raft_state` and store lock under `append_entries_install_gate` in `validate_and_install_staged_snapshot`.
  - [x] Add regression test: waiter cap overflow, wait timeout, and post-acquisition hold timeout.
- [ ] **Lot 4 — Finding 4 (P2-4): Preserve gate state in `trigger_snapshot_fixture`**
  - [ ] Replace permanent `SnapshotGates::enabled()` mutation with a one-shot fixture build permit consumed in `try_create_snapshot_builder(false)`.
  - [ ] Update doc comment and add regression test proving gate state is preserved for both `install_only()` and `disabled()`.
- [ ] **Lot 5 — Final validation**
  - [ ] `make lint`
  - [ ] `make test`
  - [ ] `make test-test-forward`
  - [ ] `make check`
  - [ ] `make scope-check`
  - [ ] `make check-no-python`
  - [ ] `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`
  - [ ] Write `.h2a/RAFT15-REPORT.md` and run `make clean-target`.
