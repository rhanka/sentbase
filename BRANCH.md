# Fix: ODB-RAFT-22 shutdown_quiesces_all_data_dir_writers load flake

## Objective
Root-cause the twice-observed failure of `raft::tests::shutdown_quiesces_all_data_dir_writers`
(crates/opendb-consensus/src/raft.rs, added by PR #134 / ODB-RAFT-21) under heavy machine
load (load average 35-43): "shutdown completes after gates released: Elapsed(())" after its
15 s timeout. Classify between (a) slowness under load and (b) an intermittent liveness bug
in the shutdown quiescence path, with end-to-end evidence over every await on the path;
then apply the matching remedy — (a): event-driven waits, a generous bounded timeout and a
diagnostic dump naming the pending join on timeout; (b): a production fix with no new Err
path into openraft (Rule S-8) plus a deterministic regression test.

## Scope / Guardrails
- Scope limited to the shutdown quiescence test and its diagnostics in
  `crates/opendb-consensus/src/raft.rs` (test module only unless the evidence shows a
  production liveness defect).
- Make-only workflow; branch work in worktree `tmp/raft22` on `fix/raft-shutdown-test-liveness`.
- Commits via `export DOCKER_CONTEXT=kiri; make commit MSG="..."`; selective `git add`;
  no AI/agent attribution (hook + CI).
- Zero Python. Clean-room (never read pgrust code). Never read `.env` files or touch the
  real kube context. All new text in English.
- Do not rebase, do not push. No new dependency.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-consensus/src/raft.rs`
  - `.h2a/RAFT22-REPORT.md`
  - `crates/opendb-storage/src/wal_writer.rs` (BR22-EX1: read-only `join_pending` accessor only)
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `docker-compose*.yml`
  - `Dockerfile*`
  - `Cargo.toml`
  - `rust-toolchain.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `tools/check-attribution.sh`
  - `LICENSE`
  - `docs/specs/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Cargo.lock`
- **Exception process**:
  - Declare exception ID `BR22-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- **Exceptions declared**:
  - `BR22-EX1` — `crates/opendb-storage/src/wal_writer.rs`: adds one `#[doc(hidden)] pub fn
    join_pending(&self) -> bool` accessor (no behavior change; review r1 replaced the r0
    `handle_pending`, which read the handle slot that `shutdown()` empties before the join
    await and so reported false during a pending join) so the consensus crate's
    tests can report whether the WAL writer join is in flight in the ODB-RAFT-22
    timeout diagnostic dump. Reason: dependency crates compile without `cfg(test)`, so a
    test-only observer must be a plain public item; the dump must name the pending WAL
    writer join per the task instruction. Impact: one read-only accessor plus one
    `AtomicBool` set around the join await, no production behavior change, no new
    dependency. Rollback: delete the accessor, the flag, and the one call
    site in the raft.rs test diagnostic.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft22` on `fix/raft-shutdown-test-liveness` (from origin/main).
  - [x] Declare this `BRANCH.md` scope before editing.
- [x] **Lot 1 — Root cause, evidence first**
  - [x] Read the full shutdown path end to end: `RootRangeRaftHarness::shutdown`
    (raft.rs:3740), `RootRangePeerServer::shutdown` (root_range.rs:2080), the SM worker
    join (`sm_exited` / `SignaledStateMachine::drop`), the background-build handle join
    loop, `WalWriter::shutdown` (wal_writer.rs:150), openraft 0.10.2 `Raft::shutdown`
    and `core/sm/worker.rs`.
  - [x] For each await on the path, state what wakes it and whether that wake can be
    lost or never sent.
  - [x] Classify (a) vs (b) with file:line evidence. **Classification: (a) slowness
    under load.** Every await on the path has a wake source that cannot be lost
    (register-then-recheck patterns verified in the WalWriter loop, the `sm_exited`
    wait, the forwarder and the prober; the SM command channel senders are core-owned
    or weak so the channel closes at core exit; the build-handle list cannot re-arm
    because builds spawn only from the joined SM worker). The failure is aggregate
    latency of uninterruptible spawn_blocking + fsync steps under load average 35-43
    exceeding the fixed 15 s timeout.
- [x] **Lot 2 — Remedy**
  - [x] If (a): make the test robust — event-driven waits (`wait_apply_parked`,
    step-timeline blocking observation), generous bounded timeout (60 s), diagnostic
    dump on timeout naming the pending join (`shutdown_diagnostic_dump` + per-step
    `record_shutdown_step` timeline + `WalWriter::join_pending`).
  - [ ] If (b): production fix with no new Err path into openraft (Rule S-8) plus a
    deterministic regression test forcing the interleaving. — Not applicable: (a).
  - [x] Lot gate: `make lint` + targeted test run. (targeted run green; lint in Lot 4)
- [x] **Lot 3 — Loop evidence**
  - [x] Loop the test at least 50 times; record pass/fail counts.
    **50 iterations: 49 pass, 1 fail — the single failure (iteration 22) was at
    fixture startup (`wait_for_leader` 10 s timeout in
    `start_single_node_snapshot_harness`, raft.rs:12463, "single node elects
    itself"), before the shutdown path is reached: a pre-existing load
    sensitivity of the shared fixture, not the shutdown quiescence wait. The
    machine load average was 17-20 during this loop (other tenants).**
  - [x] Loop at least 10 times while another `make test` runs on the machine;
    record counts. **12 iterations concurrent with a full workspace
    `make test`: 12 pass, 0 fail, at load average 48.89 (above the 35-43 of
    the original failures). The concurrent full `make test` itself showed 13
    failures in other untouched raft tests (leader-election/install-gate
    timing flakes); all 13 passed on rerun without concurrent load — noted
    per the load-flake instruction.**
- [x] **Lot 4 — Final validation**
  - [x] Gates one at a time under the fleet/build locks: `make lint` (exit 0),
    `make test` (exit 0), `make test-test-forward` (exit 0), `make check`
    (exit 0), `make scope-check` (exit 0), `make check-no-python` (exit 0),
    `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD` (exit 0).
    Intermediate attempts flaked only in untouched tests under external load;
    every flake passed on rerun (listed in `.h2a/RAFT22-REPORT.md`).
  - [x] Report `.h2a/RAFT22-REPORT.md` copied to
    `/home/antoinefa/src/sentbase/tmp/packets/RAFT22-REPORT.md`;
    `make clean-target` run at the end.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
- [x] **Lot 5 — Review r1 fixes (cross-family review, Gemini Helium, verdict CHANGES)**
  - [x] Verify every review point against the code before changing anything
    (all confirmed; classification (a) stands — see `.h2a/RAFT22-REPORT.md`
    "Review r1 fixes").
  - [x] P1: `shutdown_diagnostic_dump` no longer blocks on the store mutex
    (`try_lock` + `unknown(store_locked)`); regression test
    `shutdown_diagnostic_dump_returns_while_store_mutex_is_held` proves the
    dump returns while the store mutex is held.
  - [x] P2: join-pending `AtomicBool` flags replace the handle-slot reads
    that reported false during pending joins (`WalWriter::join_pending`,
    `forwarder_join_pending`, `prober_join_pending`,
    `background_builds_join_pending`); BR22-EX1 updated.
  - [x] P2: `apply_gate` guard held across the whole `apply()` body again
    (origin/main semantics) + drop guard resetting `apply_parked` on
    cancellation.
  - [x] P2: 30 s blocking-observation timeout panics with the diagnostic
    dump; `wait_apply_parked` and the observation loop are genuinely
    event-driven (register-then-recheck on new notifies); measured
    post-release shutdown latency printed on success.
  - [x] Report hygiene: line numbers/call names refreshed, commit list
    includes `b458bc2`, Lot 0 parent box ticked.
  - [x] Lot gate: `make lint` (exit 0) + `make test` (exit 0 on rerun; first
    attempt flaked 2 untouched raft tests at load 21-43 —
    `append_entries_install_gate_bounds_waiters_and_post_acquisition_hold`,
    `install_election_pause_starts_at_gate_acquisition_and_restores_on_error`;
    both passed in isolation and on rerun, noted per the load-flake
    instruction) + `make test-test-forward` (exit 0) + `make check` (exit 0)
    + `make scope-check` (exit 0, 3 paths) + `make check-no-python` (exit 0)
    + `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD` (exit 0,
    5 commits), one at a time under the fleet/build locks.
- [x] **Lot 6 — Review r2 fixes (cross-family review, Gemini Helium, verdict CHANGES, 0 P0 / 0 P1 / 4 P2)**
  - [x] Verify every review point against the code before changing anything
    (all confirmed; see `.h2a/RAFT22-REPORT.md` "Review r2 fixes").
  - [x] P2: `ApplyParkedGuard` constructed BEFORE `apply_parked.store(true)`
    and dropped right after the gate is acquired (duplicate manual
    clear/notify removed); regression test
    `cancelled_apply_waiting_on_gate_clears_apply_parked` aborts an apply
    parked on the gate and asserts `apply_parked` returns to false.
  - [x] P2: post-release latency measured against a `released_at` instant
    captured right after the gate drops (`shutdown_gates_released`), not
    `shutdown_started` (total wall time including the pre-release hold).
  - [x] P2: `blocked_observed` checks `shutdown_handle.is_finished()`
    AFTER `notified.enable()` (register-then-recheck ordering).
  - [x] Hygiene: stale `handle_pending` mentions in BRANCH.md replaced with
    `join_pending`; take()-to-flag window closed by setting each
    join-pending flag while still holding the slot mutex (wal_writer
    `shutdown()`, forwarder/prober joins, background-build join loop);
    cancelling `shutdown()` mid-await documented as leaving the flag
    stuck `true` (handle detached, task keeps running) — accepted, not
    guarded: `shutdown()` is only cancelled as part of harness teardown,
    where the dump's `last step (pending join)` still names the stalled
    join, and a drop guard would risk clearing the flag while the join is
    genuinely still in flight.
  - [x] Lot gate: `make lint` (exit 0) + `make test` (exit 0) +
    `make test-test-forward` (exit 0 on rerun; first attempt flaked 1
    untouched opendb-node pgwire test
    `round_6_lagging_follower_parse_bind_describe_copy_expire_and_recover`,
    passed on rerun, noted per the load-flake instruction) + `make check`
    (exit 0) + `make scope-check` (exit 0, 3 paths) + `make check-no-python`
    (exit 0) + `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`
    (exit 0, 7 commits), one at a time under the fleet/build locks; disk
    floor checked before each compile (59-69 GB free, above the 52 GB floor).
