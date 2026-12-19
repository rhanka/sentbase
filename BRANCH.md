# Fix: raft 09g drill — shutdown() must quiesce and join all commit.wal writers

## Objective
CI on main-based PRs fails deterministically (PR #132, runs 50444719685 and
50444723417) on `raft::tests::rolling_upgrade_drill_pre_lot_to_finalized_purge_and_one_way_door_09g`
(panic at crates/opendb-consensus/src/raft.rs:27211: "failed pre-lot startup check
must leave data dir byte-identical"; commit.wal differs between before_files and
after_files). Root cause: `RootRangeRaftHarness::shutdown()` returns while tasks
that can still write `commit.wal` are neither quiesced nor joined — the openraft
0.10.2 state-machine worker (openraft joins only the core task), the `WalWriter`
task (JoinHandle discarded in `WalWriter::spawn_with_commit_delay`), and the
store-owned background snapshot build (JoinHandle discarded at raft.rs:7152; its
B5 step calls `attempt_wal_rotation`, which renames over `commit.wal`).
Classification: PRODUCTION defect — shutdown returns while writes into the data
dir continue. Fix: make shutdown() quiesce and join those writers, with no new
Err path into openraft (spec Rule S-8), plus a regression test asserting the data
dir is byte-stable after shutdown() returns under a pending apply and an
in-flight background build.

## Scope / Guardrails
- Scope limited to the raft shutdown quiescence fix and its regression test.
- Make-only workflow; branch work in worktree `tmp/raft09g-drillfix`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- Clean-room: never read pgrust code. Never touch the real kube context.
- No rebase, no push. No new dependency.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `crates/opendb-consensus/src/raft.rs`
  - `crates/opendb-consensus/src/root_range.rs`
  - `crates/opendb-storage/src/wal_writer.rs`
  - `crates/opendb-storage/src/wal.rs` (only if a join/close primitive is needed there)
  - `BRANCH.md`
  - `.h2a/RAFT09G-DRILLFIX-REPORT.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `docs/specs/2026-12-16-raft-snapshots-design.md` (spec text updates only if the fix changes documented shutdown semantics)
  - `crates/opendb-storage/src/**` beyond wal_writer.rs/wal.rs
- **Exception process**:
  - Declare exception ID `BR09GDF-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- (no exceptions declared so far)

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft09g-drillfix` and branch `fix/raft-09g-drill-quiesce`.
  - [x] Confirm scope boundaries; no `BR09GDF-EXn` exceptions needed so far.
  - [x] Root cause evidenced (see report): openraft 0.10.2 `try_shutdown` joins
        only the core task (registry raft/mod.rs:2773-2787); SM worker handle
        `join_handle` is `#[allow(dead_code)]` (core/sm/handle.rs:27-28); core
        exits on control-channel close (core/raft_core.rs:1506-1508) while the
        SM worker drains queued applies unjoined; `WalWriter::spawn_with_commit_delay`
        discards the writer JoinHandle (wal_writer.rs:75-84);
        `run_background_snapshot_build` spawn discards its handle (raft.rs:7152)
        and its B5 step rotates commit.wal (raft.rs:8094 → 6233-6514).
  - [x] Classification: PRODUCTION defect (shutdown returns while data-dir writes continue).
- [x] **Lot 1 — Quiesce and join commit.wal writers in shutdown()**
  - [x] WalWriter: retain the writer JoinHandle; add a close+join that drains
        queued appends and awaits the task; wire it through RootRange.
  - [x] Store/harness shutdown: after `raft.shutdown()` returns, wait for
        in-flight state-machine applies to drain (no new apply batches can
        start once the core is stopped), join the WalWriter, and signal+join
        any in-flight background snapshot build — mirroring the existing
        forwarder/prober join pattern (raft.rs:3574-3604). No new Err path
        into openraft (Rule S-8).
  - [x] Lot gate: `make lint` + `make test` + `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`
- [x] **Lot 2 — Regression test**
  - [x] Test asserting the data dir is byte-stable after shutdown() returns,
        under a pending apply and an in-flight background build
        (`shutdown_quiesces_all_data_dir_writers`).
  - [x] Drill test loop: run
        `rolling_upgrade_drill_pre_lot_to_finalized_purge_and_one_way_door_09g`
        at least 30 iterations; report the count. (30/30 PASS after also adding
        a deterministic applied-index catch-up wait before Stage 5 — a separate
        test-only replication-lag race proven by debug output: voter 2 could
        build/purge/rotate on an early prefix while the final Stage-4 entries
        were still replicating, so Stage 6 recovered fewer rows than
        `final_tx - 4`.)
- [x] **Lot 3 — Final validation**
  - [x] `make lint`, `make test`, `make test-test-forward`, `make check`,
        `make scope-check`, `make check-no-python`,
        `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD` — one at a
        time inside the locks. All PASS.
  - [x] Report at `.h2a/RAFT09G-DRILLFIX-REPORT.md`, copied to
        `/home/antoinefa/src/sentbase/tmp/packets/RAFT09G-DRILLFIX-REPORT.md`.
  - [x] `make clean-target` at the end; no uncommitted work left.

- [x] **Lot 4 — Review r1 fixes (cross-family review, CHANGES)**
  - [x] P1 lost shutdown wakeup in `writer_loop_with_shutdown` (wal_writer.rs):
        the loop checked `shutdown.flag` and only later registered
        `shutdown.notify.notified()` inside `select!`; `shutdown()` stores the
        flag then `notify_waiters()` (no permit), so a wakeup landing between
        the check and the registration was lost and `rx.recv()` blocked
        forever (sender clones keep the channel alive) — the WAL join and
        harness shutdown hung. Fixed race-free with register-then-recheck:
        create the `Notified` future, pin it, `enable()` it, re-check the flag,
        only then `select!` — the same pattern the harness uses for
        `sm_exited`. No new dependency.
  - [x] Deterministic regression test
        `shutdown_wakeup_between_flag_check_and_registration_is_not_lost`
        (wal_writer.rs): a cfg(test) `ShutdownRaceHook` (two barriers) pauses
        the loop between the flag check and the registration; the test sets
        the flag and calls `notify_waiters()` while paused, releases the loop,
        and asserts `shutdown()` completes within a 5s timeout with appends
        refused afterwards. Loop: 10/10 PASS.
  - [x] P2-1 (bounded timeout / log on the WAL join if fsync is stuck):
        documented in the `WalWriter::shutdown` doc comment — the join is
        deliberately unbounded because no write may outlive shutdown (a
        timeout would re-open the data-dir write window); opendb-storage has
        no tracing dependency and new dependencies are forbidden, so a stuck
        fsync surfaces via the WAL failure path instead. No code change.
  - [x] P2-3: `snapshot_files` helper in
        `shutdown_quiesces_all_data_dir_writers` now skips non-file entries
        instead of panicking on subdirectories.
  - [x] P2-2 (source-scan order coupling): skipped — reviewer marked it
        non-blocking.
  - [x] Re-ran `shutdown_quiesces_all_data_dir_writers` and the 09g drill
        test: both PASS.
