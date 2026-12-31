# Fix: Proposal Lane Bounded Observer and Term-Barrier Recovery

## Objective
Fix indefinite `57P03` (`busy: proposal lane degraded`) lockouts by replacing the unbounded post-expiry observer and bare `Arc<AtomicBool>` with an epoch-owned degraded context, a bounded post-expiry observer grace (`<= 2s`), and stateless full-ID term-barrier reopening (including same-term advance) with zero format change and zero automatic stepdown, as bounded by the amendment review verdict (`APPROVE-BORNÉ`).

## Scope / Guardrails
- Scope limited to `crates/opendb-consensus/src/root_range.rs`, `crates/opendb-consensus/src/raft.rs`, and `BRANCH.md`.
- No local cargo/rust build in this session (workstation disk below threshold); GitHub CI builds and runs tests.
- Commits via `make commit` after `make scope-check SCOPE_RANGE=origin/main...HEAD`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- No new production fault-injection hooks, no `proposal_id` format change, no automatic stepdown, no snapshot/jitter changes.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-consensus/src/root_range.rs`
  - `crates/opendb-consensus/src/raft.rs`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `crates/opendb-consensus/Cargo.toml`
  - `crates/opendb-node/**`
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: none
- conductor/owner: amendment verdict `APPROVE-BORNÉ` governs scope (§1-§8, tests T1/T2/T3/T5/T6/T7/T8/T9, no stepdown, no format change, no jitter/snapshot executor change).

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/prop-lane` on `fix/proposal-lane-recovery` from `origin/main` (`735b8d20`) and `harness check branch` (`PASS C1`).
  - [x] Confirm scope boundaries from amendment verdict; no `BRxx-EXn` exceptions needed.
- [x] **Lot 1 — Epoch-owned proposal lane context and stateless reconciliation**
  - [x] Replace bare `Arc<AtomicBool>` in `ProposalLane` (`root_range.rs`) with mutex-guarded `DegradedLaneState` carrying `(epoch, fence_leader, base_index, tx_id_range, degraded_at)`.
  - [x] Enforce `MAX_POST_EXPIRY_OBSERVER_GRACE = 2s` and `degraded_recovery_timeout` bounds `[10s, 30s]` (default `20s`) as alert/escalation only (no stepdown).
  - [x] Add structured transition logging `(epoch, T_enq, I_base, applied_full_id, disposition)` and observer lifecycle counters.
  - [x] Re-evaluate the barrier statelessly in `begin_proposal_until` without acquiring `lane.active` to clear `degraded`.
- [x] **Lot 2 — Bounded observer and full-ID barrier predicate**
  - [x] Add pure `evaluate_barrier_term` predicate (`HigherTermBarrier` and `SameTermAdvance`, no metrics, no lexicographic ordering) in `raft.rs`.
  - [x] Add `verify_barrier_and_attribute` verifying local full-ID identity via `check_session_floor` (including purged prefix branches) and attributing the fenced slot via `tx_id` range + `rejections`.
  - [x] Update `submit_expect` to capture `fence.leader` and `fence.base.index` before enqueue, bound post-expiry stream wait to `<= 2s`, drop the stream and exit on grace expiry keeping `degraded`, and remove the unconditional final store.
- [x] **Lot 3 — Regression tests (T1, T2, T3, T5, T6, T7, T8, T9)**
  - [x] Add `proposal_lane_recovery_tests` in `raft.rs` using existing test fixtures and no new production hooks.
- [ ] **Lot 4 — Delivery & CI verification**
  - [ ] Run `make scope-check SCOPE_RANGE=origin/main...HEAD` and `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`.
  - [ ] Commit atomically via `make commit`, push branch, open PR with cause/fix/tests summary.
  - [ ] Monitor/report CI build & test status; update `.h2a/proposal-lane-fix-report.md`.
