# Test: Concurrent forwarded writes journal probe

## Objective
Run an instrumented 8-iteration copy of `shipping_concurrent_forwarded_writes_keep_lane_discipline_and_exactly_once` on `origin/main` (`b59c280d`) in GitHub CI to record leadership transitions, client outcomes, row presence, and `forwarding.origin` counter series without asserting on the counters.

## Scope / Guardrails
- Scope limited to `crates/opendb-node/tests/forward_shipping_matrix.rs` and this temporary branch plan.
- Use the worktree `tmp/wedge-fix` and the repository Make targets.
- Commit via `make commit` with the attribution hook enabled.
- Use English for committed text. Run Rust builds and tests in GitHub CI only.
- Temporary probe branch; remove this plan in the last commit before pushing.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**
  - `crates/opendb-node/tests/forward_shipping_matrix.rs`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**
  - `Makefile`
  - `Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when outside Allowed Paths)**:
  - All other paths, including production code under `crates/opendb-node/src/**`.
- **Exception process**:
  - Declare a `BRxx-EXn` exception in the Feedback Loop with its reason, impact, and rollback strategy before editing.

## Feedback Loop
- Base `b59c280d` (`origin/main`) confirmed.
- Derived from the `probe/176-before-measure` temporary probe pattern and narrowed to `crates/opendb-node/tests/forward_shipping_matrix.rs` and `BRANCH.md`.

## Plan / Todo (lot-based)
- [ ] **Lot 1 — Concurrent forwarded writes journal probe**
  - [ ] Add `probe_concurrent_forwarded_writes_journal` (8 iterations, observer task polling `raft.leaderId` every 100 ms on all 3 nodes, 30 x 100 ms post-storm `forwarding.origin` sampling, row reread via `SELECT id`, `PROBE-CONC` stdout lines, no counter assertions).
  - [ ] Verify attribution and scope (`SCOPE_RANGE=origin/main...HEAD make scope-check`).
  - [ ] Remove this temporary plan before pushing to collect CI `PROBE-CONC` output.
