# Fix: Wait for committed counter in concurrent forwarding test

## Objective
Fix `shipping_concurrent_forwarded_writes_keep_lane_discipline_and_exactly_once` so `wait_for` waits for both `attempted` and `committed` in the served `/status` snapshot before running the existing exact assertions, and prove stability in CI with a temporary 6-iteration loop test reverted additively before removing this plan.

## Scope / Guardrails
- Scope limited to `crates/opendb-node/tests/forward_shipping_matrix.rs` and `BRANCH.md`.
- No production code changes, no weakened assertions, and unchanged `wait_for` timeout (`STARTUP_TIMEOUT = 30s`).
- Work in worktree `tmp/wedge-fix` on branch `fix/shipping-concurrent-wait-committed` from `origin/main` (`b59c280d`).
- Commits via `make commit` with attribution hooks; no force-push or history rewrite.
- Zero Python. All new text in English.
- Rust builds and tests run in GitHub CI only (no local cargo/make build or test).

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `crates/opendb-node/tests/forward_shipping_matrix.rs`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - All other paths, including production code under `crates/opendb-node/src/**`.
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- Base `b59c280d` (`origin/main`) confirmed.
- Evidence from `.h2a/concurrent-journal-report.md` and run `53305611709` (`forward_shipping_matrix.rs:3983`, `committed=38` vs `48`).
- No scope exceptions needed.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/wedge-fix`, branch `fix/shipping-concurrent-wait-committed`, and `harness check branch`.
  - [x] Confirm scope boundaries (`crates/opendb-node/tests/forward_shipping_matrix.rs`, `BRANCH.md`).
- [ ] **Lot 1 — Wait for committed counter and prove stability in CI**
  - [x] Update `wait_for` condition and label in `shipping_concurrent_forwarded_writes_keep_lane_discipline_and_exactly_once` without weakening any assertion or changing the timeout.
  - [x] Add temporary 6-iteration loop test replaying the corrected scenario with full assertions (separate commit).
  - [ ] Push and confirm `shipping-forward-matrix` passes on CI attempt 1 without rerun.
  - [ ] Revert the temporary loop test additively.
- [ ] **Lot 2 — Final validation**
  - [ ] Remove `BRANCH.md` in a separate final commit before pushing.
  - [ ] Confirm final CI green on GitHub without rerun.
