# Fix peer vote exchange deadline

## Objective

- [ ] Allow delayed peer vote replies to complete within the minimum election timeout.

## Scope / Guardrails

- [x] Limit tracked changes to consensus code and this plan.
- [x] Use the branch worktree and Make targets for repository workflows.
- [x] Keep transport fault injection test-only and use CI for Rust compilation and tests.
- [x] Keep the soak correction report as a local artifact.

## Branch Scope Boundaries (MANDATORY)

- **Allowed Paths (implementation scope)**:
  - `crates/opendb-consensus/**`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `crates/opendb-consensus/Cargo.toml` (dependency changes)
- **Exception process**:
  - Declare a `BRxx-EXn` exception with reason, impact, and rollback in the feedback loop.

## Feedback Loop

- [x] Confirm the checkout and scope with `harness check branch`.
- [x] Verify OpenRaft supplies its minimum election timeout as the Vote hard TTL.

## Plan / Todo (lot-based)

- [x] **Lot 1 — Budget**
  - [x] Implement and unit-test the election-bounded budget in `crates/opendb-consensus/src/peer_tls.rs`.
- [ ] **Lot 2 — Transport**
  - [ ] Use the vote budget and exercise delayed replies with a three-node cluster in `crates/opendb-consensus/src/raft.rs`.
- [ ] **Final validation**
  - [ ] Run scope and attribution checks and verify the Rust tests in GitHub CI.
  - [ ] Owner sign-off and plan removal before merge.
