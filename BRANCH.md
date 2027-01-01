# Fix: Bound retained Raft metadata writes

## Objective
Remove full retained-log rewrites from the election and commit metadata path while preserving durable Raft acknowledgments and the S4 and B5 publication boundaries.

## Scope / Guardrails
- Scope limited to the consensus crate and this branch plan.
- Use the worktree `tmp/wedge-fix` and the repository Make targets.
- Commit via `make commit` with the attribution hook enabled.
- Use English for committed text. Run Rust builds and tests in GitHub CI.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**
  - `crates/opendb-consensus/**`
  - `BRANCH.md`
  - `docs/roadmap/raft-snapshots-upgrade-runbook.md` (exception `BRWP-EX1` only)
- **Forbidden Paths (must not change in this branch)**
  - `Makefile`
  - `Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when outside Allowed Paths)**
  - Other crates and recovery tooling.
- **Exception process**
  - Declare a `BRxx-EXn` exception in the Feedback Loop with its reason, impact, and rollback strategy before editing.

## Feedback Loop
- Base `c79841e4` confirmed. The diagnostic is updated in the local, ignored `.h2a` directory.
- V2 keeps its existing rollback contract. The first metadata save after v3 selects a durable sidecar through the v4 document marker. A binary that can recover only the inline state rejects v4.
- **Exception `BRWP-EX1`** (declared by the conductor, 2027-01-01, before editing): allow `docs/roadmap/raft-snapshots-upgrade-runbook.md` in this branch. Reason: cross-review condition 2 — the rollback runbook must state that a v3-capable binary without the sidecar also rejects v4 from the first post-v3 metadata save, closing that downgrade. Impact: documentation only, no behavior change. Rollback: revert the docs commit.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline and constraints**
  - [x] Confirm worktree and run `harness check branch`.
  - [x] Confirm scope boundaries.
- [x] **Lot 1 — Metadata writes**
  - [x] Add a test that counts retained-document replacements per metadata-only save.
  - [x] Preserve synchronous durability and recovery across the metadata update.
  - [x] Verify attribution and scope.
- [ ] **Lot 2 — Final validation**
  - [x] Verify the regression and the existing suite in GitHub CI.
  - [ ] Owner sign-off and removal of this plan before merge.
