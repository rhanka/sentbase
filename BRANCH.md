# Test: Before measurement probe for PR #176

## Objective
Run the PR #176 retained-document rewrite measurement test on `origin/main` (`1437a5fb`) in GitHub CI to collect baseline ("before") numbers.

## Scope / Guardrails
- Scope limited to the consensus crate and this temporary branch plan.
- Use the worktree `tmp/wedge-fix` and the repository Make targets.
- Commit via `make commit` with the attribution hook enabled.
- Use English for committed text. Run Rust builds and tests in GitHub CI.
- Temporary probe branch; remove this plan in the last commit before pushing.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**
  - `crates/opendb-consensus/**`
  - `BRANCH.md`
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
- Base `1437a5fb` (`origin/main`) confirmed.
- Derived from `76719873:BRANCH.md` and narrowed to `crates/opendb-consensus/**` and `BRANCH.md` for the before measurement probe.

## Plan / Todo (lot-based)
- [ ] **Lot 1 — Before measurement**
  - [ ] Port `measure_retained_metadata_saves_cost` identically from `22ea31b3`.
  - [ ] Verify attribution and scope (`SCOPE_RANGE=origin/main...HEAD make scope-check`).
  - [ ] Remove this temporary plan before pushing to collect CI `MESURE-176` output.
