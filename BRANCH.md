# Decision records for Raft 11k enablement (11k-0a)

## Objective
Commit the owner decision records that §5.2 of the 11k design relies on, and correct the mTLS spec statuses (§2.8), before any 11k-1 work starts. Owner answer of 2026-12-26: option A on every question Q1–Q9.

## Scope / Guardrails
- Scope limited to decision records and spec corrections only. No code change in this lot.
- Make-only workflow; branch work in worktree `tmp/raft11k0`.
- Commits via `make commit MSG="..."`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- Text-only lot: no local cargo build or test run (disk below the 55 GiB build gate). Validation is `make scope-check`, `make check-attribution`, and diff review; CI runs after push.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `.track/**`
  - `docs/specs/2026-12-19-raft-peer-mtls-design.md`
  - `docs/specs/2026-12-22-raft-enable-11k-design.md`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `crates/**`
  - `Makefile`
  - `Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
  - anything not listed under Allowed Paths
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - none in this lot
- **Exception process**:
  - Declare exception ID `BR11K0-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- conductor 2026-12-26: owner decided option A on Q1–Q9 (relayed by swarm); 11k-1 stays blocked until these records are committed.

## Plan / Todo (lot-based)
- [ ] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft11k0` and `harness check branch`.
  - [x] Confirm scope boundaries; no exception declared.
- [ ] **Lot 1 — Decision records**
  - [x] Record Q1–Q9 = A in Track and in §5.2 of the 11k design; correct OQ-13 / OQ-4 / OQ-11 statuses and the §2.8 lines in the mTLS spec; commit the Track log.
  - [x] Lot gate: `make scope-check` + `make check-attribution ATTRIBUTION_RANGE=origin/main...HEAD`
- [ ] **Lot N — Final validation**
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
