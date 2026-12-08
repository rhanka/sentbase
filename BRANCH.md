# BRANCH — chore/track-2026-12-08

## Objective
Record Track state after the merges of 2026-12-07/08: SB-REC-03 done (PR #59), and the PostgreSQL 19 follow-up decided by the owner on 2026-12-08 ("18 maintenant, 1.31 dès stable").

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `.track/**`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `.github/workflows/**`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - none
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.

## Feedback Loop
- No exception declared.

## Plan / Todo
- [x] SB-REC-03 realized done, evidence PR #59.
- [x] New item SB-PG19 under the lot 1.0 / CNPG parent.
- [x] `track validate` OK.
