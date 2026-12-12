# Chore: make the conductor permissions non-blocking

## Objective
Broad allow list for the conductor's normal work, no ask list, a short deny list, and a wider
`make clean-target` (owner mandate 2026-12-12: the conductor must never be blocked).

## Scope / Guardrails
- Scope limited to the agent permission policy, its guard test, its documentation and one Makefile target.
- Zero Python. All new text in English. No AI/agent attribution in commits.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `.claude/settings.json`
  - `tests/tools/agent-settings.test.ts`
  - `docs/agent-permissions.md`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Makefile` (BR17-EX1)
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- BR17-EX1 (`Makefile`): `clean-target` also removes `tmp/toolchain`.
  - Reason: agents free disk space without a bare `rm -rf`.
  - Impact: one recipe line changes.
  - Rollback: restore the previous recipe line.
- owner: `acknowledge` (mandate 2026-12-12).

## Plan / Todo (lot-based)
- [x] **Lot 1 — Policy**: settings, guard test, documentation, `clean-target`.
- [ ] **Lot N — Final validation**
  - [ ] CI green; remove `BRANCH.md` in the last commit before merge.
