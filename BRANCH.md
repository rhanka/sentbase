# Chore: Record macro-plan wave 1 lots in Track

## Objective
Record the wave 1 lots of the macro plan r3: lot 1.0 stage A (PR #51) and lot 0.2 stage A (PR #52) done, their stage B
follow-ups, and L0-3 (PR #53) in progress.

## Scope / Guardrails
- Scope limited to `.track/` (append-only, written by the `track` CLI) and this `BRANCH.md`.
- Make-only workflow; worktree `tmp/chore-track-wave1`; commits via `make commit`; no AI/agent attribution; zero Python.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `.track/**`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - none

## Feedback Loop
- conductor/owner: `acknowledge` — owner GO on PR #51 and PR #52 (2026-12-07).

## Changes
- SB-CNPG: SB-REC-01 (lot 1.0 stage A, done), SB-REC-02 (lot 1.0 stage B, to do).
- SB-GOV: SB-GOV-ADM-01 (lot 0.2 stage A, done), SB-GOV-ADM-02 (lot 0.2 stage B, to do).
- ODB-PLAT: ODB-PLAT-L03 (L0-3 conformance suite, in progress).
- `track validate`: integrity + desync clean.

## Plan / Todo (lot-based)
- [x] **Lot 1 — Track writes** (CLI only, single writer)
- [ ] **Lot N — Final validation**: CI green; owner sign-off; remove `BRANCH.md` before merge.
