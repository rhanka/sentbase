# Chore: Record the CNPG follow-up lot, the RUSTSEC closure and B.4 progress in Track

## Objective
Record in Track the merges of PR #36 (CNPG follow-up lot, 1afe481) and PR #37 (RUSTSEC kube/rkyv, 67ee2ab), and mark the
engine item ODB-TXN-03 (B.4) in progress (PR #39).

## Scope / Guardrails
- Scope limited to `.track/` (append-only, written by the `track` CLI) and this `BRANCH.md`.
- Make-only workflow; worktree `tmp/chore-track-done`; commits via `make commit`; no AI/agent attribution; zero Python.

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
- conductor/owner: `acknowledge` — owner GO on PR #36 and PR #37 (2026-12-05).

## Changes
- Done: SB-CNPG-07..12 (PR #36), SB-CNPG-13 (PR #37). In progress: ODB-TXN-03 (PR #39).
- `track validate`: integrity + desync clean.

## Plan / Todo (lot-based)
- [x] **Lot 1 — Track writes** (CLI only, single writer)
- [ ] **Lot N — Final validation**: CI green; owner sign-off; remove `BRANCH.md` before merge.
