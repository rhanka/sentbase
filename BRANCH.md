# Chore: record wave 1 merges in track

## Objective
Record in Track that L0-3 (PR #53) and lot 1.0 stage B (PR #56) are merged, with their PR evidence, and
add the follow-up item for the deferred minor findings of the PR #56 cross review.

## Scope / Guardrails
- Track state only, written through the `track` CLI (single writer, append-only `.track/`).
- No code, no docs, no CI change.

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
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- No exception declared.

## Plan / Todo (lot-based)
- [x] **Lot 1 — Track events**
  - [x] `ODB-PLAT-L03` realized `done` with evidence PR #53.
  - [x] `SB-REC-02` realized `done` with evidence PR #56.
  - [x] New `SB-REC-03` (chore) for the deferred P2 findings of the PR #56 cross review.
  - [x] `track validate` OK (607 events, integrity and desync clean).
