# Chore: Record engine B.4 done and the E.2 coalescing follow-up in Track

## Objective
Record the merge of PR #39 (engine B.4, per-session transaction buffer, 38f8d0c) and add the follow-up item agreed with the
owner: restore cross-client commit coalescing (E.2) outside the raft path, to be done with B.3.

## Scope / Guardrails
- Scope limited to `.track/` (append-only, written by the `track` CLI) and this `BRANCH.md`.
- Make-only workflow; worktree `tmp/chore-track-b4`; commits via `make commit`; no AI/agent attribution; zero Python.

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
- conductor/owner: `acknowledge` — owner GO on PR #39 (2026-12-06), with the E.2 coalescing trade-off accepted.

## Changes
- Done: ODB-TXN-03 (B.4, PR #39). New to-do: ODB-TXN-09 (restore E.2 coalescing outside the raft path, with B.3).
- `track validate`: integrity + desync clean.

## Plan / Todo (lot-based)
- [x] **Lot 1 — Track writes** (CLI only, single writer)
- [ ] **Lot N — Final validation**: CI green; owner sign-off; remove `BRANCH.md` before merge.
