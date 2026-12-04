# Chore: Record the CNPG security review closure and its follow-up lot in Track

## Objective
Record in Track the merge of PR #34 (Astra security review of CNPG rounds 8–10) and the follow-up lot the owner made
mandatory before the first teardown on poc-ca (owner decision 2026-12-04: merge #34 + follow-up lot).

## Scope / Guardrails
- Scope limited to `.track/` (append-only, written by the `track` CLI) and this `BRANCH.md`.
- Make-only workflow; worktree `tmp/chore-track-cnpg`; commits via `make commit`; no AI/agent attribution; zero Python.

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
- conductor/owner: `acknowledge` — 2026-12-04, PR #34 merged with the remaining findings tracked as a follow-up lot.

## Changes
- Done: SB-CNPG-06 (PR #34, 4c9bc21).
- New to-do under SB-CNPG: SB-CNPG-07..09 (P1: lab move subprocess identity, transient teardown grant expiry, teardown
  check/delete race), SB-CNPG-10..12 (P2), SB-CNPG-13 (RUSTSEC kube-client 1.1.0, rkyv 0.7.46).
- `track validate`: integrity + desync clean.

## Plan / Todo (lot-based)
- [x] **Lot 1 — Track writes** (CLI only, single writer)
- [ ] **Lot N — Final validation**
  - [ ] CI green on the PR; owner sign-off; remove `BRANCH.md` before merge.
