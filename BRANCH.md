# Chore: Record merged PRs and the pgrust and engine decisions in Track

## Objective
Record in Track the merges of PR #29, #30 and #31 and the owner decisions of 2026-11-29 (pgrust dossier) and 2026-12-01
(engine reframe r3: D-B B1, PostgreSQL 18.7 oracle, PG18 parity bars).

## Scope / Guardrails
- Scope limited to `.track/` (append-only, written by the `track` CLI) and this `BRANCH.md`.
- Make-only workflow; worktree `tmp/chore-track-engine`; commits via `make commit`; no AI/agent attribution; zero Python.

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
- conductor/owner: `acknowledge` — pgrust decisions recorded 2026-11-29 (PGR-D1 A and pgrust abandoned, D2 lab witness, D3 A,
  D4 B); engine reframe r3 decisions 2026-12-01 (D-B B1, PG 18.7 oracle, PG18 parity bars).

## Changes
- Done: SB-GOV-06 (PR #29), SB-LAKE-03 (PR #30), SB-CNPG-04 and SB-CNPG-05 (PR #31), SB-LAKE-05 (pgrust dossier),
  SB-LAKE-06 (engine reframe r3).
- New to-do: ODB-SQL-27 (PG 18.7 regression oracle kit, EN2), ODB-POC-18 (pgbench parity bar), ODB-POC-19 (pgrust lab
  comparison, max 16 lane-hours), ODB-KUBE-13 (experimental engine image, D-B B1).
- `track validate`: integrity + desync clean.

## Plan / Todo (lot-based)
- [x] **Lot 1 — Track writes** (CLI only, single writer)
- [ ] **Lot N — Final validation**
  - [ ] CI green on the PR; owner sign-off; remove `BRANCH.md` before merge.
