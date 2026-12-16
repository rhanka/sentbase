# Chore: Record merged lots and follow-up items in Track (2026-12-15, evening)

## Objective
Record in Track the lots merged on 2026-12-15 (ODB-SQL-30 via PR #104, ODB-RAFT-08 via PR #106) and the follow-ups: ODB-RAFT-13 (two residual deadline gaps from the PR #106 control review), ODB-DEP-05 (drop EXPOSE 7300 from Dockerfile.alpine at the next admitted rebuild), ODB-DEV-06 (shared cargo target for lane worktrees); ODB-CLI-00, opened by mistake, is recorded as cancelled (out of sentbase scope).

## Scope / Guardrails
- Scope limited to the Track journal (`.track/`) and this `BRANCH.md`; no source, test, tool or doc change.
- Track writes go through the `track` CLI only; `.track/` stays append-only.
- Make-only workflow; commits via `make commit`; no AI/agent attribution. Zero Python. English.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `.track/events.jsonl`
  - `.track/head.json`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `crates/**`
  - `tools/**`
  - `tests/**`
  - `docs/**`
  - `deploy/**`
  - `Makefile`
  - `Cargo.toml`
  - `.github/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - none

## Feedback Loop
- none

## Plan / Todo (lot-based)
- [x] **Lot 1 — Track journal**: commit the appended events (realizations and new items).
