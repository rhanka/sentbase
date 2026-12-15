# Chore: Record merged lots and follow-up items in Track (2026-12-15)

## Objective
Record in Track the lots merged on 2026-12-14/15 (ODB-PLAT-01 via PR #92, ODB-SQL-23 via PR #94, the admin
listener bug 01M9T1M71MYNAP9KN9CZ56FTCR via PR #95) and file the follow-ups the merged reviews left open:
ODB-RAFT-12 (flaky Raft tests under load), ODB-SQL-31 (projection scanner residual lexing gaps, PR #101 review)
and ODB-SQL-32 (row-value comparison, pinned by the ODB-SQL-30 tests).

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
