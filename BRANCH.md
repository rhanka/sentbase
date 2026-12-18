# Chore: Record ODB-RAFT-09 progress and the ODB-RAFT-14 follow-up in Track (2026-12-17)

## Objective
Record in Track that ODB-RAFT-09 (Raft snapshots and log compaction) is in progress — design PR #108 and lots 09a–09d merged via PRs #112, #115, #116, #117 — and the follow-up item ODB-RAFT-14 (five minor review findings from 09a and 09b, hardened before or in lot 09e).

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
