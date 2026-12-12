# Chore: Record merged lots and follow-up items in Track

## Objective
Close in Track the lots whose work is on `main` (ODB-SQL-24, ODB-GOV-10, ODB-GOV-15, ODB-GOV-02,
ODB-GOV-09, ODB-SQL-25, ODB-GOV-12, ODB-GOV-14) with their PR evidence, and file the follow-up items
that the merged reviews and the current code left open.

## Scope / Guardrails
- Scope limited to the Track journal (`.track/`) and this `BRANCH.md`; no source, test, tool or doc change.
- Track writes go through the `track` CLI only; `.track/` stays append-only and is never edited by hand.
- Make-only workflow; branch work in worktree `tmp/trackfu`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- No push, no PR from this lane.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `.track/**`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Dockerfile*`
  - `Cargo.toml`
  - `Cargo.lock`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
  - `crates/**`
  - `packages/**`
  - `tools/**`
  - `tests/**`
  - `docs/**`
  - `plan/**`
  - `spec/**`
  - `rules/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `.h2a/**`
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline and constraints**
  - [x] Read `track --help` and `track item --help`; inspect the existing items, kinds, parents and links.
  - [x] Confirm scope boundaries; no `BRxx-EXn` exception needed.
- [x] **Lot 1 — Close the merged lots with PR evidence**
  - [x] ODB-SQL-24 (PR #69 `9962c6d`), ODB-GOV-10 (PR #70 `d2b4272`, superseded by PR #71/#72), ODB-GOV-15 (PR #68 `6feae31`).
  - [x] ODB-GOV-02 (PR #65 `e943cd9`), ODB-GOV-09 (PR #66 `de4ebf1`), ODB-SQL-25 (PR #67 `d75044d`).
  - [x] ODB-GOV-12 and ODB-GOV-14, whose work is the import on `main`; the archive half stays on SB-GOV-07.
  - [x] Record each PR and SHA as an `evidence` link, then move the item to `done`.
- [x] **Lot 2 — File the follow-up items**
  - [x] ODB-SQL-28 (FK SQLSTATE 23503), ODB-SQL-29 (semantic Parse from a typed planner), ODB-TXN-10 (25P02 on any failed block).
  - [x] ODB-EXEC-08 (streaming bounded portal reads), ODB-SQL-30 (composite key residual P2 tests), ODB-GOV-16 (docs residual P2s).
  - [x] ODB-TXN-05 and ODB-RAFT-10 already exist; no duplicate created.
- [x] **Lot 3 — Verification**
  - [x] `track validate`: 658 events, integrity and desync clean.
  - [x] `make scope-check`: OK, 3 paths.
  - [x] `make vitest`: 81 files, 1487 tests passed.
- [x] **Lot 4 — Commit**
  - [x] Stage the exact paths from `git status --short`.
  - [x] `make commit MSG="chore(track): record merged lots and follow-up items"` (`39ef84b`).
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
