# Chore: align agent permissions with the other owner projects

## Objective
Remove the ask list that stalls unattended agents in auto mode, allow reads and selective staging, keep a
short deny list, and add `make clean-target` for disk cleanup (owner decision 2026-12-12).

## Scope / Guardrails
- Scope limited to the agent permission policy, its guard test, its documentation and one Makefile target.
- Make-only workflow; branch work in worktree `tmp/perm11`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `.claude/settings.json`
  - `tests/tools/agent-settings.test.ts`
  - `docs/agent-permissions.md`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Makefile` (BR16-EX1)
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- BR16-EX1 (`Makefile`): add the `clean-target` target, which removes `$(WORKTREE)/target`.
  - Reason: agents free disk space after each finished lane; a bare `rm -rf` triggers Claude Code's
    built-in check whatever the permission rules say.
  - Impact: one new phony target; no existing target changes.
  - Rollback: delete the four added lines.
- owner: `acknowledge`. The owner chose "align the rules with the other projects" on 2026-12-12, by
  AskUserQuestion in this session.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Worktree `tmp/perm11` from `origin/main`; scope declared; BR16-EX1 declared.
- [x] **Lot 1 — Policy alignment**
  - [x] `.claude/settings.json`: no ask list; reads, `git add <files>` and `make clean-target` allowed;
        short deny list (force push, hook bypass, `git clean -f`, whole-tree staging, root deletion,
        destructive repository and Docker commands, kubectl, Python, `.env` reads).
  - [x] Guard test rewritten to the aligned policy; documentation rewritten.
  - [x] `make clean-target` added (BR16-EX1).
  - [x] Lot gate: `make vitest` + `make scope-check` + `make check-attribution`.
- [ ] **Lot N — Final validation**
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Remove `BRANCH.md` in the last commit before merge.
