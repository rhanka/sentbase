# Chore: least-privilege agent permissions in `.claude/settings.json`

## Objective
Cut the Claude Code permission policy in `.claude/settings.json` down to the commands the documented
workflow needs (make-only, selective `git add`, read-only git, GitHub reads, Track reads), deny the
destructive and Python invocations tracked as ODB-GOV-10, and lock the result with a vitest guard so a
later edit cannot silently widen it again.

## Scope / Guardrails
- Scope limited to the permission file, its guard test and its documentation.
- Make-only workflow; branch work in worktree `tmp/gov10`, `TMPDIR=.h2a/tmp`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- `.track/` is read-only for this branch: only Track read commands are granted, never a writer.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `.claude/settings.json`
  - `docs/agent-permissions.md`
  - `tests/tools/agent-settings.test.ts`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `Cargo.lock`
  - `rust-toolchain.toml`
  - `Dockerfile*`
  - `docker-compose*.yml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `tools/check-attribution.sh`
  - `LICENSE`
  - `.track/**`
  - `crates/**`
  - `packages/**`
  - `admission/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - no entry.
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional or forbidden path;
    include reason, impact and rollback.
  - Checked for this branch: `.claude/settings.json` and `docs/` are absent from the
    `forbiddenPathDefaults` of `harness.profile.json`, so ODB-GOV-10 needs no path exception. A write to a
    default-forbidden path would first broaden `Allowed Paths`, which `make scope-check` rejects.
  - Recorded for the record: the dossier named the exception `BR-GOV10-EX1`, but the profile pattern is
    `^BR\d+[a-z]?-EX\d+$`; any future exception on this repo must be written `BR<nn>-EX<n>`.

## Audit of the previous allow list (51 entries)

| Previous entry | Verdict | Reason |
| --- | --- | --- |
| `Bash(make *)` | kept | The single documented entry point: `build`, `test`, `lint`, `check-ts`, `check-no-python`, `vitest`, `scope-check`, `commit`, `push`, lab targets. Kept broad on purpose: the Makefile is the reviewed policy surface (`harness.profile.json` forbids editing it without an exception). |
| `Bash(rtk make *)` | removed | `rtk` is an undocumented wrapper: no file under `rules/`, `docs/`, `AGENTS.md` or `Makefile` mentions it, and `make` is granted directly. |
| `Bash(rtk git add *)` | removed | Same wrapper, and it escaped the `git add` deny patterns below (deny matching is on the literal command string). |
| `Bash(git add *)` | narrowed | Whole-tree staging: `.`, `-A`, `-u`, `--all` and glob spellings all matched, so the guards were spelling games. Replaced by path-scoped entries (`git add docs/*`, `git add tests/*`, one per top-level path an agent may stage, plus the exact top-level files) and one exact entry per file the policy itself lives in. |
| `Bash(git status*)`, `Bash(git diff*)`, `Bash(git show*)`, `Bash(git log*)`, `Bash(git rev-parse*)`, `Bash(git ls-files*)`, `Bash(git branch --show-current)` | kept | Read-only inspection, needed by the branch/scope discipline; `--show-current` stays exact. |
| `Agent` | kept | `harness/review` requires at least two independent peer reviewers as subagents. A subagent inherits this same allow/deny policy, so it grants no authority the parent lacks. |
| `Agent(*)` | removed | Same grant as bare `Agent`, second spelling; no repo agent definitions justify a type glob. |
| 21 × `mcp__playwright__browser_*` | removed | The only references left in the tree are a `.playwright-mcp/` ignore line, an entry in `tools/no-python.ts` and an archived `docs/superpowers/plans/` plan; no rule, Makefile target, test or current workflow step needs the browser. `browser_click`, `browser_type`, `browser_fill_form`, `browser_file_upload`, `browser_evaluate` and `browser_handle_dialog` drive state outside `make`, which the make-only rule forbids. |
| `TaskCreate` `TaskUpdate` `TaskList` `TaskGet` `TaskOutput` `TaskStop`, `WebFetch`, `WebSearch`, `Monitor`, `ToolSearch`, `Skill`, `AskUserQuestion`, `ScheduleWakeup`, `EnterPlanMode`, `ExitPlanMode`, `ListMcpResourcesTool`, `ReadMcpResourceTool` | kept | Harness working set (todos, research, skill loading, owner gates, plan mode, background monitoring). None of them grants a shell, a file write or a git write. |

Added: GitHub read commands (`gh pr view|list|diff|checks`, `gh run view|list`, `gh issue view|list`,
`gh repo view`), Track read commands (`report`, `snapshot`, `query`, `item show`, `item ls`,
`decision ls`, `journal status`, `audit`, `validate`, `events-contains`, `workspace-id`) and
`git remote -v`. Bare `gh api` is deliberately not granted: it can POST, PUT and DELETE.

## Deny list (21 entries)

| Deny entry | Reason |
| --- | --- |
| `Bash(git push --force*)`, `Bash(git push -f*)` | Force-push rewrites shared history; the branch lifecycle forbids it. |
| `Bash(git reset --hard*)` | Discards uncommitted work and re-points the branch without a reviewed revert. |
| `Bash(git clean*)` | Deletes untracked files, including a `BRANCH.md` not yet committed. |
| `Bash(git add .)`, `Bash(git add -A*)`, `Bash(git add --all*)`, `Bash(git add -u*)` | Whole-tree staging bypasses selective staging (`rules/MASTER.md`). |
| `Bash(git add *..*)` | A scoped `git add docs/*` prefix would otherwise accept `git add docs/../.track/…`. |
| `Bash(git commit --no-verify*)`, `Bash(git commit -n*)` | The `commit-msg` attribution hook is the enforced no-attribution gate. |
| `Bash(git *--output*)` | `git diff`, `git log` and `git show` accept `--output=<file>`, a write dressed as a read. |
| `Bash(rm -rf /*)` | Irreversible root-level deletion. |
| `Bash(docker system prune*)` | Destroys the pinned toolchain image and every lab volume on the host. |
| `Bash(gh repo delete*)`, `Bash(gh repo archive*)` | Repository-level GitHub destruction; owner-only, never an agent action. |
| `Bash(kubectl *)` | See `docs/agent-permissions.md`: Claude Code deny patterns have no "except" operator, so "non-lab context only" is not expressible. All direct `kubectl` is denied; lab access stays on the `make` targets and kubeconfigs that pin the `k3d-sentbase-*` context. |
| `Read(./.env*)`, `Read(**/.env*)` | Secret files stay unreadable to the agent. |
| `Bash(python*)`, `Bash(pip*)` | Zero Python (`rules/MASTER.md`); the two patterns also cover `python3` and `pip3`. |

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- 2026-12-09 builder: audit done from `rules/MASTER.md`, `AGENTS.md`, `Makefile`, `docs/security/*` and the
  Track CLI help; no `clarification` needed, the owner GO for ODB-GOV-10 covers the narrowing.
- 2026-12-09 builder (resume, after the 21:26 run was killed): kept the partial policy, test and doc; fixed
  two inaccuracies found on re-read (the Playwright absent-entry reason overstated "no document references",
  the deny count said 17 for 19 entries), and added the `..` traversal and `git *--output*` guards the
  audit found still open. No new scope.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/gov10` on `chore/agent-least-privilege`; `df -BG /` shows 56 GB available.
  - [x] Confirm scope boundaries; no exception required (audited against `harness.profile.json`).
- [x] **Lot 1 — Policy rewrite**
  - [x] Audit the 51 previous allow entries against the documented workflow.
  - [x] Narrow the allow list to make-only, path-scoped `git add`, read-only git, GitHub reads and Track reads.
  - [x] Add the 21 deny entries: the 16 named by ODB-GOV-10, the pre-existing `--all` guard, `-u`, `..`
    traversal, `commit -n` and `git *--output*` (a read command told to write).
- [x] **Lot 2 — Guard test**
  - [x] `tests/tools/agent-settings.test.ts`: every deny entry present, no allow entry matching a forbidden
    pattern, every `git add` allow entry names a path, no duplicate entries.
- [x] **Lot 3 — Documentation**
  - [x] `docs/agent-permissions.md`: the allow model, the kept broad entries, the deny table, and the
    residual limits of prefix matching.
- [x] **Lot 4 — Final validation**
  - [x] `make lint` (fmt-check + clippy, clean), `make check-ts` (5 tsc projects, exit 0),
    `make check-no-python` ("No Python files found").
  - [x] `make vitest MAXWORKERS=2`: 78 files / 1376 tests passed. The first attempt died with 66
    `Worker exited unexpectedly` fork errors while the host ran at load ~27 and only 12 of 78 files had
    started; the immediate rerun was clean and ran `tests/tools/agent-settings.test.ts` with its 7 tests
    passing. Environment flake, not a test failure.
  - [x] `make scope-check`: OK, 4 paths (`main...HEAD` plus staged, unstaged and untracked).
  - [x] Atomic commits via `make commit`; nothing pushed.
  - [ ] Owner review; `BRANCH.md` removed in the last commit before merge.
