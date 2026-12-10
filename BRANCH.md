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
| `Bash(git add *)` | narrowed | Whole-tree staging: `.`, `-A`, `-u`, `--all` and glob spellings all matched, so the guards were spelling games. Replaced by one exact entry per top-level file an agent may stage. Review round 1 dropped the directory globs (`git add docs/*` and the like): `*` also matches the arguments that follow, so those entries also approved `git add docs/x.md -A`, `git add docs/x.md .track/…` and `git add docs/x.md -f .env`. Staging under a directory now prompts. |
| `Bash(git status*)`, `Bash(git diff*)`, `Bash(git show*)`, `Bash(git log*)`, `Bash(git rev-parse*)`, `Bash(git ls-files*)`, `Bash(git branch --show-current)` | kept | Read-only inspection, needed by the branch/scope discipline; `--show-current` stays exact. |
| `Agent` | kept | `harness/review` requires at least two independent peer reviewers as subagents. A subagent inherits this same allow/deny policy, so it grants no authority the parent lacks. |
| `Agent(*)` | removed | Same grant as bare `Agent`, second spelling; no repo agent definitions justify a type glob. |
| 21 × `mcp__playwright__browser_*` | removed | The only references left in the tree are a `.playwright-mcp/` ignore line, an entry in `tools/no-python.ts` and an archived `docs/superpowers/plans/` plan; no rule, Makefile target, test or current workflow step needs the browser. `browser_click`, `browser_type`, `browser_fill_form`, `browser_file_upload`, `browser_evaluate` and `browser_handle_dialog` drive state outside `make`, which the make-only rule forbids. |
| `TaskCreate` `TaskUpdate` `TaskList` `TaskGet` `TaskOutput` `TaskStop`, `WebFetch`, `WebSearch`, `ToolSearch`, `Skill`, `AskUserQuestion`, `ScheduleWakeup`, `EnterPlanMode`, `ExitPlanMode`, `ListMcpResourcesTool`, `ReadMcpResourceTool` | kept | Harness working set (todos, research, skill loading, owner gates, plan mode). None of them grants a shell, a file write or a git write. |
| `Monitor` | removed | Review round 1: the bare tool approves any Monitor call, and Monitor starts a background shell command whose argument no `Bash(...)` deny pattern matches, which routed around `Bash(python*)` and `Bash(kubectl *)` and contradicted the "no shell" claim of this table. No documented flow here needs it; a Monitor call now prompts. |

Added: GitHub read commands (`gh pr view|list|diff|checks`, `gh run view|list`, `gh issue view|list`,
`gh repo view`), Track read commands (`report`, `snapshot`, `query`, `item show`, `item ls`,
`decision ls`, `journal status`, `audit`, `validate`, `events-contains`, `workspace-id`) and
`git remote -v`. Bare `gh api` is deliberately not granted: it can POST, PUT and DELETE.

## Deny list (53 entries)

| Deny entry | Reason |
| --- | --- |
| `Bash(git push --force*)`, `Bash(git push -f*)`, `Bash(git push *--force*)`, `Bash(git push *-f)`, `Bash(git push *-f *)`, `Bash(git push *+*)` | Force-push rewrites shared history; the branch lifecycle forbids it. A flag or a `+ref` refspec can sit anywhere in the argument list, so each position carries its own spelling (review round 1). |
| `Bash(git -c*)` | `git -c core.hooksPath=/dev/null commit` neutralises the hook the `commit -n` deny protects (review round 1). |
| `Bash(git reset --hard*)`, `Bash(git reset --keep*)`, `Bash(git reset --merge*)`, `Bash(git checkout -- .)` | Discards uncommitted work and re-points the branch without a reviewed revert; `--keep`, `--merge` and `git checkout -- .` were the remaining working-tree modes (review round 1). |
| `Bash(git clean -f*)`, `Bash(git clean *-f*)` | Deletes untracked files, including a `BRANCH.md` not yet committed. Narrowed from `Bash(git clean*)` in review round 1 so a dry run (`git clean -n`) prompts instead of being refused. |
| `Bash(git add .)`, `Bash(git add -A*)`, `Bash(git add --all*)`, `Bash(git add -u*)` | Whole-tree staging bypasses selective staging (`rules/MASTER.md`). |
| `Bash(git add *..*)` | A path prefix would otherwise accept `git add docs/../.track/…`. |
| `Bash(git commit --no-verify*)`, `Bash(git commit -n*)` | The `commit-msg` attribution hook is the enforced no-attribution gate. |
| `Bash(git *--output*)` | `git diff`, `git log` and `git show` accept `--output=<file>`, a write dressed as a read. |
| `Bash(git show *:*.env*)`, `Read(./.env*)`, `Read(**/.env*)`, `Read(**/*.env)` | Secret files stay unreadable to the agent: the dotfile spelling, a committed `prod.env` (which `.gitignore` does not cover) and the object spelling (review round 1). |
| `Bash(make -f*)`, `Bash(make *-f *)`, `Bash(make --file*)`, `Bash(make *--file*)` | Review round 1: `make -f` runs a recipe from any makefile, spending the authority `Bash(make *)` delegates on a file no review saw. |
| `Bash(make -C*)`, `Bash(make *-C *)`, `Bash(make --directory*)`, `Bash(make *--directory*)` | Same, through the working directory; the repository Makefile only runs from the worktree root. |
| `Bash(make *--eval*)` | `--eval` injects a rule as text on the command line. |
| `Bash(rm -rf /)`, `Bash(rm -rf --no-preserve-root*)`, `Bash(rm -rf /etc*)`, `Bash(rm -rf /usr*)`, `Bash(rm -rf /bin*)`, `Bash(rm -rf /sbin*)`, `Bash(rm -rf /lib*)`, `Bash(rm -rf /boot*)`, `Bash(rm -rf /var*)`, `Bash(rm -rf /root*)`, `Bash(rm -rf /dev*)`, `Bash(rm -rf /proc*)`, `Bash(rm -rf /sys*)` | Irreversible deletion of the root or a system tree. Narrowed from `Bash(rm -rf /*)` in review round 1: `/tmp` and the workspace roots are absent, so `rm -rf /tmp/build-out` prompts rather than being refused. |
| `Bash(docker system prune*)` | Destroys the pinned toolchain image and every lab volume on the host. |
| `Bash(gh repo delete*)`, `Bash(gh repo archive*)` | Repository-level GitHub destruction; owner-only, never an agent action. |
| `Bash(kubectl *)` | See `docs/agent-permissions.md`: Claude Code deny patterns have no "except" operator, so "non-lab context only" is not expressible. All direct `kubectl` is denied; lab access stays on the `make` targets and kubeconfigs that pin the `k3d-sentbase-*` context. |
| `Bash(python*)`, `Bash(pip*)` | Zero Python (`rules/MASTER.md`); the two patterns also cover `python3` and `pip3`. |

## Review round 1 (Muse)

Verdict CHANGES, no P0. Every P1 and P2 of `.h2a/REVIEW-muse.md` is answered; P2-6 was a verification pass
with no edit needed.

- [x] **P1-1 — whole-tree and forbidden staging.** Dropped every `Bash(git add <dir>/*)` entry
  (`admission`, `crates`, `deploy`, `docs`, `packages`, `plan`, `rules`, `spec`, `tests`, `tools`) and kept
  only exact single-file entries, which cannot swallow later arguments; staging under a directory now
  prompts, and `make scope-check` stays the backstop. The guard test refuses any wildcard, option,
  absolute, traversal or secret path, and any path in `harness.profile.json` `forbiddenPathDefaults`
  (`git add Makefile`, `git add .github/workflows/ci.yml`).
- [x] **P1-2 — arbitrary makefile execution.** Denied `Bash(make -f*)`, `Bash(make *-f *)`,
  `Bash(make --file*)`, `Bash(make *--file*)`, `Bash(make -C*)`, `Bash(make *-C *)`,
  `Bash(make --directory*)`, `Bash(make *--directory*)`, `Bash(make *--eval*)`. Nine entries, all guarded.
- [x] **P1-3 — Monitor.** Removed the bare `Monitor` grant; no rule, Makefile target or doc here needs it, so
  a Monitor call prompts. Recorded in the allow table and in `docs/agent-permissions.md`.
- [x] **P1-4 — guard test widening.** The suite now holds an explicit `ALLOW_SHAPES` allowlist (make, one
  exact staging path, read-only git subcommands, the exact branch and remote inspections, gh read
  subcommands, Track read commands, and the named bare tools); an entry matching no shape fails.
  `BROADER_ENTRIES` carries the four requested negative fixtures (`Bash(git *)`, `Bash(gh *)`,
  `Bash(make -f*)`, `Bash(git add .github/workflows/*)`) plus 30 more. A glob replay of Claude matching
  replaces the string test: `MUST_DENY` probes must all be denied, a probed command reached by an allow
  entry must also be denied, and `MUST_PROMPT` must match no deny entry. Mutation-checked by hand: adding
  `Bash(git *)`, `Bash(gh *)`, `Bash(make -f*)`, `Bash(git add .github/workflows/*)` or `Monitor`, deleting
  `Bash(git add --all*)`, or restoring `Bash(git clean*)` each made the suite fail.
- [x] **P2-1 — deny spellings.** Added force-push in any position (`*--force*`, `*-f`, `*-f *`), `+ref`
  refspecs (`git push *+*`), `git -c*`, `git reset --keep*`, `git reset --merge*` and
  `git checkout -- .`; the docs present them as spelling guards, not a semantic block.
- [x] **P2-2 — unguarded deny entries.** `GUARDED_DENY` is the union of the ODB-GOV-10 group, the spelling
  group, the make-flag group and the root-tree group, and the test fails in both directions: a deny entry
  missing from the file and a deny entry missing from the guard.
- [x] **P2-3 — overbroad denies.** `Bash(git clean*)` narrowed to `Bash(git clean -f*)`,
  `Bash(git clean *-f*)`; `Bash(rm -rf /*)` narrowed to `/`, `--no-preserve-root` and thirteen system
  trees. `git clean -n`, `git clean --dry-run`, `rm -rf /tmp/build-out` and
  `rm -rf .h2a/tmp/verify-track` are asserted to stay out of the deny list.
- [x] **P2-4 — trailing-star prefixes.** Every `<subcommand>*` entry is now an exact `<subcommand>` entry
  and/or a `<subcommand> *` entry (`git status`, `git diff`, `git log`, `git ls-files`, `git show`,
  `git rev-parse`, the gh reads and the Track reads). Verified that the Track reads really are reads: run
  against a copy of `.track` through `--track-dir`, `report`, `snapshot`, `query`, `audit`, `validate`,
  `workspace-id`, `item ls`, `decision ls` and `journal status` all exit 0 and leave `events.jsonl`
  byte-identical (same checksum before and after).
- [x] **P2-5 — secret reads.** Added `Read(**/*.env)` and `Bash(git show *:*.env*)`; the docs drop the claim
  that the patterns cover every `*.env*` path and record the unverified absolute-path matching of
  `Read(...)`.
- [x] **P2-6 — removals.** No action: the review confirmed `rtk`, `Agent(*)` and Playwright have no in-repo
  reference.

Final shape: 76 allow entries, 53 deny entries, 12 guard tests.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- 2026-12-09 builder: audit done from `rules/MASTER.md`, `AGENTS.md`, `Makefile`, `docs/security/*` and the
  Track CLI help; no `clarification` needed, the owner GO for ODB-GOV-10 covers the narrowing.
- 2026-12-09 builder (resume, after the 21:26 run was killed): kept the partial policy, test and doc; fixed
  two inaccuracies found on re-read (the Playwright absent-entry reason overstated "no document references",
  the deny count said 17 for 19 entries), and added the `..` traversal and `git *--output*` guards the
  audit found still open. No new scope.
- 2026-12-09 builder (review round 1): treated the Muse CHANGES verdict as the conductor's list, fixed the
  four P1 and the five P2 that needed an edit, and re-ran the gates. No scope change, no new path.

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
- [x] **Lot 5 — Review round 1 (Muse)**
  - [x] Answer P1-1 to P1-4 and P2-1 to P2-5 (see the section above); P2-6 needed no edit.
  - [x] `df -BG /` before the tests: 53 GB available (49 GB after the suite).
  - [x] `make lint` (fmt-check + clippy, exit 0), `make check-ts` (5 tsc projects, exit 0),
    `make check-no-python` ("No Python files found").
  - [x] `make vitest MAXWORKERS=2`: 78 files / 1381 tests passed. One intervening run failed
    `tests/parity/sql-smoke.test.ts` (`timed out waiting for health endpoint: connect ECONNREFUSED
    127.0.0.1:44499`); the same file, on the same code, then passed in isolation in 91 s and failed again in
    11 s (`timed out waiting for pgwire data`) with the host at load 23–31. The suite starts the Rust node
    binary and polls a 10 s readiness window, so this worktree is load-sensitive on that file; the runs
    before and after it are green. Environment flake, unrelated to the permission change; CI stays the
    authority for that suite.
  - [x] `make scope-check`: OK, 4 paths (`main...HEAD` plus staged, unstaged and untracked).
  - [ ] Owner review; `BRANCH.md` removed in the last commit before merge.
