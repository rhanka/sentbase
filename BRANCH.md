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
| `Bash(make *)` | superseded | Round 1 kept the single documented entry point (`build`, `test`, `lint`, `check-ts`, `check-no-python`, `vitest`, `scope-check`, `commit`, `push`). Review round 2 showed one `*` also matched every goal, every option (`-f`, `-C`, `-E`, `--makefile`, `-i`, `-k`) and every makefile, so it is replaced by 12 exact target entries plus `Bash(make commit MSG=*)` and `Bash(make vitest MAXWORKERS=*)`; review round 3 removed those last two, so 12 exact entries remain. |
| `Bash(rtk make *)` | removed | `rtk` is an undocumented wrapper: no file under `rules/`, `docs/`, `AGENTS.md` or `Makefile` mentions it, and `make` is granted directly. |
| `Bash(rtk git add *)` | removed | Same wrapper, and it escaped the `git add` deny patterns below (deny matching is on the literal command string). |
| `Bash(git add *)` | narrowed | Whole-tree staging: `.`, `-A`, `-u`, `--all` and glob spellings all matched, so the guards were spelling games. Replaced by one exact entry per top-level file an agent may stage. Review round 1 dropped the directory globs (`git add docs/*` and the like): `*` also matches the arguments that follow, so those entries also approved `git add docs/x.md -A`, `git add docs/x.md .track/…` and `git add docs/x.md -f .env`. Staging under a directory now prompts. Review round 2 added the two files this branch stages (`docs/agent-permissions.md`, `tests/tools/agent-settings.test.ts`), still one exact file per entry. |
| `Bash(git status*)`, `Bash(git diff*)`, `Bash(git show*)`, `Bash(git log*)`, `Bash(git rev-parse*)`, `Bash(git ls-files*)`, `Bash(git branch --show-current)` | narrowed | Read-only inspection, needed by the branch/scope discipline; `--show-current` stays exact. Review round 2 dropped the bare duplicate of every `<subcommand> *` entry: a trailing `*` with a space before it also matches the bare command, so `Bash(git log *)` already runs `git log`. Review round 3 replaced all six `*` forms with ten exact commands that cannot render a commit: `git show HEAD` prints a patch and `git log -1p` prints one through a combined short flag. |
| `Agent` | kept | `harness/review` requires at least two independent peer reviewers as subagents. A subagent inherits this same allow/deny policy, so it grants no authority the parent lacks. |
| `Agent(*)` | removed | Same grant as bare `Agent`, second spelling; no repo agent definitions justify a type glob. |
| 21 × `mcp__playwright__browser_*` | removed | The only references left in the tree are a `.playwright-mcp/` ignore line, an entry in `tools/no-python.ts` and an archived `docs/superpowers/plans/` plan; no rule, Makefile target, test or current workflow step needs the browser. `browser_click`, `browser_type`, `browser_fill_form`, `browser_file_upload`, `browser_evaluate` and `browser_handle_dialog` drive state outside `make`, which the make-only rule forbids. |
| `TaskCreate` `TaskUpdate` `TaskList` `TaskGet` `TaskOutput` `TaskStop`, `WebFetch`, `WebSearch`, `ToolSearch`, `Skill`, `AskUserQuestion`, `ScheduleWakeup`, `EnterPlanMode`, `ExitPlanMode`, `ListMcpResourcesTool`, `ReadMcpResourceTool` | kept | Harness working set (todos, research, skill loading, owner gates, plan mode). None of them grants a shell, a file write or a git write. |
| `Monitor` | removed | Review round 1: the bare tool approves any Monitor call, and Monitor starts a background shell command whose argument no `Bash(...)` deny pattern matches, which routed around `Bash(python*)` and `Bash(kubectl *)` and contradicted the "no shell" claim of this table. No documented flow here needs it; a Monitor call now prompts. |

Added: GitHub read commands (`gh pr view|list|diff|checks`, `gh run view|list`, `gh issue view|list`,
`gh repo view`), Track read commands (`report`, `snapshot`, `query`, `item show`, `item ls`,
`decision ls`, `journal status`, `audit`, `validate`, `events-contains`, `workspace-id`) and
`git remote -v`. Bare `gh api` is deliberately not granted: it can POST, PUT and DELETE.

## Deny list (63 entries)

| Deny entry | Reason |
| --- | --- |
| `Bash(git push *-f*)`, `Bash(git push *--force*)`, `Bash(git push *+*)` | Force-push rewrites shared history; the branch lifecycle forbids it. Review round 2 collapsed the five position-specific spellings into one `*-f*` entry, which also catches a combined short flag (`git push origin -fu`), and kept the long form for the reader: `--force` already contains `-f`. `git push` has no allow entry at all. |
| `Bash(git -c*)` | `git -c core.hooksPath=/dev/null commit` neutralises the hook the `commit -n` deny protects (review round 1). |
| `Bash(git reset --hard*)`, `Bash(git reset --keep*)`, `Bash(git reset --merge*)`, `Bash(git checkout -- .)` | Discards uncommitted work and re-points the branch without a reviewed revert; `--keep`, `--merge` and `git checkout -- .` were the remaining working-tree modes (review round 1). |
| `Bash(git clean -*f*)`, `Bash(git clean *-f*)` | Deletes untracked files, including a `BRANCH.md` not yet committed. Widened in review round 2 from `-f*` to `-*f*` so a combined flag (`git clean -df`) is refused; a dry run (`git clean -n`, `git clean --dry-run`) still prompts instead of being refused. |
| `Bash(git add .)`, `Bash(git add -*)`, `Bash(git add *..*)` | Whole-tree staging bypasses selective staging (`rules/MASTER.md`). Review round 2 folded the four option entries into `Bash(git add -*)`, so `-A`, `-u`, `--all`, `-f` and `git add -- .` are one class, and kept `*..*` for a traversal prefix. |
| `Bash(git commit *--no-verify*)`, `Bash(git commit -n*)`, `Bash(git commit *-n)` | The `commit-msg` attribution hook is the enforced no-attribution gate. Review round 2 widened `--no-verify*` to any position (`git commit -m x --no-verify`) and added the trailing `-n` spelling. |
| `Bash(git *--output*)` | `git diff`, `git log` and `git show` accept `--output=<file>`, a write dressed as a read. |
| `Bash(git show *.env*)`, `Bash(git log -p*)`, `Bash(git log *-p)`, `Bash(git log *-p *)`, `Bash(git log *--patch*)`, `Bash(git log -u*)`, `Bash(git log *-u)`, `Bash(git log *-u *)`, `Bash(git log *--unified*)` | A committed `.env` is printed by a patch or by an object spelling. Review round 2 widened `git show *:*.env*` to any object with an env path, and added the eight `git log` patch spellings: `-p`, `--patch`, `-u` and `--unified`, each in four positions. `Bash(git log *-p*)` is deliberately not used, because it also matches `--pretty` and `--no-patch`. Review round 3 removed every grant that renders a commit, so these entries now only cover the case where the owner approves a prompt, and they are not a block: `git log -1p` prints a patch and no entry here matches it. |
| `Read(./.env*)`, `Read(**/.env*)`, `Read(**/*.env)` | Secret files stay unreadable inside the checkout: the dotfile spellings, and a committed `prod.env` (which `.gitignore` does not cover). |
| `Read(//**/.env*)`, `Read(//**/*.env)`, `Read(~/**/.env*)`, `Read(~/**/*.env)` | Review round 2: a relative `Read` rule only covers this checkout, so a `.env` under `/srv` or `/etc` stayed readable. `//` anchors at the filesystem root and `~/` at the home directory; both spellings are kept although `//` already spans home. |
| `Bash(make -f*)`, `Bash(make --file*)`, `Bash(make --makefile*)`, `Bash(make -C*)`, `Bash(make --directory*)` | `make -f` runs a recipe from any makefile and `make -C` from any directory, spending the authority of a make grant on a file no review saw; the repository Makefile only runs from the worktree root. Review round 2 re-anchored every pattern at the first argument, after `Bash(make *-f *)` refused a commit message containing ` -f `. |
| `Bash(make -E*)`, `Bash(make --eval*)` | `--eval` injects a rule as text on the command line, and `-E` is its short form (review round 2). |
| `Bash(make -i*)`, `Bash(make --ignore-errors*)`, `Bash(make -k*)`, `Bash(make --keep-going*)` | Review round 2: these relax a failing prerequisite or recipe, which would let `make push` ignore a failed `check-push-attribution`. |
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

## Review round 2 (ChatGPT)

Verdict CHANGES in `.h2a/REVIEW-gov10-chatgpt.md`: four P1 and three P2. The review judged the policy
against the permission reference, which this worktree had only reproduced from memory; the four matching
rules it turns on were read from `code.claude.com/docs/en/permissions` on 2026-12-11 and are now written
into `docs/agent-permissions.md` and replayed by the guard test.

- [x] **P1-1 — the `Bash(make *)` wildcard.** Replaced by 14 entries: one exact text per granted target
  (`help`, `lint`, `fmt-check`, `clippy`, `build`, `test`, `check-ts`, `check-no-python`, `vitest`, `check`,
  `scope-check`, `push`) plus `Bash(make commit MSG=*)` and `Bash(make vitest MAXWORKERS=*)`. One `*` stood
  for any text, so the wildcard also matched every undocumented goal, every option and every makefile. The
  guard asserts that no allow entry reaches a make option (`make -f`, `--file`, `--makefile`, `-C`,
  `--directory`, `-E`, `--eval`, `-i`, `-k`, `--ignore-errors`, `--keep-going`, before or after the goal).
- [x] **P1-2 — `make push -i`.** `make push` is now an exact entry, so an appended option prompts, and the
  first-position spellings of `-i`, `-k`, `--ignore-errors` and `--keep-going` are denied: each one relaxes a
  failing prerequisite, which would let a push skip `check-push-attribution`.
- [x] **P1-3 — the staging guard.** `stagingViolations` canonicalises the target with `posix.normalize`
  before any exclusion check, refuses a target whose canonical form differs from its spelling, and refuses
  anything that is not one regular file in the worktree. `git add docs`, `git add .github`,
  `git add ./Makefile`, `git add rules/../Makefile` and `git add -- .` are refused, and all five are fixtures
  of `BROADER_ENTRIES`; the deny list gained `Bash(git add -*)` for the option class.
- [x] **P1-4 — secrets.** `Bash(git log)` patch spellings are denied in four positions each for `-p`,
  `--patch`, `-u` and `--unified`; `Bash(git show *:*.env*)` widened to `Bash(git show *.env*)`; and the
  `Read` deny list gained `Read(//**/.env*)`, `Read(//**/*.env)`, `Read(~/**/.env*)` and `Read(~/**/*.env)`.
  A matcher test shows a relative rule cannot see `/srv/app/.env` while the absolute one does.
- [x] **P2-1 — deny spellings.** `Bash(git push *-f*)` covers the combined `-fu` flag, `Bash(git add -*)`
  covers `git add -- .`, `Bash(git clean -*f*)` covers `git clean -df`, and
  `Bash(git commit *--no-verify*)` covers the flag after the message. Every one carries a probe.
- [x] **P2-2 — the commit message false positive.** `Bash(make *-f *)`, `Bash(make *-C *)`,
  `Bash(make *--file*)`, `Bash(make *--directory*)` and `Bash(make *--eval*)` are gone: they matched the text
  of `make commit MSG="… -f …"`, the documented way to pass a message. Every make option pattern is anchored
  at the first argument position, and two probes assert that a message containing ` -f `, `-C` and `-u -p`
  runs. An option appended after a variable value still ran, which this bullet stated wrongly: a `*` matches
  spaces, so `make commit MSG="x" -f /tmp/evil.mk` matched `Bash(make commit MSG=*)` and never reached the
  prompt. Review round 3 removed both variable entries instead of extending the deny list (see below).
- [x] **P2-3 — the matcher replay.** The guard test now replays the documented rules: a trailing `*` with a
  space before it also matches the bare command (so the 15 bare duplicates of `<subcommand> *` are dropped),
  the space is part of the rule, every subcommand of a compound command must pass, and `Read` is a gitignore
  path pattern anchored by `//`, `~/`, `/` or `./` with a bare name matching at any depth. Six independent
  tests fix that replay against the reference examples before the policy is judged with it.

Final shape: 71 allow entries, 63 deny entries, 22 tests (6 matcher, 16 policy).

## Review round 3 (ChatGPT)

Verdict CHANGES in `.h2a/REVIEW-gov10-chatgpt-r3.md`: four P1 and two P2. The conductor's convergence
decision governs this round: when a grant cannot be made safe with pattern matching, remove it and let the
action prompt, instead of writing another deny spelling.

- [x] **P1-1 — the variable-value wildcards.** `Bash(make commit MSG=*)` and `Bash(make vitest MAXWORKERS=*)`
  are gone. A `*` matches spaces, so both also approved an option appended after the value
  (`make commit MSG="x" -f /tmp/evil.mk`, `make vitest MAXWORKERS=2 -k`), and no deny spelling separates
  those from a legitimate message that contains ` -f `. All 66 allow entries are now exact command text, so a
  variable prompts; `make vitest` without a worker cap still runs.
- [x] **P1-2 — the missing regression coverage.** The appended-option test now runs over the whole allow
  list: eleven widening suffixes (an option, a revision, an output file, a second path) are appended to every
  Bash entry and none may be reachable. Two further tests assert that no make entry carries a variable and
  that seven variable-bearing make invocations are neither allowed nor denied, i.e. they prompt.
- [x] **P1-3 — commit content.** `Bash(git show *)`, `Bash(git log *)` and `Bash(git diff *)` are replaced by
  ten exact reads that cannot render a commit: `git status` (no option), `git status --short`,
  `git status --porcelain`, `git diff` (no revision), `git diff --stat`, `git diff --cached`, `git ls-files`,
  `git rev-parse --show-toplevel`, `git branch --show-current`, `git remote -v`. `git show`, `git log`,
  `git diff <rev>` and `git status -v` prompt. The nine content spellings already in the deny list stay as a
  second line for the approved-prompt case, and the docs state plainly that they are not a block. The
  argument-bearing GitHub and Track grants went the same way: `gh pr diff`, `gh run view`, `gh issue view`,
  `gh pr view <n>`, `track item show` and `track events-contains` are not granted.
- [x] **P1-4 — the quoted-message split.** `splitCommands` walks the command character by character and
  splits only on `;`, `|`, `&` and newlines outside single or double quotes, honouring a backslash. A message
  containing `;`, `|` or `-f` stays one command. Five matcher tests fix the behaviour against the reference,
  one asserts that a patch flag quoted inside a message is not read as a denial, and the replay now strips
  the documented wrappers (`nice -n 19 make lint`) and reads one level of `$(...)`.
- [x] **P2-1 — redirection and shell-file semantics.** `docs/agent-permissions.md` claimed redirection "stays
  outside the pattern language" and that `cat .env` is uncovered. The reference (read again on 2026-12-11)
  documents the opposite in the cases that matter here: an output redirect adds a check on the target against
  the `Edit` rules, the protected paths and the working directories; an input redirect is checked against the
  `Read` rules; `tee` targets are checked; and `Read`/`Edit` denies apply to file commands the analysis
  recognises, `cat`, `head`, `tail`, `sed` and `tee` included. The section now states those semantics with
  their limits (unparsable command, `grep -r` from the directory, a subprocess, `2>&1`, here-documents).
- [x] **P2-2 — BRANCH.md:172.** The round-two bullet claimed an appended make option prompts; it did not,
  because the variable entries approved it. Corrected in place, and the removal is recorded here.
- [x] Guard: `make vitest` runs 30 tests (9 matcher, 21 policy) against 66 allow entries and 63 deny
  entries, and one of them asserts that the counts stated in `docs/agent-permissions.md` are the counts in
  the file. Mutation-checked by hand: re-adding `Bash(make commit MSG=*)`, `Bash(make vitest MAXWORKERS=*)`,
  `Bash(git show *)`, `Bash(git status *)` or `Monitor`, and deleting `Bash(git log -p*)`, each fails the
  suite.

Final shape: 66 allow entries, 63 deny entries, 30 tests (9 matcher, 21 policy).

## Review round 4 (ChatGPT)

Verdict CHANGES in `.h2a/REVIEW-gov10-chatgpt-r4.md`: no P0, three P1 and one P2. The round turns on
one engine fact the earlier rounds had only half-modelled: Claude Code runs read-only forms of git
without a prompt in every mode, so "no grant" never prompted for them.

- [x] **P1-1 — secret exposure through the exact diff grants.** `Bash(git diff)` and
  `Bash(git diff --cached)` are removed: both print the patch of a modified or deleted tracked `.env`.
  `Bash(git diff --stat)` is removed with them, because the pattern language has no "except" operator:
  an ask rule for content-bearing diffs (`Bash(git diff *)`) also matches `--stat`, and ask beats allow,
  so keeping the grant would leave a dead entry. The silent metadata reads that remain are
  `git status` / `--short` / `--porcelain` and `git ls-files`; every diff form prompts.
- [x] **P1-2 — missing approval is not prompting.** The policy gains an explicit `ask` list (10 entries:
  `git diff *`, `git diff-*`, `git show *`, `git log *`, `git blame *`, `git grep *`, `git cat-file *`,
  `git stash *`, `git status -*v*`, `gh pr diff *`), guarded in both directions like the deny list. The
  guard replay now models the documented outcome order deny, then ask, then allow, then the built-in
  read-only set (`isBuiltinReadOnly`, `runsWithoutPrompt`), so the must-not-run probes are judged by
  whether they could run silently in the real engine, not by the allow list alone. The built-in git
  subcommand list is pinned from the installed engine binary (2.1.346): its alternation names `blame`,
  `cat-file`, `check-attr`, `check-ignore`, the `diff` family, `grep`, `log`, `ls-files`, `rev-list`,
  `show`, `status` and `rev-parse` — `cat-file -p <rev>:<path>` printing a whole blob was not covered
  by any earlier probe set. A fresh fetch of the reference failed in this environment (DNS), so the
  semantics are quoted from the reference text fetched on 2026-12-11 (`.h2a/tmp/perm.md`) and
  corroborated against the binary; no live `-p` session was run, as an isolated config has no
  credentials and `~/.claude` is out of bounds for this branch.
- [x] **P1-3 — post-merge regression.** `stagingViolations` waives the regular-file requirement for the
  named lifecycle files (`OPTIONAL_LIFECYCLE_FILES = {BRANCH.md}`) only, so the grant survives the
  pre-merge removal of `BRANCH.md` that the last tick below mandates. The existence predicate is a
  parameter, and a regression test replays the merged tree (no file behind the grant) for `BRANCH.md`
  and proves an ordinary file still fails the same check.
- [x] **P2 — quote handling in the substitution scanner.** `nestedCommands` now walks the command with
  the same quote state as `splitCommands`: inside single quotes `$(...)` and backticks are literal, an
  escaped `$` or backtick is literal in any context, double-quoted and unquoted substitutions still
  run, and `$((...))` is arithmetic rather than a command (parentheses are matched by depth, not by a
  flat regex). A matcher test pins all five shapes, including the denied-side integration for a
  single-quoted message holding `$(git clean -fdx)`.
- [x] Guard: `make vitest` runs 35 tests (10 matcher, 25 policy) against 63 allow entries, 10 ask
  entries and 63 deny entries, one of them keeping the three documented counts in sync.

Final shape: 63 allow entries, 10 ask entries, 63 deny entries, 35 tests (10 matcher, 25 policy).

## Review round 5 (ChatGPT)

Verdict CHANGES in `.h2a/REVIEW-gov10-chatgpt-r5.md`: no P0, two P1 and two P2. The conductor's convergence
decision governs this last round: fix what a static settings file can fix, document the rest as residual
limits, and add no new mechanism (no hook, no runtime working-directory check).

- [x] **P1-1 — recursive secret reads.** Seven ask entries now prompt for the tree-walking content
  searches that never name a secret file: `grep -r*`, `grep -R*` and `grep --recursive*` (first
  position), `grep -*r *` and `grep -*R *` (last letter of a combined cluster, `-nr` / `-iR`), `rg *`
  (also the bare command) and `rgrep *`. `grep` is in the built-in read-only set, so absence from the
  allow list never prompted for it; the ask entries win over that set, and a dedicated test probes all
  ten spellings. The Grep tool stays the silent path because it goes through the `Read` deny rules. A
  cluster with the letter in the middle (`-irn`), options after the operands, absolute program paths
  and other tree-walking readers match no entry and are documented as residual limits.
- [x] **P1-2 — make grants and the working directory.** Documented, with the guard half that a static
  test can check: the grants assume the session runs at the repository root, where the reviewed
  Makefile lives, because a text pattern cannot bind the working directory or the selected makefile.
  A new guard test finds exactly one Makefile in the source tree, at the root (`GNUmakefile`,
  `makefile` and `Makefile`, skipping the ignored `tmp/`, `target/`, `node_modules/` and `dist/`
  trees), so no nested source makefile exists for a subdirectory invocation of the same exact
  `make <target>` text to pick up. Binding the directory at runtime would need a hook; none is added.
- [x] **P2-1 — the `BRANCH.md` waiver accepted a directory.** The staging probe now classifies a path
  as file, absent, directory or other, and the lifecycle waiver covers absence only: a directory (or
  any other present non-file) at `BRANCH.md` fails the guard, while absence and a regular file pass.
- [x] **P2-2 — one-level substitution analysis.** Deny and ask detection now expands substitutions
  level by level, so a forbidden command two levels deep (`echo $(echo $(git clean -fdx))`) is found
  and denied instead of hiding behind the outer command. Nesting deeper than one level is rejected as
  runnable text in the replay regardless: `allowed` and `runsWithoutPrompt` return false for it even
  when every inner command is benign, and probes for both shapes sit in `MUST_DENY` / `MUST_NOT_RUN`.
- [x] Guard: `make vitest` runs the guard file at 38 tests (11 matcher, 27 policy) against 63 allow
  entries, 17 ask entries and 63 deny entries, one test keeping the three documented counts in sync.

Final shape: 63 allow entries, 17 ask entries, 63 deny entries, 38 tests (11 matcher, 27 policy).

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
- 2026-12-11 builder (review round 2): took the P1/P2 list as the conductor's instruction and read the
  permission reference the review cites, which is not in the repository; the four matching rules it states
  are now quoted in `docs/agent-permissions.md` with the read date, so the next round can check them. No
  scope change: the same four files, no path exception, no Makefile edit.
- 2026-12-11 builder (review round 3): applied the conductor's convergence decision rather than a fourth
  round of deny spellings. The last two `*` grants and every argument-bearing read are removed, so `make
  commit MSG=…`, `make vitest MAXWORKERS=…`, `git show`, `git log` and the `gh`/`track` forms that take an
  argument prompt; the matcher replay is quote-aware; the redirection and read-only-command section is
  rewritten against the reference read today. Same four files, no path exception.
- 2026-12-11 builder (review round 4): took the three P1 and one P2 as the conductor's list. The exact
  diff grants are removed and an explicit ask list prompts for the content-bearing reads, because the
  engine runs read-only git forms without a prompt and absence from the allow list never prompted for
  them; the guard now models that outcome order and the engine's own git subcommand list (binary
  2.1.346). `BRANCH.md` became a named optional lifecycle file so the merged tree passes the guard, and
  the substitution scanner honours quoting context. Same four files, no path exception.
- 2026-12-12 builder (review round 5): took the two P1 and two P2 as the conductor's list under the
  convergence decision. Recursive `grep`/`rg` searches prompt through seven new ask entries; the make
  grants document the repository-root assumption and the guard asserts exactly one source Makefile at
  the root; the `BRANCH.md` waiver covers absence only; substitution nesting deeper than one level is
  rejected as runnable text while deny and ask detection expands every level. Same four files, no path
  exception, no new mechanism.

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
- [x] **Lot 6 — Review round 2 (ChatGPT)**
  - [x] Answer P1-1 to P1-4 and P2-1 to P2-3 (see the section above); every item needed an edit.
  - [x] Read the permission reference the review cites (`code.claude.com/docs/en/permissions`, absent from the
    repository) and record the four matching rules it turns on in `docs/agent-permissions.md` with the read
    date, so the next round checks them against the same text.
  - [x] `make lint` (fmt-check + clippy, exit 0), `make check-ts` (5 tsc projects, exit 0).
  - [x] `make vitest MAXWORKERS=2`: 78 files / 1391 tests passed, `tests/tools/agent-settings.test.ts` at
    22 tests. Two earlier runs failed on files this branch does not touch, at host load 42–53:
    `tests/cnpg-lab/review.test.ts` timed out twice on a 30 s per-test budget (both green on the next run),
    and `tests/parity/sql-smoke.test.ts` failed twice on the readiness window — round 1 recorded the same
    file with the same signature. Environment flake; CI stays the authority for it.
  - [x] `make check-no-python` ("No Python files found").
  - [x] `make scope-check`: OK, 4 paths (`main...HEAD` plus staged, unstaged and untracked).
- [x] **Lot 7 — Review round 3 (ChatGPT)**
  - [x] Answer P1-1 to P1-4 and P2-1 to P2-2 (see the section above); every item needed an edit.
  - [x] Re-read the permission reference (`code.claude.com/docs/en/permissions`, 2026-12-11) for the
    redirection, read-only-command, wrapper and quoting rules this round turns on.
  - [x] `make lint` (fmt-check + clippy, exit 0), `make check-ts` (5 tsc projects, exit 0),
    `make check-no-python` ("No Python files found").
  - [x] `make vitest MAXWORKERS=2`: 78 files / 1399 tests passed on the first run, with
    `tests/tools/agent-settings.test.ts` at 30 tests. The run on the finished tree failed once on
    `tests/parity/sql-smoke.test.ts` (`timed out waiting for health endpoint: connect ECONNREFUSED
    127.0.0.1:44935`) with the host at load 43–47; rounds 1 and 2 recorded the same file with the same
    readiness-window signature, and this branch changes no Rust, node or harness code. The immediate rerun
    was green: 78 files / 1399 tests, that file at 15 s. Environment flake; CI stays the authority for it.
  - [x] `make scope-check`: OK, 4 paths (`main...HEAD` plus staged, unstaged and untracked).
  - [ ] Owner review; `BRANCH.md` removed in the last commit before merge.
- [x] **Lot 8 — Review round 4 (ChatGPT)**
  - [x] Answer P1-1 to P1-3 and P2 (see the section above); every item needed an edit.
  - [x] `df -BG /` before the gates: 64 GB available.
  - [x] `make lint` (fmt-check + clippy, exit 0; one pre-existing cargo warning for the unused
    `rust_decimal` workspace dependency, in a file this branch may not touch), `make check-ts`
    (5 tsc projects, exit 0), `make check-no-python` ("No Python files found").
  - [x] `make vitest MAXWORKERS=2`: 78 files / 1404 tests passed, with
    `tests/tools/agent-settings.test.ts` at 35 tests. Three earlier runs on the same tree each failed
    only `tests/parity/sql-smoke.test.ts` on its pgwire readiness window at host load 40–48, the file
    rounds 1 to 3 recorded with the same signature; the fourth run was green. Environment flake; CI
    stays the authority for that suite.
  - [x] `make scope-check`: OK, 4 paths (`main...HEAD` plus staged, unstaged and untracked).
  - [x] Mutation-checked: re-adding `Bash(git diff)`, deleting `Bash(git diff *)` from ask, deleting
    `Bash(git log -p*)` from deny, removing the single-quote guard in the substitution scanner, and
    removing the lifecycle exemption each made the guard file fail; the tree was restored byte-identical
    after each (settings compared against a saved copy).
- [x] **Lot 9 — Review round 5 (ChatGPT)**
  - [x] Answer P1-1 and P1-2 and P2-1 and P2-2 (see the section above); every item needed an edit.
  - [x] `make lint` (fmt-check + clippy, exit 0; one pre-existing cargo warning for the unused
    `rust_decimal` workspace dependency, in a file this branch may not touch), `make check-ts`
    (5 tsc projects, exit 0), `make check-no-python` ("No Python files found").
  - [x] `make vitest MAXWORKERS=2`: 78 files / 1407 tests passed, with
    `tests/tools/agent-settings.test.ts` at 38 tests. Four earlier runs on the same tree each failed
    only `tests/parity/sql-smoke.test.ts` on its pgwire readiness window at host load 34–40, the file
    rounds 1 to 4 recorded with the same signature; the fifth run was green. Environment flake; CI
    stays the authority for that suite.
  - [x] `make scope-check`: OK, 4 paths (`main...HEAD` plus staged, unstaged and untracked).
  - [ ] Owner review; `BRANCH.md` removed in the last commit before merge.
