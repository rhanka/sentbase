# Agent permissions in `.claude/settings.json`

`rules/MASTER.md` states the rules an agent follows in this repository. This page records how
`.claude/settings.json` enforces them, and `tests/tools/agent-settings.test.ts` guards both, so a later
edit cannot widen the policy silently.

## What a permission pattern can say

The rules below are the ones the policy leans on, taken from the Claude Code permission reference
(`code.claude.com/docs/en/permissions`, read on 2026-12-11):

- A `Bash` rule matches the whole command text, and a `*` stands for any text **including spaces**. A rule
  with no `*` matches one exact command, so `Bash(make lint)` does not match `make lint -i`.
- A trailing `*` with a space before it also matches the bare command (`Bash(git log *)` matches `git log`),
  but only when that trailing `*` is the rule's only wildcard. The space is part of the rule: `Bash(ls *)`
  does not match `lsof`, while `Bash(ls*)` does.
- Claude Code is aware of shell separators (`&&`, `||`, `;`, `|`, `&`, newlines). Every subcommand of a
  compound command must pass, on the allow side and on the deny side.
- `Read`/`Edit` rules are **path** patterns in gitignore syntax: `//path` anchors at the filesystem root,
  `~/path` at the home directory, `/path` at the settings source (the project root here) and `path` or
  `./path` at the current directory. A pattern with no `/` matches a file name at any depth, so
  `Read(.env)` and `Read(**/.env)` are the same rule. `Grep` and `Glob` are covered through the directory
  their `path` argument resolves to.
- `deny` wins over `allow`, and anything neither allowed nor denied prompts. A deny list is therefore a set
  of spellings, never a semantic block.

## Enforcement layers

1. `.claude/settings.json`: Claude Code refuses a matching `deny` entry, prompts on anything neither
   allowed nor denied, and runs an allowed command without asking.
2. `tests/tools/agent-settings.test.ts` (`make vitest`) replays the matcher documented above and checks four
   properties. Every deny entry is listed in the test, in both directions, so deleting one fails and adding
   an unguarded one fails. Every allow entry must match one of the documented shapes below, and the
   hypothetical broader entries (`Bash(git *)`, `Bash(make *)`, `Bash(git add docs)`, …) must be refused. A
   set of probes then asserts that every destructive spelling is denied, that no allow entry reaches a goal,
   option or pathspec the policy never grants, and that the documented workflow runs without a prompt.
3. `make scope-check`: keeps an edit of `.claude/settings.json` inside the branch `BRANCH.md`, and
   `harness.profile.json` keeps the policy surface the allow list leans on (`Makefile`, workflows, hooks,
   `tools/check-attribution.sh`) behind an exception. The guard test reads its `forbiddenPathDefaults` and
   refuses a `git add` entry that names one of those paths.

## The allow model (71 entries)

| Workflow step | Allow entry | Note |
| --- | --- | --- |
| Gate, commit, push | `Bash(make help)`, `Bash(make lint)`, `Bash(make fmt-check)`, `Bash(make clippy)`, `Bash(make build)`, `Bash(make test)`, `Bash(make check-ts)`, `Bash(make check-no-python)`, `Bash(make vitest)`, `Bash(make check)`, `Bash(make scope-check)`, `Bash(make push)`, `Bash(make commit MSG=*)`, `Bash(make vitest MAXWORKERS=*)` | One entry per target the documented workflow runs, plus the two targets that take a variable. Review round 2 replaced the single `Bash(make *)` grant: one `*` covered every goal, every option and every makefile. Any other target, and any option, now prompts; a new workflow step needs a new entry here. `make push` is granted but is an owner decision: `make commit` and `make push` are the only writers, and no agent pushes without the owner asking. |
| Stage one change | `Bash(git add <exact path>)`, one entry per top-level file an agent may stage (`BRANCH.md`, `AGENTS.md`, `CLAUDE.md`, `README.md`, `handover.md`, `harness.profile.json`, `package.json`, `package-lock.json`, `Cargo.lock`, `.claude/settings.json`) plus this branch's own two files (`docs/agent-permissions.md`, `tests/tools/agent-settings.test.ts`) | One file, one command: a two-file `git add` prompts, because no entry matches a second argument. Staging under any other path prompts. The guard refuses a directory pathspec (`docs`, `.github`), a non-canonical spelling (`./Makefile`, `rules/../Makefile`), an option, a wildcard, an absolute path, a secret and a `forbiddenPathDefaults` path. |
| Inspect the branch | `Bash(git status *)`, `Bash(git diff *)`, `Bash(git show *)`, `Bash(git log *)`, `Bash(git rev-parse *)`, `Bash(git ls-files *)`, `Bash(git branch --show-current)`, `Bash(git remote -v)` | Read-only. The trailing `*` also covers the bare command, so `Bash(git log *)` runs `git log` and `git log --oneline -5`; round 1 wrote a second entry per subcommand, which the matcher makes redundant. The space in the rule keeps `git diff *` from matching `git difftool`. |
| Read a pull request or CI run | `Bash(gh pr view *)`, `Bash(gh pr diff *)`, `Bash(gh pr checks *)`, `Bash(gh pr list *)`, `Bash(gh run view *)`, `Bash(gh run list *)`, `Bash(gh issue view *)`, `Bash(gh issue list *)`, `Bash(gh repo view *)` | Reads only, same bare/space pairing. Bare `gh api` is absent because it can POST, PUT and DELETE. |
| Read realisation state | `Bash(track report *)`, `Bash(track snapshot *)`, `Bash(track query *)`, `Bash(track audit *)`, `Bash(track validate *)`, `Bash(track events-contains *)`, `Bash(track workspace-id *)`, `Bash(track item show *)`, `Bash(track item ls *)`, `Bash(track decision ls *)`, `Bash(track journal status *)` | Reads only. No Track writer command is allowed: `.track/` is append-only and the CLI is its single writer. Checked in this worktree: run against a copy of `.track` through `--track-dir`, these commands all exit 0 and leave `events.jsonl` byte-identical. |
| Delegate and review | `Agent` | `harness/review` needs at least two peer reviewers. A subagent inherits this same policy, so it adds no authority. |
| Work set | `Task*`, `WebFetch`, `WebSearch`, `ToolSearch`, `Skill`, `AskUserQuestion`, `ScheduleWakeup`, `EnterPlanMode`, `ExitPlanMode`, `ListMcpResourcesTool`, `ReadMcpResourceTool` | No shell, no file write, no git write. |

Four entries are deliberately absent:

- `Monitor`: the bare tool approves any Monitor call, and Monitor starts a background shell command whose
  argument is not matched against `Bash(...)` patterns, which would route around `Bash(python*)` and
  `Bash(kubectl *)`. No documented flow here needs it; a Monitor call now prompts.
- `Agent(*)` is the same grant as `Agent`, second spelling; the repository defines no subagent type that a
  glob would have to reach.
- The 21 `mcp__playwright__browser_*` entries: the only references left in the repository are a
  `.playwright-mcp/` ignore line, an entry in the `tools/no-python.ts` allowlist and an archived plan under
  `docs/superpowers/plans/`; no rule, Makefile target, test or current workflow step needs the browser.
- `git push` is not granted at all. Review round 2 dropped the direct push spellings with the `make`
  wildcard, so a push is either `make push` or a prompt.

Nothing grants an undocumented `rtk` proxy: `make` and `git` are granted directly, so a wrapper spelling
would only add a path around the deny entries.

## The deny list (63 entries)

| Deny entry | Reason |
| --- | --- |
| `Bash(git push *-f*)`, `Bash(git push *--force*)`, `Bash(git push *+*)` | Force-push rewrites shared history. One `*-f*` spelling replaces the three position-specific entries of round 1 and also catches a combined short flag (`git push origin -fu`); `--force` contains `-f`, so the long form is listed for a reader, not because the matcher needs it. |
| `Bash(git -c*)` | `git -c core.hooksPath=/dev/null commit` neutralises the hook the `commit -n` deny protects. |
| `Bash(git reset --hard*)`, `Bash(git reset --keep*)`, `Bash(git reset --merge*)`, `Bash(git checkout -- .)` | Discard uncommitted work; `--keep` and `--merge` are the two remaining reset modes that touch the working tree. |
| `Bash(git clean -*f*)`, `Bash(git clean *-f*)` | Deletes untracked files, including an uncommitted `BRANCH.md`. Round 2 widened `-f*` to `-*f*` so a combined `git clean -df` is refused; `git clean -n` and `git clean --dry-run` still prompt instead of being refused. |
| `Bash(git add .)`, `Bash(git add -*)`, `Bash(git add *..*)` | Whole-tree staging bypasses selective staging (`rules/MASTER.md`). `Bash(git add -*)` replaces the separate `-A`, `-u` and `--all` entries and closes the option class, including `git add -- .`; `*..*` refuses a traversal spelling. |
| `Bash(git commit *--no-verify*)`, `Bash(git commit -n*)`, `Bash(git commit *-n)` | The `commit-msg` hook carries the no-attribution gate; the flag can sit on either side of the message. |
| `Bash(git *--output*)` | `git diff`, `git log` and `git show` accept `--output=<file>`, a write dressed as a read. |
| `Bash(git show *.env*)` | The object spelling `git show HEAD:.env` prints a committed secret. |
| `Bash(git log -p*)`, `Bash(git log *-p)`, `Bash(git log *-p *)`, `Bash(git log *--patch*)`, `Bash(git log -u*)`, `Bash(git log *-u)`, `Bash(git log *-u *)`, `Bash(git log *--unified*)` | A patch prints the content of a committed `.env`. `-p`, `--patch`, `-u` and `--unified` each need a position, so eight spellings. `Bash(git log *-p*)` is deliberately not used: it also matches `--pretty` and `--no-patch`, and would refuse `git log --pretty=oneline`, a documented read. |
| `Bash(make -f*)`, `Bash(make --file*)`, `Bash(make --makefile*)` | `make -f` runs a recipe from any makefile, which would spend the authority of the make grants on a file no review saw. Anchored at the first argument on purpose (see the residual limits). |
| `Bash(make -C*)`, `Bash(make --directory*)` | Same, through the working directory; the repository Makefile only ever runs from the worktree root. |
| `Bash(make -E*)`, `Bash(make --eval*)` | `--eval` injects a rule as text on the command line; `-E` is its short form. |
| `Bash(make -i*)`, `Bash(make --ignore-errors*)`, `Bash(make -k*)`, `Bash(make --keep-going*)` | These relax a failing prerequisite or recipe, which would let `make push` ignore a failed `check-push-attribution`. |
| `Bash(rm -rf /)`, `Bash(rm -rf --no-preserve-root*)`, `Bash(rm -rf /etc*)`, `Bash(rm -rf /usr*)`, `Bash(rm -rf /bin*)`, `Bash(rm -rf /sbin*)`, `Bash(rm -rf /lib*)`, `Bash(rm -rf /boot*)`, `Bash(rm -rf /var*)`, `Bash(rm -rf /root*)`, `Bash(rm -rf /dev*)`, `Bash(rm -rf /proc*)`, `Bash(rm -rf /sys*)` | Irreversible deletion of the root or a system tree. `/tmp` and the workspace roots are absent, so `rm -rf /tmp/build-out` prompts rather than being refused. |
| `Bash(docker system prune*)` | Destroys the pinned toolchain image and the lab volumes. |
| `Bash(gh repo delete*)`, `Bash(gh repo archive*)` | Repository-level GitHub destruction; owner-only. |
| `Bash(kubectl *)` | See the residual limits: no exception operator exists, so every direct call is refused. |
| `Bash(python*)`, `Bash(pip*)` | Zero Python; the patterns also cover `python3` and `pip3`. |
| `Read(./.env*)`, `Read(**/.env*)`, `Read(**/*.env)` | Secret files inside the checkout: the dotfile spellings, and a committed `prod.env` (`.gitignore` lists `.env` and `.env.*`, not `*.env`). |
| `Read(//**/.env*)`, `Read(//**/*.env)` | The same two shapes from the filesystem root. A relative rule only covers this checkout, so a `.env` under `/srv` or `/etc` was readable before review round 2. |
| `Read(~/**/.env*)`, `Read(~/**/*.env)` | The same two shapes from the home directory; kept as the home-anchored spelling even though `//` already spans it. |

## Residual limits

- Two allow entries end in a wildcard on a variable value (`Bash(make commit MSG=*)`,
  `Bash(make vitest MAXWORKERS=*)`). An option appended after that value, as in
  `make commit MSG="x" -f /tmp/evil.mk`, therefore matches the allow entry and runs. It is not expressible
  as a deny: a `*` matches spaces, so `Bash(make *-f *)` would also refuse `make commit MSG="… -f …"`, which
  is the documented way to write a commit message (review round 2, P2). The deny list anchors the same
  options at the first argument instead, and a target with no variable (`make push`, `make lint`, …) matches
  only its exact text, so `make push -i` prompts. Keep the variable forms to commit messages and worker
  counts.
- Redirection stays outside the pattern language: `git show > file` matches `Bash(git show *)`, and
  `git log > file` matches `Bash(git log *)`. The read-only git entries are read-only by intent and by
  review, not by enforcement of their redirection.
- Claude Code pre-approves a built-in set of read-only Bash commands (`ls`, `cat`, `head`, `tail`, `grep`,
  `find`, `wc`, `diff`, `stat`, `du`, `cd`, read-only `git`) in every mode. The secret denies cover the
  `Read` tool, `Grep`/`Glob` directory arguments and the git spellings that render a committed secret, not a
  shell reader: `cat .env` is not covered by this file. Blocking it needs `Bash(cat *)`-style entries or a
  `PreToolUse` hook.
- The make grants delegate the authority of one target each; the Makefile is the reviewed surface, which is
  why it is a forbidden path in `harness.profile.json`. `make push` scans the outgoing range with
  `make check-push-attribution` and refuses `main`, but the decision to push stays with the owner: no
  documented agent flow pushes without an explicit instruction.
- Staging a path outside the twelve named files prompts, one `git add` at a time, and a two-path command
  prompts as well. The guard test certifies that no granted entry can reach the whole tree, a directory, a
  traversal, a secret or a `forbiddenPathDefaults` path; it does not make staging a second file convenient.
- The `rm -rf` root list covers the system trees a build never deletes. `/opt`, `/srv`, `/snap` and any
  unknown root tree prompt rather than being refused.
- `kubectl` deny patterns have no "except" operator, so "non-lab context only" is not expressible. All
  direct `kubectl` calls are refused; the lab flows run through the `make` targets that pass a kubeconfig
  and pin the `k3d-sentbase-*` context.
- A `Read` deny entry covers a secret whose name one of the globs matches. A secret with an unrelated name
  stays out of reach, and so does one reached through a tool other than `Read`: a shell reader (previous
  point), or a non-`.env` path printed by `git show`.
- The guard test replays the matcher, it is not the matcher: it splits a command on the documented
  separators without modelling shell quoting, so a probe whose value contains `;` or `|` is judged more
  harshly than Claude Code would judge it. The fixtures avoid that shape on purpose.

## Changing a permission

1. Name the workflow step that needs it, and grant the narrowest path, target or subcommand scope that runs
   it.
2. Add its shape to `ALLOW_SHAPES` in `tests/tools/agent-settings.test.ts` with the step it serves; an entry
   that matches no shape fails the suite.
3. If the broad spelling stays reachable, extend the deny list and add the entry to the guarded list in the
   test instead of relying on the prompt.
4. For a `make` target, grant the exact `Bash(make <target>)` text, never a wildcard: a `*` would also match
   the make options.
5. Run `make vitest` and `make scope-check` before the commit.
