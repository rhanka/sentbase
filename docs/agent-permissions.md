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
  does not match `lsof`, while `Bash(ls*)` does. The `:*` suffix is a second spelling of the trailing `*`.
- Claude Code is aware of shell operators (`&&`, `||`, `;`, `|`, `|&`, `&`, newlines). Every subcommand of a
  compound command must pass on the allow side, and a deny or ask rule applies when **any** subcommand
  matches, including a command nested in a subshell or a command substitution. When the read-only analysis
  cannot fully parse a command, Claude Code asks for approval instead of treating it as read-only.
- Before matching, a fixed set of wrappers is stripped: `timeout`, `time`, `nice`, `nohup`, `stdbuf`, plus
  the builtins `command` and `builtin` and zsh's `noglob`. An allow rule also matches past a leading
  assignment of certain known-safe variables; a deny rule matches past any leading assignment. This is why
  the exact `Bash(make lint)` entry also covers `nice -n 19 make lint`, the spelling `rules/MASTER.md`
  mandates.
- Rules evaluate in order: deny, then ask, then allow, and rule specificity does not change that order.
  A matching ask rule prompts even when a more specific allow rule also matches. A bare tool name in
  `deny` removes the tool from the agent's context.
- A built-in set of read-only Bash commands runs without a prompt in every mode and is not configurable:
  `ls`, `cat`, `echo`, `pwd`, `head`, `tail`, `grep`, `find`, `wc`, `which`, `diff`, `stat`, `du`, `cd`
  and read-only forms of git. Absence from the allow list therefore never prompted for those forms; the
  only way to require a prompt for one is an `ask` (or `deny`) rule. The installed engine (2.1.346)
  names the git forms in its own subcommand list: `blame`, `cat-file`, `check-attr`, `check-ignore`,
  `diff` and its hyphenated siblings, `grep`, `log`, `ls-files`, `rev-list`, `show`, `status` and
  `rev-parse`, read from the binary for review round 4.
- `Read`/`Edit` rules are **path** patterns in gitignore syntax: `//path` anchors at the filesystem root,
  `~/path` at the home directory, `/path` at the settings source (the project root here) and `path` or
  `./path` at the current directory. A pattern with no `/` matches a file name at any depth, so `Read(.env)`
  and `Read(**/.env)` are the same rule. `Write(path)`, `Grep(path)` and `Glob(path)` rules are accepted but
  never match; the `Read` and `Edit` rules are what cover Grep, Glob and the file tools.
- Anything neither allowed, denied nor asked prompts, except the built-in read-only set above. A deny
  list is therefore a set of spellings, never a semantic block: the reference states that a deny rule
  does not stop the same program invoked by path (`/usr/bin/git`) or through `sh -c`.

## Enforcement layers

1. `.claude/settings.json`: Claude Code refuses a matching `deny` entry, prompts on a matching `ask`
   entry and on anything neither allowed nor denied (outside the built-in read-only set), and runs an
   allowed or built-in read-only command without asking.
2. `tests/tools/agent-settings.test.ts` (`make vitest`) replays the matcher documented above. Every deny
   entry and every ask entry is listed in the test, in both directions, so deleting one fails and adding
   an unguarded one fails. Every allow entry must match one of the documented shapes below, and the
   hypothetical broader entries (`Bash(git *)`, `Bash(make *)`, `Bash(make commit MSG=*)`,
   `Bash(git add docs)`, `Bash(git diff --stat)`, …) must be refused. No allow entry may carry a wildcard
   at all. Every allow entry is then probed with eleven widening suffixes (an option, a revision, a
   second path), and none may be reachable. A final set of probes asserts that every destructive
   spelling is denied, that no probe reaches a silent run under the effective outcome (deny, then ask,
   then allow, then the built-in read-only set — so a content-bearing read the built-in set would run
   must be denied or asked), that no ask entry covers a documented-workflow command, and that the
   documented workflow runs without a prompt. The replay splits a command on the shell operators
   **outside quotes**, so a quoted message that contains `;` or `|` stays one command, and it strips
   the same wrappers as the harness.
3. `make scope-check`: keeps an edit of `.claude/settings.json` inside the branch `BRANCH.md`, and
   `harness.profile.json` keeps the policy surface the allow list leans on (`Makefile`, workflows, hooks,
   `tools/check-attribution.sh`) behind an exception. The guard test reads its `forbiddenPathDefaults` and
   refuses a `git add` entry that names one of those paths.

## The allow model (63 entries)

Every Bash entry is one **exact command**: no wildcard, no variable, no argument slot. Review round 3
removed the last two patterns, `Bash(make commit MSG=*)` and `Bash(make vitest MAXWORKERS=*)`, because a
trailing `*` also approved an option appended after the value (`make commit MSG="x" -f /tmp/evil.mk`), and no
deny spelling excluded that shape without also refusing a message that contains ` -f `. A command that
carries a variable now prompts, which is the trade this branch makes: authority is granted as text a review
can read, and everything else is a decision the owner takes at the prompt. Review round 4 removed the
three exact diff grants: `git diff` and `git diff --cached` print the patch of a modified or deleted
tracked `.env`, and no pattern carves `--stat` out of an ask rule for content-bearing diffs (see the ask
list), so every diff prompts and the silent metadata reads are `git status` forms and `git ls-files`.

| Workflow step | Allow entry | Note |
| --- | --- | --- |
| Gate and push | `Bash(make help)`, `Bash(make lint)`, `Bash(make fmt-check)`, `Bash(make clippy)`, `Bash(make build)`, `Bash(make test)`, `Bash(make check-ts)`, `Bash(make check-no-python)`, `Bash(make vitest)`, `Bash(make check)`, `Bash(make scope-check)`, `Bash(make push)` | One entry per target the documented workflow runs, and no argument on any of them. `make vitest` runs the suite without a worker cap; `make vitest MAXWORKERS=2` prompts. `make push` is granted but is an owner decision: no agent pushes without being asked, and the Makefile scans the outgoing range itself. |
| Stage one change | `Bash(git add <exact path>)`, one entry per top-level file an agent may stage (`BRANCH.md`, `AGENTS.md`, `CLAUDE.md`, `README.md`, `handover.md`, `harness.profile.json`, `package.json`, `package-lock.json`, `Cargo.lock`, `.claude/settings.json`) plus this branch's own two files (`docs/agent-permissions.md`, `tests/tools/agent-settings.test.ts`) | One file, one command: a two-file `git add` prompts, because no entry matches a second argument. Staging under any other path prompts. The guard refuses a directory pathspec (`docs`, `.github`), a non-canonical spelling (`./Makefile`, `rules/../Makefile`), an option, a wildcard, an absolute path, a secret and a `forbiddenPathDefaults` path. |
| Inspect the working tree | `Bash(git status)`, `Bash(git status --short)`, `Bash(git status --porcelain)`, `Bash(git ls-files)`, `Bash(git rev-parse --show-toplevel)`, `Bash(git branch --show-current)`, `Bash(git remote -v)` | None of these can render the content of a commit: `git status` with no option has no `-v` diff, and `git ls-files` prints paths. These are the metadata-only inspection reads. Every diff form, `git show`, `git log`, `git blame`, `git grep`, `git cat-file`, `git stash` and `git status -v` prompt through the ask list below; see the residual limits. |
| Read a pull request or CI run | `Bash(gh pr view)`, `Bash(gh pr list)`, `Bash(gh pr checks)`, `Bash(gh run list)`, `Bash(gh issue list)`, `Bash(gh repo view)` | Reads only, and only the argument-free forms: `gh pr view`, `gh pr checks` default to the current branch's pull request. An argument (`gh pr view 42`, `gh run view 12 --log`) prompts. Bare `gh api` is absent because it can POST, PUT and DELETE. |
| Read realisation state | `Bash(track report)`, `Bash(track snapshot)`, `Bash(track query)`, `Bash(track audit)`, `Bash(track validate)`, `Bash(track workspace-id)`, `Bash(track item ls)`, `Bash(track decision ls)`, `Bash(track journal status)` | Reads only, and only the argument-free forms. No Track writer command is allowed: `.track/` is append-only and the CLI is its single writer. Checked in this worktree: run against a copy of `.track` through `--track-dir`, these commands all exit 0 and leave `events.jsonl` byte-identical. `track item show <id>` and the filter flags prompt rather than carrying a grant on their argument. |
| Delegate and review | `Agent` | `harness/review` needs at least two peer reviewers. A subagent inherits this same policy, so it adds no authority. |
| Work set | `Task*`, `WebFetch`, `WebSearch`, `ToolSearch`, `Skill`, `AskUserQuestion`, `ScheduleWakeup`, `EnterPlanMode`, `ExitPlanMode`, `ListMcpResourcesTool`, `ReadMcpResourceTool` | No shell, no file write, no git write. |

The shapes that are deliberately absent:

- `Monitor`: the bare tool approves any Monitor call, and Monitor starts a background shell command whose
  argument is not matched against `Bash(...)` patterns, which would route around `Bash(python*)` and
  `Bash(kubectl *)`. No documented flow here needs it; a Monitor call now prompts.
- `Agent(*)` is the same grant as `Agent`, second spelling; the repository defines no subagent type that a
  glob would have to reach.
- The 21 `mcp__playwright__browser_*` entries: the only references left in the repository are a
  `.playwright-mcp/` ignore line, an entry in the `tools/no-python.ts` allowlist and an archived plan under
  `docs/superpowers/plans/`; no rule, Makefile target, test or current workflow step needs the browser.
- `git push` is not granted at all. A push is either `make push` or a prompt.
- `gh run view`, `gh issue view`, `gh pr view <number>`, `track item show`, `track
  events-contains`: each one needs an argument the policy does not grant, so it prompts by absence.
  `gh pr diff` renders the patch of every file a pull request touches (a `.env` included) and prompts
  through the ask list.

Nothing grants an undocumented `rtk` proxy: `make` and `git` are granted directly, so a wrapper spelling
would only add a path around the deny entries.

## The ask list (17 entries)

An ask entry prompts even where the built-in read-only set or an allow rule would otherwise run the
command silently. Review round 4 added this list because the sensitive reads below are read-only forms
of git in the engine: removing their grants (round 3) never prompted for them, it only left them to
the built-in set. Review round 5 added the recursive content searches for the same reason: `grep` is a
built-in read-only command, so `grep -rn pattern .` ran silently and could print a secret file it
never names. The guard proves each probed git form is classified built-in read-only and still cannot
run without a prompt, that each probed recursive search prompts, and that no ask entry covers a
documented-workflow command.

| Ask entry | Reason |
| --- | --- |
| `Bash(git diff *)` | Every argument-bearing diff prints a patch — a revision pair, a pathspec, `--cached`. The trailing `*` also matches the bare command and `git diff --stat`; with no "except" operator the metadata form prompts too, so its grant is removed rather than left dead under an ask rule that would win over it. |
| `Bash(git diff-*)` | The hyphenated siblings `diff-tree`, `diff-files` and `diff-index` print patches under a different subcommand word. |
| `Bash(git show *)` | Prints a commit patch, or one object addressed by path (`HEAD:.env`). The `--stat` form prompts too, for the same no-exception reason. |
| `Bash(git log *)` | Metadata forms (`--oneline`) and patch forms alike prompt; the patch spellings are denied outright below, and this entry covers the rest, including a combined `-1p`. |
| `Bash(git blame *)`, `Bash(git grep *)`, `Bash(git cat-file *)` | Each prints file content: blame annotates every line, grep prints matching lines, and `cat-file -p <rev>:<path>` prints a whole blob. All three are in the engine's read-only subcommand list. |
| `Bash(git stash *)` | `stash show -p` prints the stashed patch; the plain-metadata forms (`list`, `show`) prompt as well rather than carrying a sub-argument spelling. |
| `Bash(git status -*v*)` | `-v` and `--verbose`, alone or combined, add a diff to the status output. The pattern needs a `v` after the first `-`, so `--short` and `--porcelain` keep their grants. |
| `Bash(gh pr diff *)` | Renders the patch of every file the pull request touches. Not a built-in read-only command, so absence already prompted; the entry makes the prompt explicit in every mode. |
| `Bash(grep -r*)`, `Bash(grep -R*)`, `Bash(grep --recursive*)` | Recursive search in first position (`-rn`, `-rI`, `--recursive`). It walks a tree without naming the files it reads, so a `.env` inside it reaches the transcript without ever matching a `Read` deny. |
| `Bash(grep -*r *)`, `Bash(grep -*R *)` | The same flag as the last letter of a combined cluster (`-nr`, `-iR`). A letter in the middle of a cluster (`-irn`) matches no entry here; see the residual limits. |
| `Bash(rg *)`, `Bash(rgrep *)` | Ripgrep searches recursively by default, and `rgrep` is recursive `grep` by definition. The trailing `*` also matches the bare command. |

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
| `Bash(git show *.env*)`, `Bash(git log -p*)`, `Bash(git log *-p)`, `Bash(git log *-p *)`, `Bash(git log *--patch*)`, `Bash(git log -u*)`, `Bash(git log *-u)`, `Bash(git log *-u *)`, `Bash(git log *--unified*)` | The object spelling `git show HEAD:.env` and a patch both print a committed secret. No allow entry renders a commit any more, and the ask list prompts for the remaining forms, so these entries refuse their spellings even at an approved prompt; they are a set of spellings, not a block: `git log -1p` prints a patch and no entry here matches it, which is why `Bash(git log *)` asks. `Bash(git log *-p*)` is deliberately not used, because it also refuses `git log --pretty=oneline` and `git log --no-patch`. |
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

- **A variable or an argument prompts.** `make commit MSG="…"`, `make vitest MAXWORKERS=2`,
  `gh pr view 42`, `gh run view 12 --log` and `track item show <id>` prompt by absence: none of them is
  a built-in read-only command. The git reads prompt by ask rule instead (round 4): `git show HEAD`,
  `git log --oneline -5`, every `git diff` form including `--stat` and `--cached`, `git blame`,
  `git grep`, `git cat-file`, `git stash` and `git status -v` are built-in read-only forms that would
  run silently without the ask list. Review round 3 accepted the variable cost instead of a longer deny
  list: the grant that would run them is a trailing `*`, and a trailing `*` also accepts the option
  appended after the value, which is the shape no deny spelling can exclude without refusing a
  legitimate commit message.
- **A deny entry is not a security boundary.** The reference states a deny rule does not match the same
  program by path (`/usr/bin/git clean -fdx`) or inside `sh -c`. The allow list is exact text, so those
  spellings prompt, but nothing refuses them; the prompt is the control, and a `PreToolUse` hook or the
  sandbox is the enforcement point for a command that must never run.
- **Redirection adds a target check, not a free write.** For `> file`, `>> file` and `2> file`, the
  reference checks the target against the `Edit` allow and deny rules, the protected paths and the working
  directories, states that a `Bash` rule "allows the command, not the target", and requires approval for a
  target that starts with `~` or holds a glob character. This policy grants no `Edit` rule, so a
  approved `git diff` prompt does not by itself authorise `git diff > file`. Targets with no file behind them
  (`/dev/null`, `2>&1`), and a command the analysis cannot parse, are not checked.
- **Input redirection is checked against `Read`.** For `< file`, the reference checks the target against the
  `Read` allow and deny rules (v2.1.257 and later), so `cat < .env` is refused by `Read(./.env*)`.
- **A shell reader is covered where the command names the file, and recursive searches prompt.** The
  reference applies `Read` and `Edit` deny rules to redirect targets and to the file commands Claude Code
  can analyse, such as `cat`, `head`, `tail`, `sed` and `tee`, which is why `cat .env` is refused here.
  Review round 5 added ask entries for the recursive searches that read a tree without naming a file
  (`grep -r` and `-R` in first position, `--recursive`, and `rg` or `rgrep` in any form), because `grep`
  is in the built-in read-only set and would otherwise run them silently. Review round 6 widened the
  cluster spellings to `grep -*r*` and `grep -*R*`, so the letter anywhere after a dash prompts
  (`grep -irn pattern .`, an option placed after the operands); some non-recursive greps whose later
  words hold the letter prompt too, and the Grep tool covers those searches without a prompt. The
  spellings stay a set, not a block: a program invoked by absolute path
  (`/usr/bin/grep -rn`), and other tree-walking readers (`find … -exec grep …`, `sed -n …` over a tree)
  match no entry. A subprocess that opens files itself (`node -e`, `sh -c 'cat .env'`) and a `tee` target
  checked only from v2.1.269 are likewise outside what this file covers. The built-in read-only set
  (`ls`, `cat`, `echo`, `pwd`, `head`, `tail`, `grep`, `find`, `wc`, `which`, `diff`, `stat`, `du`, `cd`,
  read-only `git`) runs without a prompt in every mode and is not configurable. The ask list above narrows
  its git forms to the ones that print content and its `grep` form to the recursive spellings listed; the
  `Read` denies are what narrow the file readers, the Grep tool goes through those same `Read` rules, and
  the sandbox is the boundary for the rest.
- **The guard test replays the matcher, it is not the matcher.** It splits on the documented operators
  outside quotes, strips the documented wrappers, reads `$(...)` and backticks only where the shell
  would run them (single-quoted or escaped text is literal, and `$((...))` is arithmetic, not a
  command), expands substitutions level by level so a deny or ask match is found at any depth, and
  rejects nesting deeper than one level as runnable text: such a command is never judged allowed or
  able to run without a prompt in the replay, even when every command inside it is benign (review
  round 5; one-level expansion hid `echo $(echo $(git clean -fdx))` behind the outer `echo`). It models
  the outcome order deny, ask, allow, built-in read-only with the engine's git subcommand list. It
  does not model here-documents, process substitution, env-var assignment prefixes, or a
  file-descriptor redirect (`2>&1` is split as if it were a separator, so such a probe is judged more
  harshly than Claude Code judges it).
- **The make grants delegate the authority of one target each, and they assume the repository root.** A
  pattern matches command text only, so it cannot bind the working directory or the makefile selected at
  runtime: the `Bash(make lint)` form also matches when typed in a subdirectory, where `make` would read
  a `Makefile` there instead of the reviewed one at the root (review round 5). The grants therefore assume
  the session runs at the repository root. The guard half of that assumption is a test that finds exactly
  one Makefile in the source tree, at the root, so no nested source makefile exists for a stray
  subdirectory invocation to pick up; ignored build and vendor trees (`tmp/`, `target/`, `node_modules/`,
  `dist/`) are outside that scan, and a makefile added there or after the guard ran is a residual limit,
  not a pattern this file can express. Binding the directory at runtime would need a hook, which this
  convergence round deliberately does not add. The Makefile itself is the reviewed surface, which is why
  it is a forbidden path in `harness.profile.json`. `make push` scans the outgoing range with
  `make check-push-attribution` and refuses `main`, but the decision to push stays with the owner.
- **Staging a path outside the twelve named files prompts**, one `git add` at a time, and a two-path command
  prompts as well. The guard test certifies that no granted entry can reach the whole tree, a directory, a
  traversal, a secret or a `forbiddenPathDefaults` path; it does not make staging a second file convenient.
  The `BRANCH.md` lifecycle waiver in that guard covers absence only (review round 5): a directory at
  that path fails the guard instead of passing as the removed file would.
- **The `rm -rf` root list covers the system trees a build never deletes.** `/opt`, `/srv`, `/snap` and any
  unknown root tree prompt rather than being refused.
- **`kubectl` deny patterns have no "except" operator**, so "non-lab context only" is not expressible. All
  direct `kubectl` calls are refused; the lab flows run through the `make` targets that pass a kubeconfig
  and pin the `k3d-sentbase-*` context.
- **A `Read` deny entry covers a secret whose name one of the globs matches.** A secret with an unrelated
  name stays out of reach of this file, and so does one reached through a tool other than `Read`: a shell
  reader (previous point), or a non-`.env` path printed by a command the owner approves.

## Changing a permission

1. Name the workflow step that needs it, and grant the narrowest exact command that runs it.
2. Add its shape to `ALLOW_SHAPES` in `tests/tools/agent-settings.test.ts` with the step it serves; an entry
   that matches no shape fails the suite, and a wildcard fails twice.
3. Never grant a `*`: it also matches the arguments that follow, and the sweep over `WIDENING_SUFFIXES` in
   the guard shows what that buys an attacker. If a step needs a variable, let it prompt, or write a
   `PreToolUse` hook that validates the parsed arguments.
4. If the broad spelling stays reachable, extend the deny list and add the entry to the guarded list in the
   test instead of relying on the prompt. If the command is in the built-in read-only set, absence from
   the allow list never prompts in the real engine: add an ask entry (guarded the same way) instead.
5. Run `make vitest` and `make scope-check` before the commit.
