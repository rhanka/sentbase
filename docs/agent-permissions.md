# Agent permissions in `.claude/settings.json`

`rules/MASTER.md` states the rules an agent follows in this repository. This page records how
`.claude/settings.json` enforces them, and `tests/tools/agent-settings.test.ts` guards both, so a later
edit cannot widen the policy silently.

## Enforcement layers

1. `.claude/settings.json`: Claude Code refuses a matching `deny` entry, prompts on anything neither
   allowed nor denied, and runs an allowed command without asking. `deny` wins over `allow`, but a pattern
   only sees the command string, so the deny list is a set of spellings, not a semantic block.
2. `tests/tools/agent-settings.test.ts` (`make vitest`): four checks. Every deny entry is listed in the
   test, so deleting one fails and adding an unguarded one fails. Every allow entry must match one of the
   documented shapes below, and a set of hypothetical broader entries (`Bash(git *)`, `Bash(gh *)`,
   `Bash(make -f*)`, `Bash(git add .github/workflows/*)`, …) must be refused. A glob replay of Claude
   matching then checks that each probed destructive spelling is denied, that every probed command an
   allow entry would reach is denied too, and that the branch workflow and safe inspection stay out of the
   deny list.
3. `make scope-check`: keeps an edit of `.claude/settings.json` inside the branch `BRANCH.md`, and
   `harness.profile.json` keeps the policy surface the allow list leans on (`Makefile`, workflows, hooks,
   `tools/check-attribution.sh`) behind an exception. The guard test also reads its
   `forbiddenPathDefaults` and refuses a `git add` entry that names one of those paths.

## The allow model

| Workflow step | Allow entry | Note |
| --- | --- | --- |
| Build, test, lint, typecheck, commit, scope, push, lab | `Bash(make *)` | The single documented entry point. Kept broad because the Makefile is reviewed and editing it needs an exception; the `-f`, `-C`, `--file`, `--directory` and `--eval` spellings are denied, so a recipe cannot come from a makefile the review never saw. |
| Stage one change | `Bash(git add <exact path>)` | One entry per top-level file an agent may stage (`BRANCH.md`, `AGENTS.md`, `CLAUDE.md`, `README.md`, `handover.md`, `harness.profile.json`, `package.json`, `package-lock.json`, `Cargo.lock`, `.claude/settings.json`). No directory glob is granted: `*` also matches the spaces and options that follow, so `git add docs/*` approved `git add docs/x.md -A`, `git add docs/x.md .track/…` and `git add docs/x.md -f .env`. Staging a file under a directory therefore prompts. |
| Inspect the branch | `Bash(git status)`, `Bash(git status *)`, `Bash(git diff)`, `Bash(git diff *)`, `Bash(git show)`, `Bash(git show *)`, `Bash(git log)`, `Bash(git log *)`, `Bash(git rev-parse *)`, `Bash(git ls-files)`, `Bash(git ls-files *)`, `Bash(git branch --show-current)`, `Bash(git remote -v)` | Read-only. The space form pins the subcommand, so `git diff *` no longer matches `git difftool`; the bare form is granted once for the calls that take no argument. |
| Read a pull request or CI run | `Bash(gh pr view *)`, `Bash(gh pr diff)`, `Bash(gh pr diff *)`, `Bash(gh pr checks)`, `Bash(gh pr checks *)`, `Bash(gh pr list)`, `Bash(gh pr list *)`, `Bash(gh run view *)`, `Bash(gh run list)`, `Bash(gh run list *)`, `Bash(gh issue view *)`, `Bash(gh issue list)`, `Bash(gh issue list *)`, `Bash(gh repo view)`, `Bash(gh repo view *)` | Reads only, same bare/space pairing as the git reads. Bare `gh api` is absent because it can POST, PUT and DELETE. |
| Read realisation state | `Bash(track report)`, `Bash(track report *)`, `Bash(track snapshot)`, `Bash(track snapshot *)`, `Bash(track query)`, `Bash(track query *)`, `Bash(track audit)`, `Bash(track audit *)`, `Bash(track validate)`, `Bash(track validate *)`, `Bash(track events-contains *)`, `Bash(track workspace-id)`, `Bash(track workspace-id *)`, `Bash(track item show *)`, `Bash(track item ls)`, `Bash(track item ls *)`, `Bash(track decision ls)`, `Bash(track decision ls *)`, `Bash(track journal status)`, `Bash(track journal status *)` | Reads only. No Track writer command is allowed: `.track/` is append-only and the CLI is its single writer. Checked in this worktree: run against a copy of `.track` through `--track-dir`, `report`, `snapshot`, `query`, `audit`, `validate`, `workspace-id`, `item ls`, `decision ls` and `journal status` all exit 0 and leave `events.jsonl` byte-identical. |
| Delegate and review | `Agent` | `harness/review` needs at least two peer reviewers. A subagent inherits this same policy, so it adds no authority. |
| Work set | `Task*`, `WebFetch`, `WebSearch`, `ToolSearch`, `Skill`, `AskUserQuestion`, `ScheduleWakeup`, `EnterPlanMode`, `ExitPlanMode`, `ListMcpResourcesTool`, `ReadMcpResourceTool` | No shell, no file write, no git write. |

Three entries are deliberately absent:

- `Monitor`: the bare tool approves any Monitor call, and Monitor starts a background shell command whose
  argument is not matched against `Bash(...)` patterns, which would route around `Bash(python*)` and
  `Bash(kubectl *)`. No documented flow here needs it; a Monitor call now prompts. The `Task*` tools cover
  the same work without a shell.
- `Agent(*)` is the same grant as `Agent`, second spelling; the repository defines no subagent type that a
  glob would have to reach.
- The 21 `mcp__playwright__browser_*` entries: the only references left in the repository are a
  `.playwright-mcp/` ignore line, an entry in the `tools/no-python.ts` allowlist and an archived plan under
  `docs/superpowers/plans/`; no rule, Makefile target, test or current workflow step needs the browser.
  `browser_click`, `browser_type`, `browser_fill_form`, `browser_file_upload`, `browser_evaluate` and
  `browser_handle_dialog` also drive state outside `make`. Re-add a single tool if a documented flow needs
  one.

Nothing grants an undocumented `rtk` proxy: `make` and `git` are granted directly, so a wrapper spelling
would only add a path around the deny entries.

## The deny list (53 entries)

| Deny entry | Reason |
| --- | --- |
| `Bash(git push --force*)`, `Bash(git push -f*)`, `Bash(git push *--force*)`, `Bash(git push *-f)`, `Bash(git push *-f *)`, `Bash(git push *+*)` | Force-push rewrites shared history, and a flag or a `+ref` refspec can sit anywhere in the argument list. |
| `Bash(git -c*)` | `git -c core.hooksPath=/dev/null commit` neutralises the hook the `commit -n` deny protects. |
| `Bash(git reset --hard*)`, `Bash(git reset --keep*)`, `Bash(git reset --merge*)`, `Bash(git checkout -- .)` | Discard uncommitted work; `--keep` and `--merge` are the two remaining reset modes that touch the working tree. |
| `Bash(git clean -f*)`, `Bash(git clean *-f*)` | Deletes untracked files, including an uncommitted `BRANCH.md`. Narrowed from `Bash(git clean*)` in review round 1 so `git clean -n` and `git clean --dry-run` prompt instead of being refused. |
| `Bash(git add .)`, `Bash(git add -A*)`, `Bash(git add --all*)`, `Bash(git add -u*)` | Whole-tree staging bypasses selective staging. |
| `Bash(git add *..*)` | A path prefix would otherwise accept `git add docs/../.track/…`. |
| `Bash(git commit --no-verify*)`, `Bash(git commit -n*)` | The `commit-msg` hook carries the no-attribution gate. |
| `Bash(git *--output*)` | `git diff`, `git log` and `git show` accept `--output=<file>`, a write dressed as a read. |
| `Bash(git show *:*.env*)`, `Read(./.env*)`, `Read(**/.env*)`, `Read(**/*.env)` | Secret files stay unreadable: the dotfile spelling, a committed `prod.env` (`.gitignore` lists `.env` and `.env.*`, not `*.env`) and the object spelling `git show HEAD:.env`. |
| `Bash(make -f*)`, `Bash(make *-f *)`, `Bash(make --file*)`, `Bash(make *--file*)` | `make -f` runs a recipe from any makefile, which would spend the authority `Bash(make *)` delegates on a file no review saw. |
| `Bash(make -C*)`, `Bash(make *-C *)`, `Bash(make --directory*)`, `Bash(make *--directory*)` | Same, through the working directory; the repository Makefile only ever runs from the worktree root. |
| `Bash(make *--eval*)` | `--eval` injects a rule as text on the command line. |
| `Bash(rm -rf /)`, `Bash(rm -rf --no-preserve-root*)`, `Bash(rm -rf /etc*)`, `Bash(rm -rf /usr*)`, `Bash(rm -rf /bin*)`, `Bash(rm -rf /sbin*)`, `Bash(rm -rf /lib*)`, `Bash(rm -rf /boot*)`, `Bash(rm -rf /var*)`, `Bash(rm -rf /root*)`, `Bash(rm -rf /dev*)`, `Bash(rm -rf /proc*)`, `Bash(rm -rf /sys*)` | Irreversible deletion of the root or a system tree. Narrowed from `Bash(rm -rf /*)` in review round 1: `/tmp` and the workspace roots are absent, so `rm -rf /tmp/build-out` prompts rather than being refused. |
| `Bash(docker system prune*)` | Destroys the pinned toolchain image and the lab volumes. |
| `Bash(gh repo delete*)`, `Bash(gh repo archive*)` | Repository-level GitHub destruction; owner-only. |
| `Bash(kubectl *)` | See the next section: no exception operator exists, so every direct call is refused. |
| `Bash(python*)`, `Bash(pip*)` | Zero Python; the patterns also cover `python3` and `pip3`. |

## Residual limits

- Claude Code matches a permission pattern against the command string. The deny list therefore names
  spellings: it refuses the shapes listed above, it does not reason about the command. Using `-f` inside a
  commit message (`make commit MSG="… -f …"`) matches `Bash(make *-f *)` and is refused, and a combined
  short flag after the remote (`git push origin -fu`) is not covered by `Bash(git push *-f*)`.
- Redirection stays outside the pattern language: `git show > file` matches `Bash(git show *)`, and
  `git log > file` matches `Bash(git log *)`. The read-only git entries are read-only by intent and by
  review, not by enforcement of their redirection.
- `Bash(make *)` delegates the authority of every target to the agent; the Makefile is the reviewed
  surface, which is why it is a forbidden path in `harness.profile.json`. That includes `make push`: it
  scans the outgoing range with `make check-push-attribution` and refuses `main`, but the decision to push
  stays with the owner, not the agent. A push to `main` is not expressible as a deny pattern.
- Staging a path outside the ten named files prompts, one `git add` at a time. The prompt is the review
  point; the guard test only certifies that no granted entry can reach the whole tree, a traversal, a
  secret or a `forbiddenPathDefaults` path.
- The `rm -rf` root list covers the system trees a build never deletes. `/opt`, `/srv`, `/snap` and any
  unknown root tree prompt rather than being refused.
- `kubectl` deny patterns have no "except" operator, so "non-lab context only" is not expressible. All
  direct `kubectl` calls are refused; the lab flows run through the `make` targets that pass a kubeconfig
  and pin the `k3d-sentbase-*` context.
- `Read(...)` patterns are path globs whose absolute-path matching was not verified in this environment:
  `Read(**/.env*)` is treated as covering a `.env` file under any directory, and the same deny set carries
  `Read(**/*.env)` for the `prod.env` spelling. Neither covers a secret with an unrelated name, or a
  secret reached through a tool other than `Read`.

## Changing a permission

1. Name the workflow step that needs it, and grant the narrowest path or subcommand scope that runs it.
2. Add its shape to `ALLOW_SHAPES` in `tests/tools/agent-settings.test.ts` with the step it serves; an entry
   that matches no shape fails the suite.
3. If the broad spelling stays reachable, extend the deny list and add the entry to the guarded list in the
   test instead of relying on the prompt.
4. Run `make vitest` and `make scope-check` before the commit.
