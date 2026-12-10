# Agent permissions in `.claude/settings.json`

`rules/MASTER.md` states the rules an agent follows in this repository. This page records how
`.claude/settings.json` enforces them, and `tests/tools/agent-settings.test.ts` guards both, so a later
edit cannot widen the policy silently.

## Enforcement layers

1. `.claude/settings.json`: Claude Code refuses a matching `deny` entry, prompts on anything neither
   allowed nor denied, and runs an allowed command without asking. `deny` wins over `allow`.
2. `tests/tools/agent-settings.test.ts` (`make vitest`): fails when one of the destructive deny entries
   disappears, when an allow entry matches a forbidden pattern, or when a `git add` entry stages the whole
   tree.
3. `make scope-check`: keeps an edit of `.claude/settings.json` inside the branch `BRANCH.md`, and
   `harness.profile.json` keeps the policy surface the allow list leans on (`Makefile`, workflows, hooks,
   `tools/check-attribution.sh`) behind an exception.

## The allow model

| Workflow step | Allow entry | Note |
| --- | --- | --- |
| Build, test, lint, typecheck, commit, scope, push, lab | `Bash(make *)` | The single documented entry point. Kept broad on purpose: the Makefile is reviewed, and editing it needs an exception. |
| Stage one change | `Bash(git add <path>)` | One entry per top-level path an agent may stage, plus the exact top-level files. No whole-tree spelling. |
| Inspect the branch | `Bash(git status*)`, `Bash(git diff*)`, `Bash(git show*)`, `Bash(git log*)`, `Bash(git rev-parse*)`, `Bash(git ls-files*)`, `Bash(git remote -v)`, `Bash(git branch --show-current)` | Read-only; `--show-current` stays exact. |
| Read a pull request or CI run | `Bash(gh pr view\|list\|diff\|checks*)`, `Bash(gh run view\|list*)`, `Bash(gh issue view\|list*)`, `Bash(gh repo view*)` | Reads only. Bare `gh api` is absent because it can POST, PUT and DELETE. |
| Read realisation state | `Bash(track report\|snapshot\|query\|audit\|validate\|events-contains\|workspace-id*)`, `Bash(track item show\|ls*)`, `Bash(track decision ls*)`, `Bash(track journal status*)` | Reads only. No Track writer command is allowed: `.track/` is append-only and the CLI is its single writer. |
| Delegate and review | `Agent` | `harness/review` needs at least two peer reviewers. A subagent inherits this same policy, so it adds no authority. |
| Work set | `Task*`, `WebFetch`, `WebSearch`, `Monitor`, `ToolSearch`, `Skill`, `AskUserQuestion`, `ScheduleWakeup`, `EnterPlanMode`, `ExitPlanMode`, `ListMcpResourcesTool`, `ReadMcpResourceTool` | No shell, no file write, no git write. |

Two entries are deliberately absent:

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

## The deny list

| Deny entry | Reason |
| --- | --- |
| `Bash(git push --force*)`, `Bash(git push -f*)` | Force-push rewrites shared history. |
| `Bash(git reset --hard*)` | Discards uncommitted work. |
| `Bash(git clean*)` | Deletes untracked files, including an uncommitted `BRANCH.md`. |
| `Bash(git add .)`, `Bash(git add -A*)`, `Bash(git add --all*)`, `Bash(git add -u*)` | Whole-tree staging bypasses selective staging. |
| `Bash(git commit --no-verify*)`, `Bash(git commit -n*)` | The `commit-msg` hook carries the no-attribution gate. |
| `Bash(git add *..*)` | A scoped `git add docs/*` prefix would otherwise accept `git add docs/../.track/…`. |
| `Bash(git *--output*)` | `git diff`, `git log` and `git show` accept `--output=<file>`, a write dressed as a read. |
| `Bash(rm -rf /*)` | Irreversible root-level deletion. |
| `Bash(docker system prune*)` | Destroys the pinned toolchain image and the lab volumes. |
| `Bash(gh repo delete*)`, `Bash(gh repo archive*)` | Repository-level GitHub destruction; owner-only. |
| `Bash(kubectl *)` | See the next section: no exception operator exists, so every direct call is refused. |
| `Read(./.env*)`, `Read(**/.env*)` | Secret files stay unreadable, including the `*.env*` paths `.gitignore` already covers. |
| `Bash(python*)`, `Bash(pip*)` | Zero Python; the patterns also cover `python3` and `pip3`. |

## Residual limits

- Claude Code matches a permission pattern against the command string, so a prefix rule cannot inspect the
  later arguments: `git add docs/a.md docs/../outside` starts with an allowed prefix. The `*..*` deny entry
  closes that spelling, and `make scope-check` plus the branch `BRANCH.md` catch the result a pattern cannot
  see.
- Shell redirection stays outside the pattern language: `git show > file` matches `Bash(git show*)`. The
  read-only git entries are read-only by intent and by review, not by enforcement of their redirection.
- `Bash(make *)` delegates the authority of every target to the agent; the Makefile is the reviewed surface,
  which is why it is a forbidden path in `harness.profile.json`. That includes `make push`: it scans the
  outgoing range with `make check-push-attribution` and refuses `main`, but the decision to push stays with
  the owner, not the agent.
- `kubectl` deny patterns have no "except" operator, so "non-lab context only" is not expressible. All
  direct `kubectl` calls are refused; the lab flows run through the `make` targets that pass a kubeconfig
  and pin the `k3d-sentbase-*` context. The only direct `kubectl` lines left in the tree are archived
  `docs/superpowers/plans/` history, not a current runbook.

## Changing a permission

1. Name the workflow step that needs it, and grant the narrowest path or subcommand scope that runs it.
2. If the broad spelling stays reachable, extend the deny list instead of relying on the prompt.
3. Update `tests/tools/agent-settings.test.ts` when a required deny entry moves.
4. Run `make vitest` and `make scope-check` before the commit.
