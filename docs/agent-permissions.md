# Agent permissions in `.claude/settings.json`

`rules/MASTER.md` states the rules an agent follows in this repository. `.claude/settings.json` enforces the
part of them that a permission rule can express, and `tests/tools/agent-settings.test.ts` guards it.

## Policy (owner decision, 2026-12-12)

The repository's agent is a conductor. It reads, runs git and GitHub commands, launches delegated builds
and merges PRs, so it must never stall on a permission dialog that nobody answers. An ask entry opens such a
dialog even in auto mode, and a deny that mirrors an allow makes the auto-mode classifier refuse
equivalent spellings (for example `xargs git add` once `git add .` is denied). The policy is therefore
the one of the other owner projects: broad allow, no ask, short deny.

- **Allow**: `make *` (including `make clean-target`), read-only shell (`grep`, `rg`, `ls`, `cat`, `head`,
  `tail`, `wc`, `find`, `jq`, `awk`, `sed -n`, `diff`, `sort`, `xargs`, `echo`, `mkdir`), git (status, diff, log,
  show, blame, add, commit, push, fetch, pull, rebase, merge, switch, checkout, worktree, stash, restore,
  cherry-pick, tag, branch, remote), `gh pr|issue|run|api`, `docker`, `cargo`, `npm`, `npx`, `node`, `track`,
  `h2a`, `/home/antoinefa/src/ubuntu/janitor/vibe-gate.sh`, the h2a MCP tools (`mcp__plugin_h2a_h2a__*`), and
  the agent/task tools.
- **Ask**: none.
- **Deny**:
  - force push in every position (`--force`, `--force-with-lease`, `-f`, `+refspec`);
  - `git reset --hard` and `git clean -f`;
  - commit-hook bypass (`--no-verify`);
  - root or home-wide deletion (`rm -rf /`, `rm -rf ~*`, `--no-preserve-root`);
  - `gh repo delete` and `gh secret` (publishing secrets);
  - Python and pip;
  - every `Read` spelling of a `.env` file.

A deny rule refuses the command even when an agent or a prompt would approve it. A force push therefore
stays an owner action outside the agent permissions.

## Disk cleanup

`make clean-target` removes the worktree's `target/` and `tmp/toolchain`. Agents use it instead of a bare
`rm -rf`, which Claude Code's built-in check flags whatever the rules say.

## Residual limits

- An allowed read can print a tracked secret through a patch (`git log -p`, `git show HEAD:<file>`). The
  repository keeps secrets out of git (`.env` is ignored), and `Read` of `.env` stays denied.
- A deny pattern matches command text only. A spelling the patterns do not list, or a command run inside
  a script, is not caught. The commit hook and CI (`make check-attribution`, `make scope-check`) remain
  the enforcement points.
