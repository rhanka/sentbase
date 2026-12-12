# Agent permissions in `.claude/settings.json`

`rules/MASTER.md` states the rules an agent follows in this repository. `.claude/settings.json` enforces the
part of them that a permission rule can express, and `tests/tools/agent-settings.test.ts` guards it.

## Policy (owner decision, 2026-12-12)

The policy is aligned with the other owner projects, which carry no ask list and a short deny list.
The earlier policy (ODB-GOV-10, PR #70) put every content-bearing read (`git diff`, `git log`, `git show`,
`grep`, `rg`, `diff`) on an ask list. An ask entry opens a permission dialog even in auto mode. Nobody
answers it for an unattended conductor, so the dialog closed as a refusal and the agent stopped. The
owner chose to align the rules with the other projects instead.

- **Allow**: the documented make targets (including `make clean-target`), selective staging
  (`git add <files>`), git and GitHub reads, `grep`, `rg`, `diff`, and Track reads. Anything else goes to
  the auto-mode classifier or prompts, as in the other projects.
- **Ask**: none.
- **Deny**:
  - force push in every position (`--force`, `--force-with-lease`, `-f`, `+refspec`);
  - commit-hook bypass (`--no-verify`, `-n`, `git -c core.hooksPath`);
  - `git clean -f`;
  - whole-tree or forced staging (`.`, `-A`, `--all`, `-f`, `--force`);
  - root deletion;
  - `docker system prune`, `gh repo delete` and `gh repo archive`;
  - `kubectl`;
  - Python and pip;
  - every `Read` spelling of a `.env` file.

A deny rule refuses the command even when an agent or a prompt would approve it. A force push therefore
stays an owner action outside the agent permissions.

## Disk cleanup

`make clean-target` removes the worktree's `target/` directory. Agents use it instead of a bare
`rm -rf`, which Claude Code's built-in check flags whatever the rules say.

## Residual limits

- An allowed read can print a tracked secret through a patch (`git log -p`, `git show HEAD:<file>`). The
  repository keeps secrets out of git (`.env` is ignored), and `Read` of `.env` stays denied.
- A deny pattern matches command text only. A spelling the patterns do not list, or a command run inside
  a script, is not caught. The commit hook and CI (`make check-attribution`, `make scope-check`) remain
  the enforcement points.
