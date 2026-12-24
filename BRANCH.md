# Feature: stagepgw P2 follow-ups (symlink tests, checker assertion, doc debt)

## Scope / Guardrails

- Make-only workflow; branch work in worktree `tmp/p2follow` on branch
  `feat/stagepgw-p2-followups`. Commits via `make commit`; `make scope-check`
  before committing (use `SCOPE_RANGE=origin/main...HEAD` — local `main` is
  stale on this machine). No AI/agent attribution (hook + CI).
- Zero Python. Targeted host tests only, one heavy trial at a time, low
  priority (`nice`). No container build, no full-suite run in this lot
  (conductor builds on kiri only if the review asks for it).
- No merge of the resulting PR without an explicit owner GO (via swarm).
- Branch updates: never a merge commit in this branch. After first push,
  never rewrite history; open a fresh PR instead.

## Branch Scope Boundaries (MANDATORY)

- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-node/tests/stage_files_cli.rs`
  - `crates/opendb-node/src/stage.rs` (only if a test proves the symlink
    semantics wrong; report first in the lot report)
  - `tools/check-manifests.ts`
  - `tests/cluster/manifests.test.ts`
  - `docs/specs/2026-12-22-raft-enable-11k-design.md`
  - `deploy/k8s/README.md`
- **Forbidden Paths**:
  - `crates/opendb-consensus/**`
  - `crates/opendb-operator/**`
  - `admission/**`
  - `.github/**`
  - `Makefile`

## Plan

- [x] P2-1: pin the `stage files` destination symlink semantics in CLI tests
- [x] P2-2: refuse `command` on the opendb-node container in the manifest checker
- [x] P2-3a: describe the shell-less peer-TLS stager in the 11k design
- [x] P2-3b: look for the removed stager variables in the in-scope docs (none found; only the lab script and its test use them)
