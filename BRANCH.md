# Feature: shell-less pgwire verifier staging + Dockerfile.node on base/node

## Scope / Guardrails

- Make-only workflow; branch work in worktree `tmp/stagepgw` on branch
  `feat/stage-pgwire-verifier`. Commits via `make commit`; `make scope-check`
  before committing (use `SCOPE_RANGE=origin/main...HEAD` — local `main` is
  stale on this machine). No AI/agent attribution (hook + CI).
- Zero Python. Host targeted cargo tests only; no container build, no
  full-suite run in this lot (conductor builds on kiri after review).
- No merge of the resulting PR without an explicit owner GO (via swarm).
- Branch updates: never a merge commit in this branch. If main moves,
  rebase locally before any further push is needed only pre-first-push;
  after first push, open a fresh PR instead of rewriting history.

## Branch Scope Boundaries (MANDATORY)

- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-node/**`
  - `deploy/docker/Dockerfile.node`
  - `deploy/k8s/base/statefulset.yaml`
  - `deploy/k8s/README.md`
  - `tools/check-manifests.ts`
  - `tests/cluster/manifests.test.ts`
  - `admission/verdicts.json`
  - `admission/REPORT.md`
- **Forbidden Paths**:
  - `crates/opendb-consensus/**`
  - `crates/opendb-operator/**`
  - `.github/**`
  - `Makefile`
