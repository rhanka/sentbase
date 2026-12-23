# Feature: opendb-node stage subcommand (shell-less staging for base/cc)

## Objective

Implement option (a) of `docs/specs/2026-12-22-node-image-cc-stager-design.md`
(design lane `sentbase-nodemig-design`, 2026-12-22): a `stage` subcommand in
`opendb-node` that performs the file staging the StatefulSet init container
`pgwire-verifier` currently does with `/bin/sh` + `install -m 0400`, so the
node image can later move to `ghcr.io/rhanka/base/cc` (no shell, no
`install`). This lot is code + unit tests only: no image build, no manifest
switch-over (a later lot changes `deploy/k8s/**` once containers are allowed
again and cluster evidence exists).

## Scope / Guardrails

- Make-only workflow; branch work in worktree `tmp/stagecmd` on branch
  `feat/node-stage-subcommand`. Commits via `make commit`; `make scope-check`
  before committing (use `SCOPE_RANGE=origin/main...HEAD` — local `main` is
  stale on this machine). No AI/agent attribution (hook + CI).
- Zero Python. No container, image build, or full-suite run in this lot
  (swarm freeze during the Pages switch); targeted unit tests on the host
  toolchain only, if available without Docker.
- No merge of the resulting PR without an explicit owner GO.

## Branch Scope Boundaries (MANDATORY)

- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `docs/specs/2026-12-22-raft-enable-11k-design.md`
- **Forbidden Paths**:
  - `deploy/**`
  - `tools/**`
  - `tests/**`
  - `admission/**`
  - `.github/**`
  - `Makefile`
  - `crates/opendb-consensus/**`
  - `crates/opendb-operator/**`
