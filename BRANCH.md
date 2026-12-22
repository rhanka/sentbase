# Feature: Minimal base images migration (deploy Dockerfiles)

## Objective

Migrate the remaining product Dockerfiles in sentbase from upstream base
images to the pinned internal bases `ghcr.io/rhanka/base/<image>@sha256:<digest>`
(digests from `current` in `rollout.json` of rhanka/base-images), following the
pattern already applied to the toolchain (`tools/Dockerfile.pins` →
`ghcr.io/rhanka/base/node-dev@sha256:11975b72...`). Owner objective given
2026-12-22 via swarm: finish the image migration left after the toolchain.

Targets:

- `deploy/docker/Dockerfile.node` — `FROM debian:trixie-slim` (unpinned) +
  live `apt-get install ca-certificates`. Expected base: `cc` (glibc track).
- `deploy/docker/Dockerfile.operator` — same `debian:trixie-slim` shape.
  Expected base: `cc` (glibc track).
- `Dockerfile.alpine` — `FROM alpine:3.24@sha256:f59abe65...` (musl runtime).
  Migrate ONLY if an equivalent musl base exists in the rollout
  (`/home/antoinefa/src/base-images/rollout.json` / `images.json`); otherwise
  leave unchanged and document why in the PR and the report.

No live package resolution at image build time: certificates come from the
base image. Existing checks must pass (`tools/check-image-inputs.test.mjs`,
admission checks). If a new digest is rejected by admission, report the exact
error; do not fabricate admission evidence.

Verification: build each migrated image on the kiri docker context, one at a
time, inside the fleet lock, and smoke-test the result (binary responds).
No heavy build between 17:00 and 19:30 America/Toronto. Local disk rule:
launch no local build under 55G free (`df -BG /`).

## Scope / Guardrails

- Make-only workflow; branch work in worktree `tmp/baseimg` on branch
  `feat/base-images-migrate`. Commits via `make commit`; `make scope-check`
  before committing. No AI/agent attribution (hook + CI).
- Zero Python anywhere. No `--force`, no cherry-pick (rebase only, if needed).
- Secrets by variable name only. Never Chrome 9222.
- Image builds only through docker context `kiri`, inside
  `flock /home/antoinefa/src/sentbase/tmp/rust-build.lock` with the fleet
  lock, one image build at a time. Nothing under OS `/tmp`.
- Open the PR with `gh`; do not merge. No `BRANCH.md` removal in this lot.
- Write the builder report to `.h2a/BASEIMG-REPORT.md` in the worktree.

## Branch Scope Boundaries (MANDATORY)

- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `deploy/docker/Dockerfile.node`
  - `deploy/docker/Dockerfile.operator`
  - `Dockerfile.alpine` (only if a musl base equivalent exists in the rollout)
  - `Makefile` (only if a build target/context must be adjusted for the new base)
  - `.h2a/BASEIMG-REPORT.md`
- **Forbidden Paths (must not change in this branch)**:
  - `admission/**`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
  - `tools/check-attribution.sh`
  - `Cargo.toml`
  - `Cargo.lock`
  - `rust-toolchain.toml`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Makefile`
  - `Dockerfile.alpine`
