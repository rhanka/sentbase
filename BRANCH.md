# Chore: Remove loopback admin port declarations

## Objective
- Remove deployment metadata for the loopback-only admin listener and document numeric pod port-forwarding.

## Scope / Guardrails
- Use Make targets in the `tmp/adm02` worktree.
- Stage specific files and commit via `make commit` with the attribution hook.
- Use zero Python. Write all new text in English.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `deploy/k8s/**`
  - `docs/notes/admin-listener-2026-12-14.md`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `**` outside the Allowed Paths above.
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - None.
- **Exception process**:
  - Declare exceptions in the Feedback Loop before editing sensitive paths. Include reason, impact, and rollback.

## Feedback Loop
- Conductor decision (2026-12-14): `Dockerfile.alpine` is left unchanged. Its `EXPOSE 7300` is advisory metadata
  only, and editing the file would change the digest bound by admission decision `EX-20261208-01`, which needs a
  new owner decision. Removing 7300 from `EXPOSE` is deferred to the next change that touches that Dockerfile.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline and scope**
  - [x] Confirm `tmp/adm02` and pass `harness check branch`.
  - [x] Audit deployment files, operator manifests, and manifest tests for admin port references.
  - [x] Decide to leave `Dockerfile.alpine` unchanged (admission digest binding).
- [ ] **Lot 1 — Remove admin port declarations**
  - [x] Remove port 7300 from the StatefulSet.
  - [x] Document completion and keep bearer-token authentication open for remote access.
  - [x] Pass `make check-manifests` and `make lint`.
  - [x] Run `make test`. The Raft snapshot test timed out on the standalone run. The full Rust suite passed within `make check`.
  - [ ] Pass `make check` with `Dockerfile.alpine` unchanged.
  - [x] Pass `make scope-check` and `make check-no-python`.
