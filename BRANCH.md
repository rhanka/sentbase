# docs: Migrate superpowers docs and handover into harness layout (ODB-GOV-15)

## Objective
Move `docs/superpowers/*` and `handover.md` to the harness layout (specs and
roadmaps under `docs/`, plans under `plan/`, the dated audit and handover kept
as dated docs under `docs/`), verify every cited commit SHA against this
repository, update inbound path references, and guard relative markdown links
under `docs/` and `plan/` with a vitest test.

## Scope / Guardrails
- Scope limited to the moved documents, their inbound references, the new
  link guard test, and this file.
- Make-only workflow; branch work in worktree `tmp/docsmig`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- Mentions of `tools/pgbench-runner.sh` are not touched (another lane ports it).
- `.track/` is never touched.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `handover.md`
  - `docs/superpowers/**`
  - `docs/specs/**`
  - `docs/roadmap/**`
  - `docs/audits/**`
  - `docs/handover-2026-06-15.md`
  - `docs/studies/cloudnative-boundary-and-packages-2026-11.md`
  - `plan/**`
  - `tests/tools/**`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `package.json`
  - `package-lock.json`
  - `tools/**`
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline and constraints**
  - [x] Confirm worktree `tmp/docsmig` on branch `docs/harness-docs-migration` and read `rules/MASTER.md`, `harness.profile.json`, `plan/` and `docs/` layout.
  - [x] Confirm scope boundaries; no `BRxx-EXn` exception needed.
- [x] **Lot 1 — Migrate documents to harness locations**
  - [x] Move `docs/superpowers/specs/*.md` to `docs/specs/`.
  - [x] Move `docs/superpowers/roadmaps/*.md` to `docs/roadmap/`.
  - [x] Move `docs/superpowers/plans/*.md` to `plan/`.
  - [x] Move `docs/superpowers/audits/*.md` to `docs/audits/` (dated audit kept as a dated doc).
  - [x] Move `handover.md` to `docs/handover-2026-06-15.md`.
  - [x] Record the rename list for the conductor in `.h2a/REPORT.md`.
- [x] **Lot 2 — Verify SHAs and update inbound references**
  - [x] Check every cited commit SHA in the moved documents with `git cat-file -e`; replace by subject or mark `unverified (opendb SHA)` when missing. All cited SHAs exist in this repository, so none needed replacement.
  - [x] Update every inbound path reference to the old locations (repository grep, excluding `.track/`).
  - [x] Fix the one pre-existing broken relative link under `docs/` (outside-repository target in `docs/studies/cloudnative-boundary-and-packages-2026-11.md`).
- [x] **Lot 3 — Markdown link guard**
  - [x] Add `tests/tools/markdown-links.test.ts` failing on broken relative markdown links under `docs/` and `plan/`.
- [x] **Lot 4 — Final validation**
  - [x] `make lint`
  - [x] `make check-ts`
  - [x] `make vitest MAXWORKERS=2`
  - [x] `make check-no-python`
  - [x] `make scope-check`
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
