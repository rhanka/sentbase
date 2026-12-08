# Feat: Lot 0.2 stage B (step 6a) — scanner fix, full admission evidence and initial verdicts

## Objective
Complete lot 0.2 stage B, step 6a of `DESIGN-LOT-0.2.r2.md` (§11): fix the fail-closed scanner crash
on oversized buffered tar entries, run `make admission-scan` across all pinned images and URL
artifacts, compute `admission/verdicts.json` and `admission/REPORT.md` without writing any owner
decisions (`EX-*.json`), and hand over the blocked component list and open questions Q1–Q3 for step 6b.

## Scope / Guardrails
- Scope limited to the scanner fix, its tests, generated evidence, computed verdicts/report, and `BRANCH.md`.
- Make-only workflow; branch work in worktree `tmp/lot02b` on branch `feat/lot-0.2b-admission-evidence`.
- Commits via `make commit`; selective staging (`git add <explicit files>`); atomic commits (<= 15 files per evidence batch); no AI/agent attribution (hook + CI).
- Zero Python. All new text in English. No new dependency.
- No cluster command, no push/deploy/publish, no `.env`/`~/.kube`/`~/.ssh` access, `TMPDIR` inside `.h2a/tmp`.
- Machine constraints: at most 2 vitest workers; pull one Docker image at a time and remove after scan (never `KEEP=1`).
- No `admission/decisions/EX-*.json` written in step 6a.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `tools/admission/**`
  - `tools/cnpg-lab/tar.ts`
  - `tests/admission/**`
  - `admission/evidence/**`
  - `admission/verdicts.json`
  - `admission/REPORT.md`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `docker-compose*.yml`
  - `Dockerfile*`
  - `Cargo.toml`
  - `rust-toolchain.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `tools/check-attribution.sh`
  - `LICENSE`
  - `admission/policy.json`
  - `admission/policy-source.json`
  - `admission/decisions/**`
  - `tools/cnpg-lab/versions.json`
  - `tests/cnpg-lab/**`
  - `package.json`
  - `package-lock.json`
  - `.env*`
  - `rules/**`
  - `crates/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `admission/policy.json`
  - `admission/policy-source.json`
  - `admission/decisions/**`
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: none blocked.
- conductor/owner: Q1–Q3 of `DESIGN-LOT-0.2.r2.md` §10 remain open; step 6a produces the evidence, computed verdicts/report, and blocked-component handoff before any `EX-*.json` is created in step 6b.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/lot02b` on branch `feat/lot-0.2b-admission-evidence` and install git hooks (`make hooks`).
  - [x] Write `BRANCH.md` with step 6a scope boundaries and verify `make scope-check`.
- [x] **Lot 1 — Fix scanner crash on oversized buffered tar entry (tests first)**
  - [x] Reproduce and identify the exact entry (image, path, size) causing `Oversized tar entry for the visitor` on the 7th pin (`docker.io/postgis/postgis@sha256:44126d87...`).
  - [x] Implement the justified cap and fail-closed oversized-entry reporting without crashing the scan or silently skipping.
  - [x] Add regression tests in `tests/admission/` and verify `make test-admission MAXWORKERS=2` and `make check-ts`.
- [x] **Lot 2 — Full admission scan and evidence commits**
  - [x] Run `make admission-scan` over all pinned images and URL artifacts (sequential pulls, no `KEEP=1`).
  - [x] Commit `admission/evidence/**` in atomic batches of at most 15 files.
- [x] **Lot 3 — Verdicts, report, and blocked-component handoff**
  - [x] Run `make admission-verdicts` and commit `admission/verdicts.json` and `admission/REPORT.md`.
  - [x] Write blocked components and open questions Q1–Q3 to `LOT02B-blocked.md` (out of tree).
- [x] **Lot 4 — Verification gates & builder report**
  - [x] Run `make lint`, `make vitest` (<= 2 workers), `make check-ts`, `make check-no-python`, `make scope-check`, `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`, and record `make check-admission-offline`.
  - [x] Write `BUILD-LOT02B-report.md` (out of tree).
- [ ] **Cross review fixes (REVIEW-MUSE-PR55)**
  - [ ] P1-1 oversized-database skip contract plus real >32 MiB tests at both levels.
  - [ ] P1-2 required oversizedEntries plus missing-field drift test (no rescan).
  - [ ] P2-1 explicit maxBufferBytes respected for databases.
  - [ ] P2-2 truncated flag emitted, validated, and asserted.
  - [ ] P2-3 PAX size Infinity rejected fail-closed.
  - [ ] P2-4 aggregate buffered-bytes budget degrades to oversizedEntries.
  - [ ] P2-5 two-pin scan.sh test proves image-loop stdin isolation.
  - [ ] P2-6 tar entry paths canonicalized via posix.normalize.
