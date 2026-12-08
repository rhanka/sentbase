# feat: Lot 0.2 stage B step 6b — owner exceptions, operand re-pin, admission gate

## Objective
Close lot 0.2 stage B: record the three owner decisions as dated `EX-*.json` exceptions, re-pin the tenant
operands to PostgreSQL 18/19 `standard-trixie`, fix the first-party licence and the stale npm SBOM, resolve
rule RS, and wire the admission gate into `make check` and CI so the register is green through decisions.

## Scope / Guardrails
- Scope limited to the admission register, the tenant operand pins and the gate wiring.
- Make-only workflow; branch work in worktree `tmp/l02b6`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- No lab start (the conductor runs the CNPG lab later); no real kube context, no `.env`, no bucket.

## Owner decisions of 2026-12-08 (recorded in Track, verbatim answers)
- **Q1 — "A : exceptions 90 j (Recommandé)".** D-A licence rule unchanged; four `EX-*.json` files of 90
  days (J = 2026-12-08, expiry 2027-03-08, alert J+76 = 2027-02-22), each subject listed by full digest and
  exact `reasonsSha256`, `decidedBy: owner`. Track decision `01M9AP01X22R0Y2V6TH9Z9939S`.
- **Q2 — "A : chiffré côté client (Recommandé)".** Client-side encryption with the tenant key, single
  `sbenc1` container (already implemented in lot 1.0); `SBA1` withdrawn. Recorded, no code change expected.
  Track decision `01M9AP05M3FRDC536XETQNNM1X`.
- **Q3 — "A : 18 et 19, Debian 13 (Recommandé)".** The tenant operands become exactly
  `ghcr.io/cloudnative-pg/postgresql:18-standard-trixie` and `19-standard-trixie` (18 is the default, 19 is
  offered); the six 16/17 bookworm/bullseye/trixie operands leave the admitted release set.
  Track decision `01M9AP05RXGXGT8GJS9D43Q1VZ`.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `.track/**` — owner decisions recorded through the `track` CLI (append-only, single writer)
  - `admission/**`
  - `tools/admission/**`
  - `tests/admission/**`
  - `tools/cnpg-lab/versions.json`
  - `tools/cnpg-lab/render.ts`
  - `tools/cnpg-lab/admission.ts`
  - `tools/cnpg-lab/admission-lab.ts`
  - `tools/cnpg-lab/footprint-lab.ts`
  - `tools/cnpg-lab/move-fixtures.ts`
  - `tools/cnpg-lab/move-lab.ts`
  - `tools/cnpg-lab/pitr-lab.ts`
  - `tests/cnpg-lab/**`
  - `packages/sentbase-cloudnative/src/**`
  - `packages/sentbase-cloudnative/test/**`
  - `packages/sentbase-cloudnative/package.json`
  - `packages/sentbase-recovery/src/**`
  - `packages/sentbase-recovery/test/**`
  - `tools/image-receipt.mjs`
  - `tools/image-receipt.test.mjs`
  - `harness.profile.json`
  - `docs/security/ARCHIVE-PROTECTION.md`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - every Dockerfile
  - `package-lock.json`
  - `Cargo.toml`
  - `Cargo.lock`
  - `.githooks/**`
  - `LICENSE`
  - any `.env`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Makefile` — gate wiring (`make check`), see `BR02-EX1`
  - `.github/workflows/ci.yml` — gate wiring, see `BR02-EX2`
  - `admission/policy.json`, `admission/policy-source.json`, `admission/decisions/**` — see `BR02-EX3`
    (declared now; used only when a policy or decision file changes)

## Feedback Loop
- conductor/owner: `acknowledge` — three decisions answered 2026-12-08 and recorded in Track.
- subagent/agent: none.

## Exceptions
- **BR02-EX1 — `Makefile`.** Reason: §11 step 6b and §5.4 require `check-admission` in `make check`, the
  admission prerequisite on `image-receipt`/`verify-image-receipt`, and new targets §5 names. Impact: the
  global check pipeline gains one register gate; `image-receipt` refuses when the register does not pass.
  Rollback: revert the target and recipe hunks, one commit.
- **BR02-EX2 — `.github/workflows/ci.yml`.** Reason: §6 puts `check-admission-offline` in job `lint` and
  `check-admission` in job `test`. Impact: a PR that moves a pin fails until new evidence is committed.
  Rollback: revert the two `make` lines.
- **BR02-EX3 — `admission/policy.json`, `admission/policy-source.json`, `admission/decisions/**`.** Reason:
  Q1 writes four decision files; Q3 narrows `admittedTagPatterns` to the 18/19 `standard-trixie` operands.
  Impact: the register policy and its decisions change together, diff-reviewed. Rollback: revert the policy
  and decision hunks; verdicts and `REPORT.md` are regenerated.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/l02b6` and branch `feat/lot-0.2b-step6b`; disk free ≥ 50 GB.
  - [x] Declare `BR02-EX1`/`EX2`/`EX3`; record the three owner decisions in Track.
- [x] **Lot 1 — First-party licence and stale npm SBOM**
  - [x] `"license": "MIT"` in `packages/sentbase-cloudnative/package.json`.
  - [x] Regenerate `admission/sbom/npm.cdx.json` with `make sbom`.
- [x] **Lot 2 — Re-pin the tenant operands to 18/19 `standard-trixie`**
  - [x] Ledger, policy patterns, catalog/render defaults, contracts, tests and fixtures; default major 18.
  - [x] Report CNPG 1.30.2 PostgreSQL 19 support (verified/unverified) and PostGIS 18 availability.
- [x] **Lot 3 — Rescan and recompute**
  - [x] `make admission-scan` for the two new digests; `make admission-verdicts`.
- [x] **Lot 4 — Owner exceptions**
  - [x] Four `EX-*.json` per dossier §4 with the new digests; recompute verdicts.
- [x] **Lot 5 — Gate wiring and receipt**
  - [x] `check-admission`/`check-admission-offline` in `make check` and CI; receipt field; tests; rule RS.
- [ ] **Lot 6 — Final validation**
  - [ ] `make lint`, `make test`, `make vitest MAXWORKERS=2`, `make check-ts`, `make check-no-python`,
        `make scope-check`, `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`,
        `make check-admission-offline`, `make check-admission`, `make test-admission`.
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
