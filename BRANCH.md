# Feat: D-A admission register (SBOM, verdicts, image inventory, archive protection)

## Objective
Build the committed admission register of lot 0.2 per `DESIGN-LOT-0.2.r2.md`: one of three
verdicts (`conforming`, `exception-received`, `blocked`) for every component, image digest, URL
artifact and Dockerfile, with a licence policy (D-A), a byte-reproducible SBOM, per-digest image
evidence, an inventored pin set, and the archive-protection comparison the tenant uses.

## Scope / Guardrails
- Scope limited to the admission register: policy, SBOM, image evidence, verdicts, checks, probe.
- Make-only workflow; branch work in worktree `tmp/lot02-build`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English. No new dependency; `package.json` is read-only input.
- No cluster command, no real bucket, no image pushed or published.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `admission/**`
  - `tools/admission/**`
  - `tests/admission/**`
  - `tools/cnpg-lab/tar.ts`
  - `tools/image-receipt.mjs`
  - `tools/image-receipt.test.mjs`
  - `harness.profile.json`
  - `docs/security/ARCHIVE-PROTECTION.md`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `tools/cnpg-lab/versions.json`
  - `tests/cnpg-lab/**`
  - `Dockerfile*`
  - `deploy/docker/**`
  - `package.json`
  - `package-lock.json`
  - `Cargo.toml`
  - `.env*`
  - `LICENSE`
  - `rules/**`
  - `.githooks/**`
  - `crates/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Makefile` — EX1
  - `.github/workflows/ci.yml` — EX2
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- `BR02-EX1` — **`Makefile`** (design §5, §11). Reason: the new tools need Make targets
  (`sbom`, `sbom-licence-overlay`, `admission-scan`, `admission-verdicts`,
  `check-admission`, `check-admission-offline`, `test-admission`, `protection-probe`), the
  `image-receipt`/`verify-image-receipt` prerequisites, and `check-admission` in `make check`
  (design §6, step 6b). Impact: additive targets only; no existing target's command changes
  except the two image-receipt prerequisites and the `check` dependency list. Rollback:
  `git revert` the Makefile commit; no register file depends on the target existing.
- `BR02-EX2` — **`.github/workflows/ci.yml`** (design §6, §11 step 6b). Reason: append
  `check-admission-offline` to job `lint` and `check-admission` to job `test` once the evidence,
  verdicts and owner decisions are committed. Impact: two job command lines gain one target each.
  Rollback: `git revert`; the register stays valid without CI wiring.
- subagent/agent: none blocked.
- conductor/owner: `clarification` — Q1–Q3 of design §10 are unanswered; step 6a hands them over
  and step 6b waits for the recorded answers before any `EX-*.json` is written.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/lot02-build`, branch `feat/lot-0.2-sbom-verdicts`.
  - [x] Confirm scope boundaries and declare `BR02-EX1`, `BR02-EX2`.
- [x] **Lot 1 — Licence policy and SPDX evaluator**
  - [x] `tools/admission/spdx.ts`, `admission/policy.json`, `admission/policy-source.json`; test 1.
- [x] **Lot 2 — SBOM**
  - [x] `tools/admission/sbom.ts`, `make sbom`, `make sbom-licence-overlay`, reviewed
        `admission/npm-licences.json`, generated `admission/sbom/*.cdx.json`; test 5.
- [x] **Lot 3 — Image inventory and scanner**
  - [x] Visitor argument in `tools/cnpg-lab/tar.ts` (`tests/cnpg-lab` untouched and green);
        `tools/admission/image-inventory.ts`, `scan.ts`, `scan.sh`, `make admission-scan`; test 4.
- [x] **Lot 4 — Verdicts**
  - [x] `admission/components.json`, `tools/admission/verdicts.ts` with decision validation;
        tests 2, 3, 7, 10.
- [x] **Lot 5 — Checks**
  - [x] `tools/admission/check.ts`, `make check-admission`, `make check-admission-offline`,
        `make test-admission` as standalone targets; tests 6, 9.
- [ ] **Lot 6a — Evidence and first verdicts**
  - [ ] `make admission-scan` over the 42 pins, evidence committed in batches of at most 15 files,
        `make admission-verdicts`, `verdicts.json` and `REPORT.md` committed as computed.
  - [ ] Hand the `blocked` list, `reasonsSha256` per digest and Q1–Q3 to the conductor.
- [ ] **Lot 6b — Owner decisions and gating**
  - [ ] After the answers are recorded with `track`: commit `admission/decisions/EX-*.json`,
        rerun `make admission-verdicts`, wire `check-admission-offline` into job `lint`,
        `check-admission` into job `test` and into `make check` (`BR02-EX1`, `BR02-EX2`).
- [x] **Lot 7 — Archive protection**
  - [x] `admission/protection/providers.json` re-sourced per cell,
        `docs/security/ARCHIVE-PROTECTION.md`, `tools/admission/protection-probe.ts`,
        `make protection-probe`; test 8.
- [ ] **Lot 8 — Image receipt and profile** (deferred to stage B with lot 6b: binding the receipt to the gate before the evidence and decisions are committed fails every image build; patch kept out of tree)
  - [ ] `tools/image-receipt.mjs` admission block, `tools/image-receipt.test.mjs`; test 11;
        `harness.profile.json` forbidden paths for `admission/decisions/**`,
        `admission/policy.json`, `admission/policy-source.json`.
- [ ] **Lot 9 — Final validation**
  - [ ] `make lint`, `make test`, `make check-no-python`, `make scope-check`,
        `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`, `make check`.
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
