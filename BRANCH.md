# Docs: Land the lakehouse L0 contract, compiler input contract and macro-plan

## Objective
Land in the repository the design deliverables that follow owner decisions D1 D, D2 A, D3 D, D4 A (lakehouse
dossier r3): the L0 library contract signed by sentbase, sentropic and the Engram maintainer, the compiler input
contract, and the owner-facing macro-plan.

## Scope / Guardrails
- Scope limited to `spec/**`, `docs/plans/**` and this `BRANCH.md`.
- Make-only workflow; branch work in worktree `tmp/docs-lakehouse-contracts`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. Specs in English; the macro-plan is owner-facing and stays in French.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `spec/**`
  - `docs/plans/**`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - none
- **Exception process**:
  - Declare exception ID `BR04-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.

## Feedback Loop
- conductor/owner: `acknowledge` — L0 map v0 signed by the three parties on SHA-256
  `6441c6eb081fda9d41d308adb337c82f26ddacfebe357439a91ace4db44aa4a3` (2026-11-29/30); owner decisions Q1 A and Q2 B
  (2026-11-30) lift the sentropic reservations.

## Content and review trail
- `spec/L0-CAPABILITY-MAP.md`: byte-identical to the signed draft (SHA-256 above). Reviews: Muse Wonder (r3), Carbon (r4
  VALIDABLE); r5 changes only the L0-8 licence closure, aligned to D-A as amended 2026-11-29 (engram PR #584, 925e1bb9f).
- `spec/L0-SIGNATURES.md`: detached signatures, commitments and reservations of each party.
- `spec/SPEC_COMPILER_INPUT_CONTRACT.md`: r6 by Astra 6.2 after Muse (r1, r3, r5) and Carbon (r2, r4) reviews; Carbon r6
  VALIDABLE, 0 finding.
- `docs/plans/MACRO-PLAN-r3.fr.md`: validated by Muse Wonder (r3) as an execution basis.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Worktree `tmp/docs-lakehouse-contracts` from `main`; scope `spec/**`, `docs/plans/**`.
- [x] **Lot 1 — Land the documents**
  - [x] L0 map (signed bytes unchanged) and signatures.
  - [x] Compiler input contract r6.
  - [x] Macro-plan r3.
- [ ] **Lot N — Final validation**
  - [ ] `make check`
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
