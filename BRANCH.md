# feat: L0-3 OAuth stores conformance suite

## Objective
Deliver `packages/sentbase-oauth-contract` (published name `@sentropic/sentbase-oauth-contract`) as
specified by `DESIGN-L0-3-CONFORMANCE.r2.md` §2–§8: a zero-dependency MIT leaf package that exports
`./ports`, `./conformance` and `./receipt`, so both hosts (sentropic API and sentbase gateway) can run
one conformance entry point and seal a receipt. The package never imports the library under test.

## Scope / Guardrails
- Scope limited to a new workspace package, the `Makefile`/CI targets that run it, and the root
  `package.json` scripts those targets call.
- No `dependencies` and no `peerDependencies` in the new package; no new devDependency (`pg`,
  `@types/pg`, `vitest`, `typescript` are already at the root). `src/` imports `node:` builtins only.
- Make-only workflow; branch work in worktree `tmp/l03-build`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- Design gates: G1 (map bytes reconciled + Q1 answered) and G2 (Q2/Q3 answered) are **not recorded**
  for this build. Per §10 the package therefore carries version `0.1.0-pre.N`, `policy.json` holds the
  recommended Q2 values, and every receipt is `prerelease-suite` inadmissible.
- Out of scope: the stores library, the auth-hono minor, DS6, the sentbase gateway host directory
  (`tests/l0-3-host/`, lot 1.3), DPoP replay, PL-1/PL-2 ports, any backup/restore/cluster operation.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `packages/sentbase-oauth-contract/**`
  - `package.json` (root scripts only: `check:ts`, `test`, new conformance targets)
  - `package-lock.json` (the new workspace's link entries only; `npm ci` refuses to run without them)
  - `docs/**` (licence and CI notes written by the build)
- **Forbidden Paths (must not change in this branch)**:
  - `crates/**`, `Cargo.toml`, `Cargo.lock`, `rust-toolchain.toml`
  - `.githooks/**`, `LICENSE`, `tools/check-attribution.sh`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Makefile`
  - `.github/workflows/**`
- **Exception process**:
  - Declare exception ID `BR13-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop

### BR13-EX1 — `Makefile`
- Reason: §8 of the design puts every gate behind `make`, and the package needs `test-oauth-contract`
  and `pack-oauth-contract` targets; a missing target must be added to the `Makefile` under a declared
  exception, never bypassed (rules/MASTER.md, Make-Only).
- Impact: additive targets only (`check-ts` is extended to type-check the new package through the root
  `check:ts` script, not by rewriting existing recipes). No existing recipe changes semantics.
- Addition (Lot B/D): `test-oauth-contract` starts a disposable digest-pinned `postgres:16-alpine`
  container (reusing the pin from `tools/cnpg-lab/versions.json`, PostgreSQL License, CI-only) when
  `L03_PG_URL` is unset, or targets `L03_PG_URL` when supplied, and runs `test-pg/` with
  `vitest.pg.config.ts` (`--maxWorkers=2`, no file parallelism). `pack-oauth-contract` packs and
  validates the tarball in an empty consumer directory.
- Rollback: delete the added `.PHONY` targets and their recipes; no other file depends on them.

### BR13-EX2 — `.github/workflows/ci.yml`
- Reason: §8 requires two new CI jobs (`test-oauth-contract`, `pack-oauth-contract`); CI is a
  default-forbidden path and cannot be exercised from the branch otherwise.
- Impact: two new jobs, no change to existing jobs' steps other than calling the new make targets.
- Rollback: delete the two jobs; `make check` remains runnable locally through the same targets.

- subagent/agent: `unverified` — `test-oauth-contract` starts a disposable digest-pinned
  `postgres:16-alpine` container (reusing the pin from `tools/cnpg-lab/versions.json`, PostgreSQL
  License, CI-only) when `L03_PG_URL` is unset, or targets `L03_PG_URL` when supplied; its lot 0.2
  licence verdict stays `unverified` until lot 0.2 records it.
- subagent/agent: `waiver` — earlier Lot A–D commits in this branch exceeded the 150-line soft cap
  in `rules/MASTER.md`; history is preserved without rewrite, pending conductor sign-off.
- subagent/agent: `attention` — gates G1 and G2 are open (§10). The package ships as `0.1.0-pre.1`.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/l03-build` on branch `feat/l0-3-oauth-conformance`.
  - [x] Declare `BR13-EX1` (Makefile) and `BR13-EX2` (CI).
- [x] **Lot A — Package skeleton, ports, JCS, receipt**
  - [x] `package.json`, `tsconfig.json`, `pack.mjs`, `src/ports/*` (per domain), `src/support/jcs.ts`
  - [x] `src/receipt/index.ts` (`buildReceipt`, `verifyReceiptV1`, `verifyReceiptPairV1`)
  - [x] `fixtures/v1/{vectors,policy}.json` + provisional `DIGEST`
  - [x] Unit tests: JCS vectors, fixture digest, receipt verifiers (self-pair refused), pack boundary
  - [x] `pg.Pool` → `SqlPort` compile-only assignability assertion
  - [x] Lot gate: `make check-ts` + `make vitest`
- [x] **Lot B — Instruments, run(), cases C1/C2/C7/C8**
  - [x] `instrumentSql`, `instrumentKek`, `scan.ts`, `keyforms.ts`, `catalog.ts`, `barrier.ts`
  - [x] `run.ts` preflight, ordering, per-check timeout, seal
  - [x] Cases C1, C2, C7, C8; model subject for them
  - [x] Lot gate: `make test-oauth-contract` on those steps
- [x] **Lot C — Remaining cases and route probes**
  - [x] C3, C4, C5, C6, C9, C10; `route-probes.ts`; model subject completed; model token function
  - [x] Lot gate: full run all-pass on the model
- [x] **Lot D — Kill matrix, drill, pack, CI**
  - [x] `test-pg/mutants.ts` + kill-matrix harness with declared `coupled`
  - [x] `verifyRestoredCopyRecoveryV1` against a read-only model session
  - [x] `make pack-oauth-contract`, CI jobs, PostgreSQL test image licence entry
  - [x] Lot gate: kill matrix holds; tarball checks green; `make check`
- [ ] **Lot N — Final validation**
  - [x] `make lint`, `make test`, `make check-no-python`, `make scope-check`,
        `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`
  - [ ] PR body = this `BRANCH.md`. Owner sign-off; remove `BRANCH.md` in the last commit before merge.
