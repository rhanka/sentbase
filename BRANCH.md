# Chore: TypeScript 7 (Dependabot PR #44) — boundary tests without the compiler API

## Objective
Land the `typescript` devDependency bump from 5.9.3 to 7.0.2 (Dependabot PR #44). TypeScript 7 is a native
port and no longer ships the JavaScript compiler API (`ts.createSourceFile`, `ts.isImportDeclaration`,
`ts.ModuleKind`, …), so the two `boundary.test.ts` suites are rewritten on top of a lexer that is already in
`package-lock.json` (`es-module-lexer` 2.3.2, MIT), keeping exactly the same guarantee.

## Scope / Guardrails
- Scope limited to the dependency files, the three package test suites that import `typescript`, and `BRANCH.md`.
- Make-only workflow; branch work in worktree `tmp/ts7` on branch `chore/typescript-7`.
- Dependency changes only through `make npm-install NPM_DEV=1 NPM_LIB="..."`; no hand-edited `package.json`.
- Commits via `make commit`; selective staging (`git add <explicit files>`); atomic commits; no AI/agent attribution.
- Zero Python. All new text in English. Tests with `MAXWORKERS=2`; `TMPDIR` inside `.h2a/tmp`.
- No push, no publish, no deploy, no `.env`/`~/.kube`/`~/.ssh` access.
- Dependency licences: `typescript` 7.0.2 is Apache-2.0 (its platform packages too), MIT-compatible per `rules/MASTER.md`.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `package.json`
  - `package-lock.json`
  - `tsconfig*.json`
  - `packages/*/tsconfig*.json`
  - `packages/sentbase-cloudnative/test/**`
  - `packages/sentbase-oauth-contract/test/**`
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
  - `.env*`
  - `rules/**`
  - `crates/**`
  - `packages/*/src/**`
  - `packages/*/package.json`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `tools/**` (only if a shared scanner module becomes necessary)
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Dependency Record
- `es-module-lexer` 2.3.2, MIT, already resolved in `package-lock.json` (transitive dev dependency of `vitest`).
  Used as the only specifier source in `boundary.test.ts`; no new package and no new version enters the lock.
- `typescript` 5.9.3 -> 7.0.2 (devDependency, Apache-2.0).

## Feedback Loop
- subagent/agent: none blocked.
- conductor/owner: the two consumers of the compiler API that are not boundary scanners
  (`packages/sentbase-cloudnative/test/cel.ts`, used by `gatekeeper.test.ts`, and
  `packages/sentbase-cloudnative/test/distribution.test.ts`, which typechecks a packed consumer with the
  compiler API) are rewritten in this branch as well: TypeScript 7 has no replacement API, so leaving them in
  place would keep `typescript` as a runtime test dependency and defeat the bump.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/ts7` on branch `chore/typescript-7` and install git hooks (`make hooks`).
  - [x] Write `BRANCH.md` with the scope boundaries above and verify `make scope-check`.
- [x] **Lot 1 — Boundary tests without the TypeScript compiler API**
  - [x] Rewrite `packages/sentbase-cloudnative/test/boundary.test.ts` on `es-module-lexer`.
  - [x] Rewrite `packages/sentbase-oauth-contract/test/boundary.test.ts` on the same scanner.
  - [x] Add negative tests proving every specifier form is detected (import, export-from, require,
        `import type`, import-equals, dynamic import, comments and strings that look like specifiers).
  - [x] Lot gate: `make vitest MAXWORKERS=2` on the two suites + `make check-ts`.
- [x] **Lot 2 — Remaining compiler-API test consumers**
  - [x] Replace the parse in `test/cel.ts` and the dist typecheck in `test/distribution.test.ts` with
        subprocess `tsc` invocations (no JavaScript API).
  - [x] Lot gate: `make vitest MAXWORKERS=2` + `make check-ts`.
- [x] **Lot 3 — TypeScript 7.0.2**
  - [x] `make npm-install NPM_DEV=1 NPM_LIB="typescript@7.0.2"`.
  - [x] Fix remaining type errors or removed tsconfig options (minimal, no behaviour change).
        None were needed: all five `tsc` projects and the full suite pass unmodified.
- [x] **Lot 4 — Final validation**
  - [x] `make check-ts`, `make vitest MAXWORKERS=2`, `make lint`, `make npm-audit`, `make check-no-python`,
        `make scope-check`, `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`,
        `make test-oauth-contract`, `make pack-oauth-contract`.
  - [x] Cross review (muse-ember-1.0, builder deepseek-4.1-flash): APPROVE with 3 P2 (template interpolations not scanned, single-quoted specifiers, non-quantity CEL comparisons), all fixed with tests in the review-fix commit. Conductor re-ran `make check-ts`, `make vitest MAXWORKERS=2` (1301 tests), `make lint`, `make test-oauth-contract` (24/24; two race tests fail only under host load above 20, they also pass on main at normal load).
  - [ ] Builder report out of tree; PR body = this `BRANCH.md`; owner sign-off; remove `BRANCH.md` before merge.
