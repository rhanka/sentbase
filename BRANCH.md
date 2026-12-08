# Chore: dependency wave 2 in one PR

## Objective
Replace the open Dependabot PRs #40–#48 with one reviewed PR (owner rule of 2026-11-29: one PR for all
dependency updates). Patch and minor bumps land here; each major bump lands only if every gate passes,
otherwise it is reported with the failure and its Dependabot PR stays open.

## Scope / Guardrails
- Lockfiles and manifest version ranges only; no source change unless a major bump needs one.
- Every new version keeps an MIT-compatible permissive licence (recorded below).

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `Cargo.lock`
  - `package.json`
  - `package-lock.json`
  - `packages/sentbase-cloudnative/package.json`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Cargo.toml`, `crates/**` (openraft 0.10 major bump only)
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- No exception declared yet.

## Licences of the bumped versions
- anyhow 1.0.105, thiserror 2.0.21: MIT OR Apache-2.0. bytes 1.12.2: MIT. crc32fast 1.5.6: MIT OR Apache-2.0. serde_json 1.0.157: MIT OR Apache-2.0.
- pg / @types/pg 8.23.1: MIT. yaml 2.9.1: ISC. drizzle-orm 0.45.4: Apache-2.0.

## Plan / Todo (lot-based)
- [x] **Lot 1 — Cargo patch bumps** (#41 bytes, #45 anyhow, #46 crc32fast, #47 thiserror) plus serde_json 1.0.154 → 1.0.157 for RUSTSEC-2026-0649 and RUSTSEC-2026-0650 (published 2026-12-06): `Cargo.lock` only; `make lint`, `make test`, `make cargo-audit` PASS (remaining entries are unmaintained/unsound/yanked warnings, unchanged).
- [x] **Lot 2 — npm minor bumps** (#40 pg + @types/pg, #42 yaml, #48 drizzle-orm) through `make npm-install` (exact pins at the root, `^2.9.1` in the cloudnative workspace): `make check-ts`, `make npm-audit` (0 vulnerabilities), `make test-oauth-contract` (24/24) PASS; `tests/parity/sql-smoke.test.ts` fails only when two suites run in parallel on this host and passes alone, also without these bumps.
- [x] **Lot 3 — Major bumps, each only if all gates pass**: both excluded, their Dependabot PRs stay open.
  - #44 typescript 5.9 → 7.0: `make check-ts` fails, TypeScript 7 no longer ships the JavaScript compiler API that `packages/sentbase-cloudnative/test/boundary.test.ts` uses (`ts.createSourceFile`, `ts.isImportDeclaration`, …). Needs a rewrite of that boundary test first.
  - #43 openraft 0.9 → 0.10: breaking API across `crates/opendb-consensus` (engine work, `Cargo.toml` forbidden here); belongs to an engine lot.
- [x] **Lot N — Final validation**: `make lint`, `make test`, `make vitest` (75 files, 1274 tests), `make check-ts`, `make check-no-python`, `make scope-check`, `make check-attribution` PASS. Replaced Dependabot PRs: #40, #41, #42, #45, #46, #47, #48.
