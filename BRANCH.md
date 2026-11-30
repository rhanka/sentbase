# Fix: dependency and security updates

## Objective
Dependency and security updates: replace vulnerable `@hono/node-server` 2.0.2 with 2.1.11 and `hono` 4.12.25 with
4.13.23, clear every `npm audit` finding of the locked graph, add a path-handling regression test, and fold all open
Dependabot updates across npm, Cargo, Docker and GitHub Actions into this single branch.

## Scope / Guardrails
- Based on `main` after PR #1 (harness) merged as df9c035.
- Dependency manifests/lockfiles, toolchain/runtime Docker pins, CI action pins, one regression test and make targets
  for dependency updates change. No engine change.
- Make-only; worktree `tmp/fix-hono-node-server-ghsa`. Zero Python. English.
- Request origin: s-conductor security notice (2026-11-07) and owner consolidation decision (2026-11-29).

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `.h2a-lane.json`
  - `package.json`
  - `package-lock.json`
  - `tests/security/**`
  - `Cargo.toml`
  - `Cargo.lock`
  - `tools/Dockerfile.pins`
  - `Dockerfile.alpine`
  - `.github/workflows/**`
- **Forbidden Paths (must not change in this branch)**:
  - `crates/**`
  - `rust-toolchain.toml`
  - `.githooks/**`
  - `tools/check-attribution.sh`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Makefile` (BR02-EX1, BR02-EX2)
  - `Cargo.toml` (BR02-EX3)
  - `Dockerfile.alpine` (BR02-EX4)
  - `.github/workflows/**` (BR02-EX5)
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.

## Feedback Loop
- `BR02-EX1` Makefile: add `npm-install` (NPM_LIB, NPM_DEV, pinned toolchain, `--save-exact`) and `npm-audit`
  (`--audit-level=high`) so dependency bumps and their audit go through make. Impact: two new targets. Rollback: revert.
- `BR02-EX2` Makefile: add `cargo-update` (`CRATES`, pinned toolchain) so Cargo lockfile updates run in Docker via make.
  Impact: one new target. Rollback: revert.
- `BR02-EX3` `Cargo.toml` / `Cargo.lock`: allow Cargo dependency updates and evaluation of major `schemars` 0.8.22 →
  1.2.1 (PR #21). Impact: workspace dependency manifest and lockfile. Rollback: revert to `0.8`.
- `deferred` `schemars` 0.8.22 → 1.2.1 (Dependabot PR #21): `make build` fails on `opendb-operator` with
  `error[E0433]: cannot find gen in schemars` at `crates/opendb-operator/src/crd.rs:30:10` inside the `CustomResource`
  derive macro from `kube-derive v1.1.0` (`kube v1.1.0` / `k8s-openapi v0.25.0` require `schemars 0.8`'s
  `schemars::gen` module, removed in `schemars 1.x`). Kept on `schemars 0.8.22` until `kube` upgrades to `schemars 1`.
- `BR02-EX4` `Dockerfile.alpine` / `tools/Dockerfile.pins`: update toolchain digests (`rust:bookworm`, `rust:alpine`,
  `node:26-bookworm`, PR #11, #12) and runtime base `alpine:3.20` → `alpine:3.24` pinned by digest with preinstalled
  `ca-certificates-bundle` version verification (PR #10). Impact: toolchain and runtime base images. Rollback: revert.
- `BR02-EX5` `.github/workflows/**`: bump `actions/checkout` from 6.1.0 to 7.0.1 (PR #15) and
  `actions/upload-artifact` from 4.6.2 to 7.0.2 (PR #17), pinned by full SHA. Impact: CI workflow action pins.
  Rollback: revert action SHAs.
- Advisory register for `@hono/node-server` 2.0.2, all fixed by 2.1.6:
  - Repository advisories (honojs/node-server, published 2026-11-02, not yet in the global database: read with
    `gh api /repos/honojs/node-server/security-advisories`; `/advisories/<id>` returns 404):
    GHSA-jpvv-r467-5p4w (backslash parsed as a path separator, bypassing path-based access control at a reverse
    proxy; >= 2.0.0 < 2.1.6, < 1.19.18), GHSA-7v5p-43qr-wch5 (WebSocket upgrade request-target starting with `//`
    replaces the host in `c.req.url`, bypassing `Origin` checks; >= 2.0.0 < 2.1.6), GHSA-qv5m-9pm6-hqp3 (unhandled
    `ECONNRESET` during an async WebSocket upgrade crashes the process; >= 2.0.0 < 2.1.6).
  - Global advisories (`gh api '/advisories?affects=@hono/node-server&ecosystem=npm'`): GHSA-rmxm-3fg6-px4f
    (serveStatic second decode, fixed 2.1.3), GHSA-9mqv-5hh9-4cgg (aborted WebSocket handshake memory leak, fixed
    2.0.10), GHSA-frvp-7c67-39w9 (encoded backslash in serve-static on Windows, fixed 2.0.5).
  - The 2.1.6 serve-static diff also rejects any `%` left after routing decode, any backslash in the filename,
    non-GET/HEAD methods, and malformed ranges.
- `attention` Exposure: only `tools/sentropic-poc/http-poc.ts` imports `@hono/node-server` (`serve`, no `serveStatic`,
  no WebSocket); the vulnerable paths were not reachable from shipped code. The bump is preventive.
- Discriminating cases (fail on 2.0.2, pass on 2.1.6): version floor; `%2541` double decode through serveStatic
  (GHSA-rmxm); `/public/..\internal/secret` and `/public\..\internal/secret` reaching a route guarded only at the
  proxy (GHSA-jpvv). Encoded-backslash and app-guarded variants pass on both versions and stay as invariant checks.
  The WebSocket advisories are not exercised: no WebSocket upgrade exists in this repository.
- `attention` Flaky: `tests/parity/sql-smoke.test.ts > opendb-node accepts typed primary-key schema over pgwire`
  timed out once (38.7 s > 30 s) on a cold worktree, then passed on the same commit; unrelated to this branch.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline**
  - [x] Usage audit: only `tools/sentropic-poc/http-poc.ts` imports `@hono/node-server`.
  - [x] Targets exist on npm, all MIT: `@hono/node-server@2.1.6`, `hono@4.13.23`, `vitest@4.1.12`.
- [x] **Lot 1 — Bumps and regression test**
  - [x] `make npm-install NPM_LIB=@hono/node-server@2.1.6`, `NPM_LIB=hono@4.13.17` then `NPM_LIB=hono@4.13.23` (supersedes dependabot #8, #9, #13, #16; node-server then bumped to 2.1.11), `NPM_LIB=vitest@4.1.12 NPM_DEV=1`.
  - [x] Single copies in the lockfile: `@hono/node-server` 2.1.11, `hono` 4.13.23, `vitest` 4.1.12, `vite` 8.3.6.
  - [x] `tests/security/hono-node-server-path.test.ts` (20 cases): fails on 2.0.2 (version floor, `%2541`
        double decode, two backslash proxy-bypass paths), passes on 2.1.6.
  - [x] Lot gate: `make npm-audit` (0 vulnerabilities), `make check-ts`, `make vitest` (58/58).
- [x] **Lot 2 — Consolidate open Dependabot updates**
  - [x] Extend `BRANCH.md` scope (`BR02-EX2`..`BR02-EX5`) and add `make cargo-update` target.
  - [x] Docker non-major updates: `rust:bookworm` and `rust:alpine` digests in `tools/Dockerfile.pins` (#12); runtime `alpine:3.24` digest and `ca-certificates-bundle-20261020-r0` in `Dockerfile.alpine` (#10).
  - [x] Docker major update: `node:24-bookworm` → `node:26-bookworm` in `tools/Dockerfile.pins` (#11).
  - [x] GitHub Actions major update in `.github/workflows/ci.yml`: `actions/checkout` 6.1.0 → 7.0.1 (#15).
  - [x] GitHub Actions major update in `.github/workflows/ci.yml`: `actions/upload-artifact` 4.6.2 → 7.0.2 (#17).
  - [x] npm minor/patch updates: `tsx` 4.22.4 → 4.23.15 (#20) and `postcss` 8.5.34 (#27; `vitest` 4.1.11 #25 already ≥ 4.1.12).
  - [x] npm major update: `@types/node` 22 → 26.6.11 (#14, matching `node:26-bookworm` toolchain).
  - [x] npm major update: `vitest` 4.1.12 → 5.1.2 (#18).
  - [x] Cargo patch updates in `Cargo.lock`: `clap` 4.6.7 (#24), `serde` 1.0.229 (#22), `serde_json` 1.0.154 (#23), `async-trait` 0.1.92 (#19), `rustls` 0.23.46 (#28).
  - [x] Cargo major update evaluation: `schemars` 0.8.22 → 1.2.1 (#21) deferred (`error[E0433]: cannot find gen in schemars` in `kube::CustomResource` derive at `crates/opendb-operator/src/crd.rs:30:10`).
- [x] **Lot N — Final validation**
  - [x] `make check`, `make image`, `make image-integration`, `make npm-audit`, `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`; CI green; owner sign-off; remove `BRANCH.md` before merge.
