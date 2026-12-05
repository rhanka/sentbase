# Fix: close the kube-client and rkyv RustSec findings (SB-CNPG-13)

## Objective
Close the two vulnerabilities reported by `make cargo-audit` (Track SB-CNPG-13): RUSTSEC-2026-0600 in kube-client 1.1.0 (`openssl-tls` trusts OpenSSL's default CA store in addition to the configured cluster CA) and RUSTSEC-2026-0235 in rkyv 0.7.46 (insufficient archive validation, pulled via rust_decimal), with the smallest dependency upgrade that removes each advisory and leaves the operator aligned on the Kubernetes 1.36 API.

## Scope / Guardrails
- Scope limited to locked dependency versions, the opendb-operator crate, and the operator RBAC manifest.
- Make-only workflow; branch work in worktree `tmp/fix-rustsec`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `Cargo.lock`
  - `crates/**`
  - `deploy/k8s/base/rbac.yaml`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `docker-compose*.yml`
  - `Dockerfile*`
  - `rust-toolchain.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `tools/check-attribution.sh`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Cargo.toml`
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- **BR06-EX1** — `Cargo.toml` (workspace dependency versions and features only)
  - Reason: bump kube/k8s-openapi and schemars to versions that fix RUSTSEC-2026-0600 (no patched kube 1.x exists; patched ranges are `>=4.2.1, <5.0.0` or `>=5.2.0`), schemars 1.x being required by recent kube-derive; pin `k8s-openapi` to the explicit `v1_36` feature; floor `rust_decimal` at the version that drops rkyv.
  - Impact: workspace dependency versions/features only.
  - Rollback: revert the commit.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/fix-rustsec`, scope boundaries and the BR06-EX1 exception.
  - [x] Baseline: `make cargo-audit` reports RUSTSEC-2026-0600 (kube-client 1.1.0) and RUSTSEC-2026-0235 (rkyv 0.7.46, via rust_decimal 1.41.0); 9 pre-existing warnings.
- [x] **Lot 1 — RUSTSEC-2026-0600 (kube-client)**
  - [x] Confirm no patched kube 1.x exists; move kube/k8s-openapi/schemars to the newest compatible majors.
  - [x] Fix crates/opendb-operator (CustomResource derive, JsonSchema) for the new majors.
  - [x] Record the licence of every new or bumped crate (MIT, Apache-2.0, BSD, ISC, CC0, PostgreSQL License, Zlib or CDLA-Permissive-2.0, per the 2026-12-05 D-A amendment).
  - [x] Lot gate: `make build` + `make test` + `make lint`.
- [x] **Lot 2 — RUSTSEC-2026-0235 (rkyv)**
  - [x] Bump rust_decimal 1.41.0 → 1.43.0: rkyv 0.7.46 and its subtree leave `Cargo.lock`, so no locked crate matches RUSTSEC-2026-0235 anymore.
  - [x] Licences of new/bumped crates: rust_decimal 1.43.0 (MIT); new transitive rand 0.9.5, rand_chacha 0.9.0, rand_core 0.9.5 (MIT OR Apache-2.0).
  - [x] Lot gate: `make build` + `make test` on the final tree (green).
- [x] **Lot 3 — Final validation**
  - [x] `make cargo-audit` reports 0 vulnerabilities (remaining unmaintained/unsound warnings listed in the report).
  - [x] `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`.
  - [x] Report to `tmp/packets/rustsec-fix-report.md`; PR body = this `BRANCH.md`.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge (mandatory: `BRANCH.md` must not land on `main`).

## RUSTSEC-2026-0600 closure (kube 1 -> 5.2)
- Workspace: `kube` 1 -> 5 (kube-client 5.2.0), `k8s-openapi` 0.25 -> 0.29 pinned to the explicit `v1_36` feature, `schemars` 0.8 -> 1 (1.2.1),
  `chrono` gains the `serde` feature (previously enabled transitively by k8s-openapi 0.25). `crates/opendb-operator/src/main.rs`: one-line adaptation.
- Why kube 5.2.0 and not kube 4.2.1: both patched ranges close RUSTSEC-2026-0600, but 4.x pairs with `k8s-openapi` 0.25-era bindings
  (Kubernetes 1.33) and `schemars` 0.8, i.e. a binding/derive stack already three Kubernetes minors behind the 1.36 target of the
  platform. kube 5.2.0 is the newest patched line and is the only one whose `kube-derive` consumes `schemars` 1.x, so it avoids a
  second `schemars` major left dangling in the workspace. `k8s-openapi` is pinned to `v1_36` so the generated types cannot drift ahead
  of the served API (`latest` resolves to `v1_37` in 0.29.0).
- Gates: `make build`, `make test`, `make lint`, `make cargo-audit` (0 vulnerabilities).
- New crate licences: MIT and/or Apache-2.0 (incl. `jni`, `jni-macros`, `jni-sys`, `jni-sys-macros`, `rustls-platform-verifier`,
  `rustls-platform-verifier-android`, `serde-saphyr`; the `jni*`/`*-android` crates are target-gated to Android and inert on Linux),
  Unlicense OR MIT (jiff, jiff-core, jiff-static, same-file, walkdir, winapi-util; MIT elected),
  `(Apache-2.0 OR MIT) AND BSD-3-Clause` (encoding_rs), Zlib (foldhash 0.2.0; 0.1.5 already on main) and
  CDLA-Permissive-2.0 (webpki-root-certs), MIT (combine, rust_decimal).
- Owner decision 2026-12-05: D-A amended to admit Zlib and CDLA-Permissive-2.0.

## CRD schema verification (schemars 1.2 / kube-derive 5.2)
- `crates/opendb-operator/src/crd.rs`: `crd_schema_is_structural_v1_without_draft2020_keywords` serializes `OpenDbCluster::crd()` and
  walks every subschema, failing on `$schema`, `$defs`, `definitions`, `$ref`, `const` and `prefixItems`, and on any non-string
  `type`. The current CRD is emitted as Kubernetes structural OpenAPI v3 (`nullable`, `required`, integer `minimum`).

## Client/controller shift across kube 1.1 -> 5.2 (runtime, not covered by unit tests)
- `deploy/k8s/base/rbac.yaml`: the Role is narrowed to what `operator-lite` actually does (`pods`: `list`; `db.opendb.dev`
  `opendbclusters` + `opendbclusters/status`: `get`, `list`, `watch`, `update`, `patch`). `list` and `watch` are therefore present on
  every watched GVK, which the kube-runtime reflector requires. The previous `create/update/patch/delete` grants on pods, services,
  PVCs, statefulsets and PodDisruptionBudgets were unused by this binary.
- TLS: `rustls-platform-verifier` is only consulted for kubeconfigs without `certificate-authority-data`; in-cluster
  `Config::incluster()` still builds a cluster-CA-only store. Recorded as a live smoke item, unverified in this environment.
- Live smoke (unverified here: no cluster access in this session): `kubectl apply --server-side --field-validation=Strict` of the
  printed CRD, operator watch sync and one reconcile against a Kubernetes 1.36 API server, plus one out-of-cluster kubeconfig run
  on an image carrying `ca-certificates`.
