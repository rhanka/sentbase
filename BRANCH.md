# Fix: close the kube-client and rkyv RustSec findings (SB-CNPG-13)

## Objective
Close the two vulnerabilities reported by `make cargo-audit` (Track SB-CNPG-13): RUSTSEC-2026-0600 in kube-client 1.1.0 (`openssl-tls` trusts OpenSSL's default CA store in addition to the configured cluster CA) and RUSTSEC-2026-0235 in rkyv 0.7.46 (insufficient archive validation, pulled via rust_decimal), with the smallest dependency upgrade that removes each advisory.

## Scope / Guardrails
- Scope limited to locked dependency versions and the opendb-operator crate.
- Make-only workflow; branch work in worktree `tmp/fix-rustsec`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `Cargo.lock`
  - `crates/**`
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
- **BR06-EX1** — `Cargo.toml` (workspace dependency versions only)
  - Reason: bump kube/k8s-openapi and schemars to versions that fix RUSTSEC-2026-0600 (no patched kube 1.x exists; patched ranges are `>=4.2.1, <5.0.0` or `>=5.2.0`), schemars 1.x being required by recent kube-derive.
  - Impact: workspace dependency versions only.
  - Rollback: revert the commit.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/fix-rustsec`, scope boundaries and the BR06-EX1 exception.
  - [x] Baseline: `make cargo-audit` reports RUSTSEC-2026-0600 (kube-client 1.1.0) and RUSTSEC-2026-0235 (rkyv 0.7.46, via rust_decimal 1.41.0); 9 pre-existing warnings.
- [ ] **Lot 1 — RUSTSEC-2026-0600 (kube-client)**
  - [ ] Confirm no patched kube 1.x exists; move kube/k8s-openapi/schemars to the newest compatible majors.
  - [ ] Fix crates/opendb-operator (CustomResource derive, JsonSchema) for the new majors.
  - [ ] Record the licence of every new or bumped crate (MIT, Apache-2.0, BSD, ISC, CC0 or PostgreSQL License only).
  - [ ] Lot gate: `make build` + `make test` + `make lint`.
- [x] **Lot 2 — RUSTSEC-2026-0235 (rkyv)**
  - [x] Bump rust_decimal 1.41.0 → 1.43.0 (lockfile only): rkyv 0.7.46 and its subtree leave `Cargo.lock`, so no locked crate matches RUSTSEC-2026-0235 anymore.
  - [x] Licences of new/bumped crates: rust_decimal 1.43.0 (MIT); new transitive rand 0.9.5, rand_chacha 0.9.0, rand_core 0.9.5 (MIT OR Apache-2.0).
  - [ ] Lot gate: `make build` (green after the bump) + `make test` on the final tree (run with the Lot 1 gates; the lockfile carries both lots).
- [ ] **Lot 3 — Final validation**
  - [ ] `make cargo-audit` reports 0 vulnerabilities (list remaining unmaintained/unsound warnings).
  - [ ] `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`.
  - [ ] Report to `tmp/packets/rustsec-report.md`; PR body = this `BRANCH.md`.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.

## RUSTSEC-2026-0600 closure (kube 1 -> 5.2)
- Workspace: `kube` 1 -> 5 (kube-client 5.2.0), `k8s-openapi` 0.25 -> 0.29, `schemars` 0.8 -> 1 (1.2.1), `chrono` gains the `serde`
  feature (previously enabled transitively by k8s-openapi 0.25). `crates/opendb-operator/src/main.rs`: one-line adaptation.
- Gates: `make build`, `make test` (330 passed), `make lint`, `make cargo-audit` (0 vulnerabilities, 8 allowed warnings).
- New crate licences: MIT and/or Apache-2.0, Unlicense OR MIT (jiff, walkdir, same-file), `(Apache-2.0 OR MIT) AND BSD-3-Clause`
  (encoding_rs), Zlib (foldhash 0.2.0; 0.1.5 already on main) and CDLA-Permissive-2.0 (webpki-root-certs).
- Owner decision 2026-12-05: D-A amended to admit Zlib and CDLA-Permissive-2.0.
