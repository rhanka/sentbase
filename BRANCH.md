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
- [ ] **Lot 2 — RUSTSEC-2026-0235 (rkyv)**
  - [ ] Bump rust_decimal (or its rkyv feature) to a version depending on a fixed rkyv (>=0.8.17), or disable the rkyv feature if unused.
  - [ ] Record the licence of every new or bumped crate.
  - [ ] Lot gate: `make build` + `make test`.
- [ ] **Lot 3 — Final validation**
  - [ ] `make cargo-audit` reports 0 vulnerabilities (list remaining unmaintained/unsound warnings).
  - [ ] `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`.
  - [ ] Report to `tmp/packets/rustsec-report.md`; PR body = this `BRANCH.md`.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
