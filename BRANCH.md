# Feature: pgwire authentication and TLS (ODB-PLAT-01)

## Objective
Add PostgreSQL SSLRequest negotiation with TLS and SCRAM-SHA-256 authentication to the pgwire server,
following `docs/notes/pgwire-auth-tls-2026-12-13.md`.

## Scope / Guardrails
- Scope limited to the pgwire startup path, TLS and SCRAM modules, node configuration, and the client
  tooling and tests listed below. Roles, GRANT and catalog changes belong to ODB-PLAT-02.
- Make-only workflow; branch work in worktree `tmp/plat01`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English. Clean-room: never read pgrust code.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `docs/notes/pgwire-auth-tls-2026-12-13.md`
  - `crates/opendb-node/src/main.rs`
  - `crates/opendb-node/src/config.rs`
  - `crates/opendb-node/src/pgwire.rs`
  - `crates/opendb-node/src/pgwire/**`
  - `tests/parity/pgwire-fixtures.ts`
  - `tests/parity/sql-smoke.test.ts`
  - `tests/parity/pgwire-auth.test.ts`
  - `tests/parity/fixtures/pgwire/**`
  - `tools/pgwire-smoke.ts`
  - `tools/pgwire-exec.ts`
  - `tools/image-integration.sh`
- **Forbidden Paths (must not change in this branch)**:
  - `Cargo.toml`
  - `Dockerfile*`
  - `docker-compose*.yml`
  - `rust-toolchain.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `tools/check-attribution.sh`
  - `LICENSE`
  - deployment manifests
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `crates/opendb-node/Cargo.toml` (BR01-EX1)
  - `Cargo.lock` (BR01-EX1)
  - `admission/sbom/cargo.cdx.json` (BR01-EX1)
  - `Makefile` (BR01-EX2)
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- BR01-EX1 (declared, not yet used): record the already locked TLS and SCRAM crates as direct dependencies
  of `opendb-node`. Impact: node dependency graph and static musl build. Rollback: revert the dependency
  and its code together and regenerate the SBOM. Each new crate's license is recorded in the PR.
- BR01-EX2 (declared, not yet used): the two local DB recipes in `Makefile` pass the verifier mount and
  client settings. Impact: local Docker mounts and client settings. Rollback: revert both recipes and the
  client change together.

## Plan
- [x] Lot 0: design note and branch scope
- [ ] Design review (ChatGPT) APPROVE
- [ ] Lot 1: locked dependencies, lockfile and SBOM (BR01-EX1)
- [ ] Lot 2: session I/O generalization and flushed writes
- [ ] Lot 3: bounded startup packets, fatal responses, startup deadline
- [ ] Lot 4: PEM loading and TLS configuration flags
- [ ] Lot 5: TLS and plaintext policy wiring
- [ ] Lot 6: verifier file parsing and validation
- [ ] Lot 7: SCRAM crypto, dummy verifier, RFC vectors
- [ ] Lot 8: SASL initial message and GS2 parsing
- [ ] Lot 9: SASL final message and validation
- [ ] Lot 10: authentication gate before session attachment; test-only trust
- [ ] Lot 11: Node parity fixture on the normal binary
- [ ] Lot 12: SQL smoke transport ported to `pg`
- [ ] Lot 13: TLS/SCRAM client matrix and negative cases
- [ ] Lot 14: TLS wire and COPY regression cases
- [ ] Lot 15: authenticated image restart probe
- [ ] Lot 16a–c: `pgwire-exec` on `pg`, helper removal, local DB recipes (BR01-EX2)
- [ ] Lot 17: deployment handoff and final gates
