# Fix: bind admin listener on loopback by default and fail closed on remote addresses

## Objective
Change the `opendb-node` admin HTTP listener default (`OPENDB_ADMIN_ADDR`) from `0.0.0.0:7300` to
`127.0.0.1:7300`, and refuse non-loopback admin addresses at startup before any listener binds
unless the unsafe test-only escape hatch `OPENDB_ADMIN_ALLOW_UNAUTHENTICATED_REMOTE=true` is set
explicitly.

## Scope / Guardrails
- Scope limited to `crates/opendb-node` admin/config/startup, `crates/opendb-node/tests/**`,
  `docs/notes/admin-listener-2026-12-14.md`, and `BRANCH.md`.
- Make-only workflow; branch work in worktree `tmp/adm01`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-node/src/admin.rs`
  - `crates/opendb-node/src/config.rs`
  - `crates/opendb-node/src/main.rs`
  - `crates/opendb-node/tests/**`
  - `docs/notes/admin-listener-2026-12-14.md`
- **Forbidden Paths (must not change in this branch)**:
  - `deploy/**`
  - `tools/**`
  - `Makefile`
  - `Cargo.toml`
  - `Cargo.lock`
  - `.github/workflows/**`
  - `.githooks/**`
  - `docker-compose*.yml`
  - `Dockerfile*`
  - `rust-toolchain.toml`
  - `tools/check-attribution.sh`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - None
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/adm01` on branch `fix/admin-listener-loopback` from `origin/main`.
  - [x] Confirm scope boundaries (no `BRxx-EXn` exceptions needed).
- [x] **Lot 1 — Loopback default + fail-closed check with tests**
  - [x] Change `OPENDB_ADMIN_ADDR` default in `crates/opendb-node/src/config.rs` to `127.0.0.1:7300`.
  - [x] Refuse non-loopback `OPENDB_ADMIN_ADDR` at startup before any listener binds (with error naming the variables), unless `OPENDB_ADMIN_ALLOW_UNAUTHENTICATED_REMOTE=true` is set (warn when used); keep defense-in-depth in `admin::serve`.
  - [x] Add unit tests (default is loopback; `0.0.0.0`, `[::]`, LAN IP refused; `127.0.0.1`, `[::1]` accepted; escape hatch accepts and warns) and binary startup test; keep existing `admin.rs` tests passing.
  - [x] Lot gate: `make lint` + `make test-node` + `make scope-check`, commit via `make commit`.
- [x] **Lot 2 — Documentation note**
  - [x] Write `docs/notes/admin-listener-2026-12-14.md` (threat, decision, behaviour, escape hatch, caller audit including `tools/k3s-smoke.ts` and `deploy/k8s/base/statefulset.yaml` follow-up, bearer-token auth follow-up after ODB-PLAT-01 / PR #88).
  - [x] Lot gate: `make scope-check`, commit via `make commit`.
- [x] **Lot 3 — Final validation**
  - [x] `make lint`
  - [x] `make test`
  - [x] `make scope-check`
  - [x] `make check-no-python`
  - [x] `make check`
  - [x] Write `.h2a/ADM01-REPORT.md` and run `make clean-target`.
- [x] **Lot 4 — Review r1**
  - [x] Rebase onto `origin/main` (ODB-PLAT-01 pgwire SCRAM/TLS) keeping both sides, and update `crates/opendb-node/tests/admin_listener_bind.rs` with a valid `--pgwire-verifier-file`.
  - [x] P1-1: pin IPv4-mapped matrix (`[::ffff:0.0.0.0]`, `[::ffff:10.0.0.1]`, `[::ffff:127.0.0.1]` refused) in unit/binary tests and `docs/notes/admin-listener-2026-12-14.md`.
  - [x] P1-2 & P2-2: pass validated `allow_unauthenticated_remote` bool to `admin::serve`, assert refusal before bind with timeout (never binds remote or hangs), and warn on `admin::serve`'s own hatch path via `validate_admin_addr`.
  - [x] P2-1, P2-3, P2-4: fix log-filter wording in note + add `RUST_LOG`-unset binary test case; complete caller audit (`tools/bench/*.ts`, `Makefile` `db-up`, `pgwire-fixtures.ts`); record `deploy/**` follow-up in note.
  - [x] Lot gate: `make lint`, `make test`, `make check`, `make scope-check`, `make check-no-python`, commit via `make commit`.
