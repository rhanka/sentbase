# Feat: ODB-RAFT-11e — Reload, time tick, PeerHello and status

## Objective
Implement lot 11e of ODB-RAFT-11 (`docs/specs/2026-12-19-raft-peer-mtls-design.md`, r5): atomic single-pointer TLS material reload with `SIGHUP` and configurable polling (`OPENDB_PEER_TLS_RELOAD_SECS`), independent time tick with expiry withdrawal and future-anchor activation, `trustCutoffBoundSecs`, per-stream expiry and superseded-generation enforcement, authenticated-only `PeerHello` with directional evidence and stale-result rejection, and the `/status` `raft` and `peerTls` observability blocks.

## Scope / Guardrails
- Scope limited strictly to lot 11e (no strict cutover beyond 11e, no forwarding 11i, no k8s/stager 11j, no operator changes 11d).
- Zero new dependencies; no `Cargo.toml` / `Cargo.lock` / `Makefile` changes.
- Make-only workflow; branch work in worktree `tmp/raft11e`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- Clean-room: never read pgrust code. Never read `.env` files or `~/.kube/config`.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `.h2a/RAFT11E-REPORT.md`
  - `crates/opendb-consensus/src/peer_tls.rs`
  - `crates/opendb-consensus/src/raft.rs`
  - `crates/opendb-consensus/src/root_range.rs`
  - `crates/opendb-node/src/config.rs`
  - `crates/opendb-node/src/peer_tls_config.rs`
  - `crates/opendb-node/src/health.rs`
  - `crates/opendb-node/src/main.rs`
  - `crates/opendb-node/tests/fixtures/**`
  - `crates/opendb-operator/src/recovery.rs`
  - `crates/opendb-operator/tests/fixtures/**`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `Cargo.lock`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
  - `deploy/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `crates/opendb-operator/**` (only fixture sync + decode assertion allowed via `BR11e-EX1`)
- **Exception process**:
  - Declare exception ID `BR11e-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- `BR11e-EX1`: Post-build rebase onto lot 11d (`origin/main`, PR #146) requires regenerating `crates/opendb-node/tests/fixtures/status-{current,nested-additive}.json`, syncing the byte-identical operator copies under `crates/opendb-operator/tests/fixtures/`, and adding an additive decode assertion in `crates/opendb-operator/src/recovery.rs`. Impact: test fixtures and operator test assertion only (zero operator production-code changes). Rollback: revert the rebase fixture-sync commit.
- `deferred`: Stager copy pointer-swap test (`11e` mentions "during the stager's copy"): the stager init container is delivered in lot 11j (`deploy/k8s/base/*` is outside 11e scope). The node-side pointer-swap-during-read test IS implemented in 11e.
- `note`: Independent renames of the three PEM paths into a non-symlink directory are documented as unsupported per spec §12.1 (atomic single-pointer symlink required).

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft11e` on branch `feat/raft-peer-tls-reload` from `origin/main`.
  - [x] Declare scope boundaries in `BRANCH.md` and run `make scope-check`.
- [x] **Lot 1 — Reload, time tick, cutoff, per-stream expiry, PeerHello & status types (`peer_tls.rs`)**
  - [x] Atomic material snapshot (`RwLock<PeerTlsState>`), `RawLocalMaterial`, `process_generation`, `reload_material`, `record_reload_failure`, `allocate_reload_attempt_seq`, `tick_time`, `trust_cutoff_bound_secs`.
  - [x] `authorize_stream_admission` (superseded `material_generation` and verifier-clock `earliest_not_after_unix_secs` check, no grace allowance).
  - [x] `PeerHelloPayload`, `PeerHello` evidence tracking (outbound/inbound halves, monotonic freshness, `request_seq` late-result discard, invalidation on membership/reload/generation/failure).
  - [x] §13 `RaftStatus` and `PeerTlsStatus` structs, `build_status`, tracing events.
- [x] **Lot 2 — Raft listener/prober/status wiring (`raft.rs`, `root_range.rs`)**
  - [x] Per-stream admission checks before JSON RPC dispatch, binary snapshot header, each binary snapshot chunk, and pre-`install_full_snapshot` admission (admitted installs finish).
  - [x] `PeerHello` RPC request/response variant, TLS-only server handler with T-4 check, client `probe_peer_hello` (TLS-only, no plaintext retry), background `PeerHello` prober task (10 s default, wakes on membership/reload/shutdown).
  - [x] `raft_status()` and `peer_tls_status()` exposed via `RootRangeRaftHarness` and `RootRange`.
- [x] **Lot 3 — Node config, atomic reload loop, SIGHUP & `/status` (`opendb-node`)**
  - [x] `OPENDB_PEER_TLS_RELOAD_SECS` (`0` or `1..=300`, default `30`) validated before data-dir mutation or bind.
  - [x] Single-pointer atomic directory loader (resolve symlink, read all 3 files from resolved dir, re-resolve and discard on change, key-separation check against pgwire).
  - [x] Serialized reload + independent time tick loop handling `SIGHUP` and polling (with `0` disabling polling only).
  - [x] Wire `raft` and `peerTls` blocks into `HealthState` and `/status` (omitted on standalone nodes).
- [x] **Lot 4 — Acceptance tests & report**
  - [x] Same-key renewal; refused invalid reloads (mismatched pair, empty bundle, wrong node) with old generation serving; pointer swap during read discarded.
  - [x] Unchanged bundle crossing expiry; future anchor becoming valid; failed replacement; recovery while isolated after every leaf expired; polling disabled reports `trustCutoffBoundSecs: null`.
  - [x] Live stream expiry with accurate and 50 s-slow verifier (chunk at T+70 s refused by both, install admitted before cutoff finishes) for both leaf expiry and intermediate expiry.
  - [x] CA removal during authenticated transfer (internal test): admitted install completes, no new work on old generation.
  - [x] `PeerHello` both directions, process & material generations, late results discarded, plaintext `PeerHello` closed.
  - [x] Status blocks (`raft` and `peerTls`) asserted field by field.
  - [x] Rebase onto lot 11d (PR #146): regenerate `/status` golden fixtures with `OPENDB_STATUS_FIXTURES_REGENERATE=1`, keep operator copies byte-identical, and assert additive decode tolerance for `raft` and `peerTls`.
  - [x] Write `.h2a/RAFT11E-REPORT.md`.
- [x] **Lot 5 — Final validation**
  - [x] `make lint`
  - [x] `make test`
  - [x] `make test-test-forward` (rerun note: 8 untouched load-sensitive tests passed with reduced threads under ~22.7 load / 3 cores)
  - [x] `make check`
  - [x] `make scope-check`
  - [x] `make check-no-python`
  - [x] `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`
  - [x] Review r1 fixes (`d22b18d` P2-1 transport error typing + test, `8a68eeb` P2-2 `sha256_hex` comment + pinned vector + P3 comments, P2-3 verified in `73b4490`)
  - [x] `make clean-target`
