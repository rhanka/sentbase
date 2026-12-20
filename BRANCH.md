# Feat: ODB-RAFT-11c TLS listener and dialer, permissive mode

## Objective
Implement lot 11c of ODB-RAFT-11 (spec `docs/specs/2026-12-19-raft-peer-mtls-design.md`, r5):
TLS 1.3 mutual-auth peer listener and dialer in `permissive` mode, zero-byte retry rule (§8.3),
Rule T-4 sender consistency, Rule T-5 / §9 error mapping, `peer-identity.json` first-writer
durability and `off`/`permissive` startup classification (§10.6), shared PEM/secret-file loaders
in `opendb-node`, `--peer-tls-check`, and the OQ-4 measurement target.

## Scope / Guardrails
- Modes `off` and `permissive` only; `strict` startup remains refused (lots 11f/11g).
- No reload/time-tick/`PeerHello`/status blocks (11e), no forwarding (11i), no k8s manifests/operator (11d/11j).
- Zero new dependencies; no `Cargo.toml` / `Cargo.lock` / SBOM changes.
- Make-only workflow; worktree `tmp/raft11c` on branch `feat/raft-peer-tls-permissive`.
- Commits via `make commit MSG="..."` with selective staging; no AI/agent attribution.
- Zero Python. All new text in English.
- No fixed ports, no sleep-based synchronization; event-driven waits only.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `.h2a/RAFT11C-REPORT.md`
  - `crates/opendb-consensus/src/peer_tls.rs`
  - `crates/opendb-consensus/src/raft.rs`
  - `crates/opendb-consensus/src/root_range.rs`
  - `crates/opendb-consensus/src/fixtures/peer_tls/cluster/**`
  - `crates/opendb-node/src/secret_file.rs`
  - `crates/opendb-node/src/pem_file.rs`
  - `crates/opendb-node/src/peer_tls_config.rs`
  - `crates/opendb-node/src/pgwire/secret_file.rs`
  - `crates/opendb-node/src/pgwire/tls.rs`
  - `crates/opendb-node/src/pgwire/verifiers.rs`
  - `crates/opendb-node/src/pgwire.rs`
  - `crates/opendb-node/src/config.rs`
  - `crates/opendb-node/src/main.rs`
  - `tests/cluster/snapshot-join.test.ts`
- **Forbidden Paths (must not change in this branch)**:
  - `Cargo.toml`
  - `Cargo.lock`
  - `rust-toolchain.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `tools/check-attribution.sh`
  - `LICENSE`
  - `deploy/**`
  - `crates/opendb-operator/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Makefile`
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- **Exceptions declared**:
  - `BR11c-EX1` — `Makefile`: add the `measure-peer-tls` phony target running the `#[ignore]` OQ-4 release-profile measurement test (`raft::peer_tls_11c_tests::peer_tls_oq4_measurements`) with configurable `PEER_TLS_SOAK_SECS` and `PEER_TLS_SAMPLE_COUNT`. Reason: spec §14 (lot 11c) and owner decision OQ-4 require a dedicated `make` measurement target comparing TLS vs plaintext commit latency (p50/p99), handshake cost, heartbeat tail, handshake failures, throughput, and separate failover/soak metrics under the make-only workflow. Impact: adds one phony target block; existing targets, CI jobs, toolchain pins, and default gates are unchanged. Rollback: remove the `measure-peer-tls` target block from `Makefile`.
- `deferred`: Real pre-ODB-RAFT-11 binary mixed-cluster interop harness and full 10-minute steady-state
  soak will be evaluated during final verification and accurately marked `done` or `deferred` with
  concrete reason in `.h2a/RAFT11C-REPORT.md`.

## Plan / Todo (lot-based)
- [ ] **Lot 0 — Baseline & scope**
  - [x] Confirm worktree `tmp/raft11c` on `feat/raft-peer-tls-permissive` (base `6f80380`).
  - [x] Declare scope boundaries and `BR11c-EX1` in `BRANCH.md`.
- [x] **Lot 1 — 3-node peer TLS test fixtures**
  - [x] Generate ephemeral-CA `node-0`, `node-1`, `node-2` (and `other-cluster` `node-0`) fixtures under `crates/opendb-consensus/src/fixtures/peer_tls/cluster/` with documented `openssl` recipe (CA keys discarded).
- [x] **Lot 2 — Consensus peer TLS runtime, dialer, listener & T-4/T-5**
  - [x] Add `PeerTlsMode`, `PeerTlsRuntime`, `PeerStream`, typed error classification (§9), counting zero-byte retry dialer (§8.3), persistent refusal cache (<= 1 s), and `PeerIdentityFile` + `StartupClass` (`off`/`permissive`, §10.6) in `peer_tls.rs`.
  - [x] Wire `PeerTlsRuntime` through `root_range.rs` and `raft.rs` (listener first-byte dispatch + TLS accept under admission deadline, all 3 dial sites including `full_snapshot` and `probe_peer_snapshot_capability`, T-4 sender consistency before vote observation, §9 error mapping).
- [x] **Lot 3 — Node shared PEM loader, config, OQ-3, startup classification & `--peer-tls-check`**
  - [x] Move descriptor checks and PEM scanner to `crates/opendb-node/src/secret_file.rs` and `pem_file.rs`; re-export/import from `pgwire/tls.rs`.
  - [x] Add `peer_tls_config.rs` (file loading from single dir, pgwire key reuse check, `--peer-tls-check` with SHA-256 fingerprints via existing `ring`).
  - [x] Wire `OPENDB_PEER_TLS_*` settings, OQ-3 explicit choice on empty Raft dir, pre-create startup classification (`off`/`permissive`), and `--peer-tls-check` in `config.rs` and `main.rs`; pass `--peer-tls-mode=off` in `tests/cluster/snapshot-join.test.ts`.
- [x] **Lot 4 — Acceptance tests & OQ-4 measurement target**
  - [x] Add unit/integration tests for 3-node permissive TLS cluster, all §8.3 retry cases, large-entry gate over TLS, T-4 mismatches & legitimate higher vote, §9 Raft rows + recovery, TLS snapshot transfer (`test-forward-auth`), §10.6 identity file & startup matrix, and `--peer-tls-check`.
  - [x] Add `#[ignore]` OQ-4 measurement harness and `measure-peer-tls` Makefile target (`BR11c-EX1`).
- [x] **Lot 5 — Gates, measurements & report**
  - [x] Run `make lint`, `make test`, `make test-test-forward`, `make check`, `make scope-check`, `make check-no-python`, `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD` inside fleet + rust-build locks.
  - [x] Run `make measure-peer-tls` and record actual numbers vs OQ-4 gates.
  - [x] Write `.h2a/RAFT11C-REPORT.md`, commit cleanly, and run `make clean-target`.
- [ ] **Lot 6 — Review r1 fixes**
  - [x] P1-1: keep TLS-first on every exchange; use §8.3 retry memory for bounded observation & rate-limited warning; add TLS-first + clear-on-auth-success test.
  - [x] P2-1: replace tautological assertion in mixed-cluster rolling-restart test with per-node deltas.
  - [x] P2-2: use dedicated `PeerListenerError` instead of `OpenDbError::Storage` on listener rejections.
  - [x] P2-3: return `Result<_, PeerTransportError>` from `probe_peer_snapshot_capability`.
  - [x] P2-4 & P2-6: apply OQ-3 mode resolution in `--peer-tls-check` and remove `_unused_duration_check`.
  - [ ] Re-run gates, append "Review r1 fixes" to `.h2a/RAFT11C-REPORT.md`, and run `make clean-target` (partial: `make lint`, `make scope-check`, `make check-no-python`, `make check-attribution` PASS; stopped before `make test` rerun / `make test-test-forward` / `make check` on disk floor `50G < 52G`).
