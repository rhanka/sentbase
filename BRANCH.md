# Feat: ODB-RAFT-11g live cutover, fleet state, D-22 candidate admission, and strict node wiring

## Objective
Implement lot 11g of `docs/specs/2026-12-19-raft-peer-mtls-design.md` (ODB-RAFT-11 r5):
the §10.3 cutover barrier, the §10.4 fleet state machine, D-22 candidate admission,
and the node-side `strict` startup wiring deferred from lot 11f. No snapshot production
path (11h), no forwarding (11i), and no k8s changes (11j).

## Scope / Guardrails
- Scope limited to `opendb-consensus` (`peer_tls.rs`, `raft.rs`, `root_range.rs`) and
  `opendb-node` (`config.rs`, `peer_tls_config.rs`, `main.rs`, `health.rs`).
- Uses 11f latch, identity and §10.4 membership-record types as-is; whole-record
  invariants (canonical order, contains-self) enforced on every fleet write.
- Make-only workflow; branch work in worktree `tmp/raft11g` (`feat/raft-peer-tls-cutover`).
- Commits via `make commit MSG="..."`; staged by name; no AI/agent attribution (hook + CI).
- No new dependencies. Zero Python. All new text in English. Never `git stash`.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-consensus/src/peer_tls.rs`
  - `crates/opendb-consensus/src/raft.rs`
  - `crates/opendb-consensus/src/root_range.rs`
  - `crates/opendb-node/src/config.rs`
  - `crates/opendb-node/src/peer_tls_config.rs`
  - `crates/opendb-node/src/main.rs`
  - `crates/opendb-node/src/health.rs`
  - `.h2a/RAFT11G-REPORT.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `Cargo.lock`
  - `rust-toolchain.toml`
  - `docker-compose*.yml`
  - `Dockerfile*`
  - `.github/workflows/**`
  - `.githooks/**`
  - `tools/check-attribution.sh`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `crates/opendb-consensus/src/lib.rs`
  - `crates/opendb-consensus/src/forward.rs`
- **Exception process**:
  - Declare exception ID `BR11g-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- None yet.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft11g`, branch `feat/raft-peer-tls-cutover`, disk > 52 GB free.
  - [x] Declare scope boundaries in `BRANCH.md` (no forbidden-path exceptions needed).
- [x] **Lot 1 — Strict runtime state and serialized latch rewrite (`peer_tls.rs`)**
  - [x] Canonical membership record helper and `rewrite_peer_enforced_latch_durable` preserving `enforcement_epoch` and validating whole-record invariants.
  - [x] `PlaintextEpoch`, inbound/outbound plaintext registration/cancellation guards, `StrictRuntimeState`, `peer_auth_enforced()`, `peer_fleet_enforced()`.
- [x] **Lot 2 — Cutover barrier (`peer_tls.rs`)**
  - [x] §10.3 6-step `attempt_cutover` (close admission, quiesce, abort/reopen on timeout, revalidate before rename, durable latch write with irreversible post-rename handling, publish after dir sync).
  - [x] Deterministic test hooks for barrier interleavings.
- [x] **Lot 3 — Fleet state machine and D-22 candidate evidence (`peer_tls.rs`)**
  - [x] §10.4 whole-record continuity, regression detection with T-7 same-`process_generation` stale ordering, `ack_regression` resumption, dirty downgrade retry (`fleetWriteError`), serialized `attempt_fleet_confirm`.
  - [x] D-22 candidate evidence store keyed by `(node_id, addr)` separate from fleet evidence, plus reverse-probe dedup and rate limiting.
  - [x] Real enforcement/fleet fields in `build_status` and `local_peer_hello`.
- [x] **Lot 4 — Raft transport barrier, prober, and D-22 wiring (`raft.rs`, `root_range.rs`)**
  - [x] Inbound plaintext registration/cancellation/joining on listener, binary snapshot, dummy append, normal append, vote, capability.
  - [x] Outbound plaintext counted region with cancellation through response read, decode, D-3 update, and cache write; deterministic test hooks.
  - [x] Wire `peer_hello_prober_loop` to live cutover and fleet confirmation using effective and committed `PeerMembershipRecord`.
  - [x] Wire D-22 reverse probes, `add_learner` gating, and post-admission refresh.
- [x] **Lot 5 — Node-side strict startup wiring (`config.rs`, `peer_tls_config.rs`, `main.rs`)**
  - [x] Add `OPENDB_PEER_TLS_ENFORCE` and `OPENDB_PEER_TLS_ACK_REGRESSION`.
  - [x] Lift `strict` refusal in `--peer-tls-check` and startup; run full §10.6 classification before directory mutation/bind and apply durable latch before bind.
- [x] **Lot 6 — Acceptance tests**
  - [x] Barrier suite (deterministic interleavings with gates/pauses, no sleeps).
  - [x] Evidence and fleet suite (joint configs, reload, regression, continuity, `fleetWriteError`, epoch stability).
  - [x] Procedure and D-22 suite (§10.5 in-process, failed startup, rollback before latch, stopped-cluster drill, `immediate` quorum loss, D-22).
- [x] **Lot 7 — Final gates & report**
  - [x] `make lint`, `make test`, `make test-test-forward`, `make check`, `make scope-check`, `make check-no-python`, `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`.
  - [x] Write `.h2a/RAFT11G-REPORT.md` and run `make clean-target`.
- [x] **Lot 8 — Review r1 fixes (`.h2a/REVIEW-raft11g-mistral.md`)**
  - [x] P1-1: inbound `PeerHello` staleness/ordering guard, per-half membership log ID & local material generation, `(None, Some(_))` clear in `sync_membership_record`, and rejection tests.
  - [x] P1-2: split inbound barrier tests, exact `Rejected` message + `inbound_core_submissions == 0`, local mutation check verified and restored.
  - [x] P2-1 / P2-2: `fleetWriteError` on rollback write failure (re-reading fault hook) and clear stale `fleet_write_dirty` on `Confirmed`.
  - [x] P2-3: enforce D-22 `add_learner` gate unconditionally when `mode != off` and run its test in both `make test` and `make test-test-forward`.
  - [x] P2-4 / P2-5 / P2-7: real quorum loss under `immediate`, fresh-follower lost-ack install+purge assertions with `Notify`, notification-based leader/candidate waits.
  - [x] P2-6: small atomic commits, full gates rerun, report updated, `make clean-target`.
