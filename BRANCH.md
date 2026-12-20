# Feat: ODB-RAFT-11b framing, exchange budget and admission (no TLS)

## Objective
Build lot 11b of `docs/specs/2026-12-19-raft-peer-mtls-design.md` (ODB-RAFT-11, r5): generic stream framing with explicit flush, size-aware exchange budget and stall limit (OQ-4: `B_min = 8 MiB/s`, commands `<= 15 MiB`, `deadline = entry + soft_ttl + ceil(request_bytes / B_min)`), bounded listener pending/serving pools and retained-frame byte accounting through dispatch, and wire-compatible plaintext framing (`off` mode, no TLS on the wire). Forward framing is deferred to lot 11i.

## Scope / Guardrails
- Scope limited to ODB-RAFT-11b per `docs/specs/2026-12-19-raft-peer-mtls-design.md` §5 (T-2, T-5, T-9, T-11), §8 (§8.1, §8.2, §8.4), §9, §14 ("11b — Framing, budget and admission (no TLS)") and owner decision OQ-4.
- Plaintext only: no TLS on the wire (11c), no forward framing changes (11i), no new dependencies.
- Make-only workflow; branch work in worktree `tmp/raft11b` on `feat/raft-peer-framing`.
- Commits via `export DOCKER_CONTEXT=kiri; make commit MSG="..."`; selective `git add`; no AI/agent attribution (hook + CI).
- Zero Python. Clean-room (never read pgrust). Never read `.env` files or touch the real kube context. All new text in English.
- Do not rebase, do not push.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-consensus/src/peer_tls.rs`
  - `crates/opendb-consensus/src/raft.rs`
  - `.h2a/RAFT11B-REPORT.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `docker-compose*.yml`
  - `Dockerfile*`
  - `Cargo.toml`
  - `rust-toolchain.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `tools/check-attribution.sh`
  - `LICENSE`
  - `docs/specs/2026-12-19-raft-peer-mtls-design.md`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Cargo.lock`
  - `admission/REPORT.md`
  - `admission/sbom/cargo.cdx.json`
  - `admission/verdicts.json`
  - `crates/opendb-consensus/Cargo.toml`
  - `crates/opendb-consensus/src/lib.rs`
  - `crates/opendb-consensus/src/fixtures/peer_tls/**`
- **Exception process**:
  - Declare exception ID `BR11b-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- **Exceptions declared**:
  - `BR11b-EX1` — `Cargo.lock`, `admission/REPORT.md`, `admission/sbom/cargo.cdx.json`, `admission/verdicts.json`, `crates/opendb-consensus/Cargo.toml`, `crates/opendb-consensus/src/lib.rs`, `crates/opendb-consensus/src/fixtures/peer_tls/**`: unmodified paths inherited from base branch `feat/raft-peer-tls-identity` (lot 11a, PR #138, pending merge and conductor rebase onto `main`). Reason: `make scope-check` defaults to `SCOPE_RANGE=main...HEAD`, which includes lot 11a's commits until the conductor rebases this branch onto `main` after PR #138 merges; lot 11b makes zero edits to any of these paths and adds no new dependency. Impact: read-only scope visibility for stacked-branch `scope-check`; zero diff against `feat/raft-peer-tls-identity` on these paths. Rollback: none required (paths vanish from `main...HEAD` automatically after rebase onto `main`).

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft11b`, hooks, and `BRANCH.md` scope boundaries (`make scope-check`).
  - [x] Inspect pinned `openraft 0.10.2` `RPCOption` and `append_entries` / `vote` timeout behavior from the locked cargo registry.
- [x] **Lot 1 — Exchange budget, stall-aware stream I/O & admission pools (`peer_tls.rs`)**
  - [x] Implement `PEER_MIN_THROUGHPUT_BYTES_PER_SEC` (8 MiB/s), `PeerExchangeBudget`, and stall-aware bounded async read/write/flush/peek helpers.
  - [x] Implement `PeerAdmissionConfig` (fixed pending, serving, retained-byte limits and timeouts), `PeerAdmission`, RAII permits (`PendingPermit`, `ServingPermit`, `BytePermit`), high-water marks, and event-driven waiters.
  - [x] Add unit tests in `peer_tls.rs` for budget math, stall limit, buffered short-write flush, failed flush, admission bounds, saturation, and cancellation.
- [x] **Lot 2 — Generic framing, explicit flush & exchange budget (`raft.rs`)**
  - [x] Make JSON and binary snapshot frame helpers generic over `AsyncRead`/`AsyncWrite` with explicit flush and deadline/stall bounds; preserve byte-identical wire encoding.
  - [x] Wire `PeerExchangeBudget` into `TcpRaftNetwork::append_entries`, `TcpRaftNetwork::vote`, and `TcpRaftNetwork::call`, covering batch measurement, encoding, connect, write, flush, read and decode.
  - [x] Verify Rule T-5 / Rule S-8: all transport/flush/stall/deadline errors map to `RPCError::Network` (or `StreamingError::Unreachable`/`Closed` for snapshots) and never reach `Fatal`.
- [x] **Lot 3 — Listener admission, peek dispatch & retained-frame byte cap (`raft.rs`)**
  - [x] Acquire `PendingPermit` before spawning listener tasks; peek first byte without consuming under `admission_timeout` and dispatch per §8.2 `off` table.
  - [x] Transition to `ServingPermit`, enforce `first_frame_idle_timeout` on header read, acquire `BytePermit` before frame allocation, hold `BytePermit` through dispatch, and bound server reads/writes.
- [x] **Lot 4 — Acceptance tests & Fatal-path audit**
  - [x] Add tests for short-writing buffered stream flush, failed flush + stalled response -> `RPCError::Network` + recovery, §8.4 large-entry gate (near-15 MiB single entry + >16 MiB catch-up batch with default options) and stall limit, fixed serving/byte limits with retained frames counted through dispatch, idle/partial-header/saturation/cancellation with permit release + high-water marks + recovery, and byte-identical frames against `main`.
  - [x] Grep-prove and audit that no new error conversion reaches a `Fatal` openraft path.
- [x] **Lot 5 — Final validation & report**
  - [x] `make lint`
  - [x] `make test`
  - [x] `make test-test-forward`
  - [x] `make check`
  - [x] `make scope-check`
  - [x] `make check-no-python`
  - [x] `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`
  - [x] Write `.h2a/RAFT11B-REPORT.md` and copy to `/home/antoinefa/src/sentbase/tmp/packets/RAFT11B-REPORT.md`.
  - [x] Run `make clean-target` and confirm clean working tree.
