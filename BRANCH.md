# Feature: Authenticated Forwarding Production Path (ODB-RAFT-11i)

## Objective
Implement lot 11i of `docs/specs/2026-12-19-raft-peer-mtls-design.md` (ODB-RAFT-11 r5): move the forwarding transport into all builds behind mutually authenticated TLS 1.3 (`opendb-forward/1`), enforce the forwarding clock and suspend contract with injectable virtual clocks, gate both ends on `peer_fleet_enforced()`, keep the plaintext claim-trusting authenticator behind `test-forward-auth`, keep `OPENDB_FORWARD_WRITES=on` refused in shipping builds (no 11j k8s, no 11k enablement), and add deterministic clock, transport, and measurement tests.

## Scope / Guardrails
- Scope limited to lot 11i (`docs/specs/2026-12-19-raft-peer-mtls-design.md` §14 "11i — Forwarding production path").
- Make-only workflow; branch work in worktree `tmp/raft11i` on `feat/raft-peer-tls-forwarding-path`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- No new dependencies.
- Shipping binary still refuses `OPENDB_FORWARD_WRITES=on` and `OPENDB_TEST_FORWARD_WRITES=on`.
- No changes to k8s manifests (11j) or final enablement (11k).
- Clock tests separated from transport tests, using injectable virtual clocks and no wall-clock sleeps.
- Deterministic interleavings with gates and pauses, not sleeps.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-consensus/src/forward.rs`
  - `crates/opendb-consensus/src/lib.rs`
  - `crates/opendb-consensus/src/not_leader_retry.rs`
  - `crates/opendb-consensus/src/root_range.rs`
  - `crates/opendb-consensus/src/peer_tls.rs` (via `BR11i-EX1`)
  - `crates/opendb-consensus/src/raft.rs` (via `BR11i-EX2`)
  - `crates/opendb-consensus/src/write_unit.rs` (via `BR11i-EX4`)
  - `crates/opendb-node/src/database.rs`
  - `crates/opendb-node/src/config.rs`
  - `crates/opendb-node/src/main.rs`
  - `crates/opendb-node/src/health.rs`
  - `docs/notes/raft-not-leader-forwarding-v2-2026-12-11.md`
  - `docs/specs/2026-12-19-raft-peer-mtls-design.md`
  - `Makefile` (via `BR11i-EX3`)
  - `.h2a/RAFT11I-REPORT.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Cargo.toml`
  - `Cargo.lock`
  - `deploy/**`
  - `crates/opendb-operator/**`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Makefile`
  - `crates/opendb-consensus/src/peer_tls.rs`
  - `crates/opendb-consensus/src/raft.rs`
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- `BR11i-EX1` (conditional path `crates/opendb-consensus/src/peer_tls.rs`):
  - Reason: `PeerTlsRuntime` currently builds TLS client/server configs only for `PeerChannel::Peer` (`opendb-peer/1`). Lot 11i (§8.1, §11.2, §14) requires mutually authenticated TLS 1.3 with ALPN `opendb-forward/1` (`PeerChannel::Forward`), plus `DialOptions::forward()`. No changes to 11g cutover barrier, fleet state machine, or evidence logic.
  - Impact: `ActiveMaterialSnapshot` carries `forward_client_config` and `forward_server_config` built and rotated alongside the peer configs; `accept_tls` and `dial_peer` select config by `PeerChannel`. Zero wire change for `PeerChannel::Peer` or mode `off`.
  - Rollback: revert the commit touching `peer_tls.rs`.
- `BR11i-EX2` (conditional path `crates/opendb-consensus/src/raft.rs`):
  - Reason: Lot 11i (§6.2, §11.2, §14) requires (a) authoritative sync membership/address/leadership accessors (`as_leader_id`, effective membership membership check & addr) for `ForwardAuthGate` re-checked at `Hello` and before dispatch, (b) checking `MonotonicClock` deadline and suspend epoch through the final poll of `submit_expect` before enqueue, and (c) release-profile internal TLS forwarding tests (`peer_tls_11i_tests`).
  - Impact: Additive optional `SubmissionGuard` parameter on `submit_expect` (existing callers pass `None` with identical behavior), three read-only metric accessors, and a `#[cfg(test)] mod peer_tls_11i_tests` module. No change to 11h snapshot path or Raft core protocol.
  - Rollback: revert the commits touching `raft.rs`.
- `BR11i-EX3` (conditional path `Makefile`):
  - Reason: Run the 11i release-profile real-TLS forwarding tests under `OPENDB_SHIPPING_BUILD=1` with no `test-forward-auth` feature by extending `test-release-snapshot-path`, and expose `measure-forward-tls` so repeated release-profile forward measurements run strictly via `make`.
  - Impact: Appends `clock_tests`, `tls_transport_tests`, and `peer_tls_11i_tests` execution to `test-release-snapshot-path` and adds `measure-forward-tls` beside `measure-peer-tls`. No change to existing checks or gates.
  - Rollback: revert the `Makefile` edit.
- `BR11i-EX4` (`crates/opendb-consensus/src/write_unit.rs`):
  - Reason: Review r1 P0-2 requires distinguishing provably pre-dispatch `57P03` rejections from post-prepare `57P03` rejections without relying on fragile message matching or changing client-visible SQLSTATE.
  - Impact: Adds `#[serde(default)] pub pre_dispatch: bool` to `ForwardOutcome::Rejected` (defaults to `false`, fail-closed on legacy JSON and untouched fixture paths).
  - Rollback: revert the commit adding `pre_dispatch`.
- `deferred` — `UNVERIFIED-8` (OQ-11 decided 2026-12-21): OQ-11 specifies Linux x86_64/arm64 only, `r = 0.999`, and Linux suspend detection via `CLOCK_BOOTTIME - CLOCK_MONOTONIC` (`libc::clock_gettime`). Implementation and unit/injection tests land in Lot 9; empirical Kubernetes lab evidence remains owned by lot 11k before enablement.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft11i` and branch `feat/raft-peer-tls-forwarding-path`.
  - [x] Confirm scope boundaries and declare `BR11i-EX1`, `BR11i-EX2`, `BR11i-EX3`.
- [x] **Lot 1 — Forward ALPN configs on `PeerTlsRuntime` (`peer_tls.rs`)**
  - [x] Add `forward_client_config` and `forward_server_config` (`PeerChannel::Forward`) to `ActiveMaterialSnapshot` and select by `PeerChannel` in `accept_tls` / `dial_peer`.
  - [x] Add `DialOptions::forward()` with `allow_plaintext_retry: false`.
  - [x] Commit atomically.
- [x] **Lot 2 — Clock contract & suspend guard (`not_leader_retry.rs`)**
  - [x] Add `MonotonicClock`, `SystemMonotonicClock`, `ClockRateBound`, `SuspendGuard`, `ForwardBudgetsAnchor`, `compute_forwarded_remaining_budgets`, and `poll_enqueue_with_clock`.
  - [x] Add separate virtual-clock unit tests (no transport, no wall-clock sleeps): skewed clocks, slow transit, suspend between `HelloAck` and enqueue, no submission poll after `S'`, cancellation before handoff, `08007` outcome semantics.
  - [x] Commit atomically.
- [x] **Lot 3 — Production TLS forwarding transport (`lib.rs`, `forward.rs`)**
  - [x] Expose `pub mod forward;` unconditionally in `lib.rs`; keep fixture plaintext `ForwardServer` / `forward_unit` behind `#[cfg(feature = "test-forward-auth")]`.
  - [x] Make framing generic over `AsyncRead + AsyncWrite + Unpin`; treat write-including-flush failures as `AfterSend`.
  - [x] Implement `ForwardAuthGate`, `TlsForwardServer`, `forward_unit_tls` / `forward_unit_tls_with_clock` (TLS-only, ALPN `opendb-forward/1`, T-4 `Hello` & `origin_node_id`, foreign origin closes silently in shipping builds / `57P03` in fixture builds, `peer_fleet_enforced` + leadership + membership re-checked at `Hello` and before dispatch, stream expiry/gen admission check, suspend check, `0A000` on version mismatch, `NotSent` before write, flush counted as write).
  - [x] Commit atomically.
- [x] **Lot 4 — Raft/RootRange auth gate & final-poll suspend check (`raft.rs`, `root_range.rs`)**
  - [x] Add `is_effective_member`, `effective_member_addr`, `is_current_leader`, `peer_tls`, and `forward_auth_gate` on `RootRangeRaftHarness` / `RootRange`.
  - [x] Thread optional `SubmissionGuard` (`MonotonicClock` + `suspend_epoch` + `submission_deadline`) through `Proposal` to `submit_expect` final poll.
  - [x] Commit atomically.
- [x] **Lot 5 — Node wiring, addressing & gates (`config.rs`, `database.rs`, `main.rs`, `health.rs`)**
  - [x] Add `resolve_forward_peer_addr` (explicit map precedence over membership address + forward port).
  - [x] Unify `execute_forward_unit` / `forward_to_leader` with TLS path gated on `peer_fleet_enforced()` while keeping `validate_forwarding_gates()` refusing `OPENDB_FORWARD_WRITES=on` in shipping builds and fixture behavior intact.
  - [x] Update `docs/notes/raft-not-leader-forwarding-v2-2026-12-11.md` with §8 (11i status).
  - [x] Commit atomically.
- [x] **Lot 6 — Deterministic transport tests, release tests & measurements**
  - [x] Add deterministic TLS forwarding transport tests in `forward.rs` and `raft.rs` (`peer_tls_11i_tests`): suspend through final poll, `Hello` mismatch, foreign origin (shipping silent close & fixture `57P03`), non-member, member removed / leadership change between `Hello` and dispatch, plaintext refused, `0A000`, `NotSent` before write, flush counted as write, forwarding-note items over TLS.
  - [x] Repeat forward measurements (release profile) and record numbers in report.
  - [x] Extend `test-release-snapshot-path` in `Makefile` (`BR11i-EX3`).
  - [x] Commit atomically.
- [x] **Lot 7 — Final gates & report**
  - [x] Ran `make lint`, `make test-test-forward` (seq `--test-threads=1`: 1223/1223), `make test-release-forward-gates`, `make test-release-fixture-rejection`, `make test-release-snapshot-path` (29/29 + binary refusal), `make measure-forward-tls` (3 runs), `make check-ts`, `make check-no-python`, `make check-manifests`, `make test-recovery`, `make test-image-receipt`, `make test-attribution`, `make test-workflow`, `make check-license`, `make check-image-inputs`, `make test-image-inputs`, `make check-admission`, `make check-ci`, `make scope-check`, `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`. Noted: `make test` (parallel) hit host CPU load flakes in untouched Raft/root_range tests (all 11i tests passed in every run); `make vitest` hung after `snapshot-join.test.ts` and was cancelled after 13m.
  - [x] Write `.h2a/RAFT11I-REPORT.md` (untracked via `.git/info/exclude`).
  - [x] Run `make clean-target`.
- [ ] **Lot 8 — Review r1 fixes (`.h2a/REVIEW-raft11i-mistral.md`)**
  - [x] P1-3: parse IPv6 addresses via `std::net::SocketAddr`/`IpAddr` in `forward_peer_host_with_port` with tests for `::1`, `::1:7000`, `[::1]`.
  - [x] P1-2: document at `SystemMonotonicClock` and each production `SuspendGuard` check site that suspend detection is pending OQ-11.
  - [x] P2-2 & P0-3: single server deadline computation from `ForwardBudgetsAnchor`, unified clock domain, and check fleet/suspend/`S'` before `begin_proposal_until`.
  - [x] P0-2: wire `SingleForwardGuard` into `Session::dispatch_unit`, preserve freshest leader hint on `NotSent`, and distinguish retryable pre-dispatch `57P03` rejections (`pre_dispatch: bool`).
  - [x] P0-1, P1-1 & P2-3: add in-process node TLS forwarding tests exercising `build_tls_forward_server`/`configure_tls_forwarding`/`forward_to_leader_tls`/`execute_tls_forward_unit`/`execute_leader_unit_with_guard`, real-path `08007` single-effect test with `pause_apply`, and pending-then-suspend `poll_submit_with_guard` test.
  - [x] P1-6 & final gates: ran full `make check` (exit 0), standalone `make vitest` (84/84 files, 1,534/1,534 tests in 20.97s — no hang), `make test-test-forward` sequential (1,227/1,227), `make test-release-snapshot-path` (30/30 + refusals), `make test-release-forward-gates`, `make lint`, `make check-no-python`, `make scope-check`, and `make check-attribution`; appended `Review r1 fixes` to `.h2a/RAFT11I-REPORT.md`; ran `make clean-target`.
- [x] **Lot 9 — OQ-11 implementation (`OQ-11-decision.md`, 2026-12-21)**
  - [x] Implement Linux `CLOCK_BOOTTIME - CLOCK_MONOTONIC` suspend detector in `SystemMonotonicClock::suspend_epoch` via `libc::clock_gettime` with justified tolerance and injectable offset-sampler test.
  - [x] Define single `ClockRateBound::FORWARD_RATE_BOUND` (`r = 0.999`) citing OQ-11, use it in `forward_unit_tls`, and add scaling, rounding, and zero-rejection tests.
  - [x] Add `cfg(target_os = "linux")` platform gate refusing non-Linux production forwarding (fail closed) with a clear startup reason.
  - [x] Replace every `PENDING OQ-11` comment across consensus and node crates with accurate wording.
  - [x] Update `docs/specs/2026-12-19-raft-peer-mtls-design.md` (§14 11k P1-5, §16 `UNVERIFIED-8`, §18 OQ-11 decision) and `docs/notes/raft-not-leader-forwarding-v2-2026-12-11.md` §8.
  - [x] Run required gates inside locks, append `OQ-11 implementation` to `.h2a/RAFT11I-REPORT.md`, and run `make clean-target`.
