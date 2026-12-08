# Chore: openraft 0.9 -> 0.10 (Dependabot PR #43)

## Objective
Adopt openraft 0.10 in `crates/opendb-consensus` with no behaviour change: same persisted state
formats, same log/snapshot/vote semantics, same public API of the crate.

## Scope / Guardrails
- Scope limited to the workspace openraft version line, `Cargo.lock` and `crates/opendb-consensus`.
- Make-only workflow; branch work in worktree `tmp/raft10` (`chore/openraft-0.10`).
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- Clean-room: no pgrust code read.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `crates/opendb-consensus/**`
  - `Cargo.lock`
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
  - `Cargo.toml` (workspace manifest; only under `BR18-EX1` below)
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop

### BR18-EX1 — `Cargo.toml` (workspace openraft dependency lines only)
- **Reason**: Dependabot PR #43 bumps `openraft = { version = "0.9", features = ["serde"] }` to
  `0.10`, and 0.10.2 moved `AppendEntriesResponse`, `InstallSnapshotRequest`,
  `InstallSnapshotResponse`, `InstallSnapshotError`, `SnapshotMismatch` and `SnapshotSegmentId` out
  of `openraft` into `openraft-legacy`. Keeping the 0.9 serde wire layout for those RPC frames (see
  Lot 3) therefore needs one added workspace line,
  `openraft-legacy = { version = "0.10", features = ["serde"] }`. Both lines live in the workspace
  manifest and nowhere else. No other line of `Cargo.toml` is touched (no new member, no other
  version, no feature change beyond what the 0.10 crates require).
- **Impact**: the whole workspace resolves `openraft` 0.10; only `crates/opendb-consensus` names
  openraft types, so the compile impact is confined to that crate (`Cargo.lock` follows, and
  `crates/opendb-consensus/Cargo.toml` gains `openraft-legacy.workspace = true`).
  `openraft` and `openraft-legacy` are both `MIT OR Apache-2.0`, MIT-compatible per
  `rules/MASTER.md`; verified from the resolved 0.10.2 crate metadata.
- **Rollback**: revert both `Cargo.toml` lines to the single `version = "0.9"` line and run
  `make cargo-update CRATES="-p openraft"`; the consensus crate sources revert with the same commit
  range. Persisted `raft-state.json` (version 1) stays readable by 0.9 because the
  `Entry`/`SnapshotMeta`/`StoredMembership` literals are byte-identical (see Lot 1).
- subagent/agent: `attention` — 0.10 fixes the network error type to `RPCError<C>` whose API slot is
  `Infallible`, so a `RaftError` a peer reports can no longer travel inside `RPCError::RemoteError`;
  the network layer flattens it into a `NetworkError` that keeps the peer's own message, the shape
  the 0.9 snapshot path already used. The wire frames themselves are unchanged.
- conductor/owner: `clarification` — none at this time.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft10` and branch `chore/openraft-0.10`.
  - [x] Declare `BR18-EX1` and confirm scope boundaries.
  - [x] Record the openraft 0.10 licence from the crate metadata (`MIT OR Apache-2.0`).
- [x] **Lot 1 — Dependency bump**
  - [x] Bump the workspace openraft line to `0.10` and refresh `Cargo.lock` via `make cargo-update`.
- [x] **Lot 2 — Storage API: `RaftStorage` + `Adaptor` -> `RaftLogStorage` + `RaftStateMachine`**
  - [x] Split `RootRangeRaftStore` into a log store and a state machine sharing one persisted state.
  - [x] Keep `PersistedRootRangeRaftStoreState` field layout and `RAFT_STORE_VERSION = 1` unchanged.
  - [x] Map `truncate` -> `truncate_after`, `purge_logs_upto` -> `purge`, `apply_to_state_machine` -> `apply`.
  - [x] Lot gate: `make lint` + `make test`.
- [x] **Lot 3 — Network API: `RaftNetwork` -> `RaftNetworkV2`**
  - [x] `append_entries` -> `AppendResult`, `install_snapshot` -> `full_snapshot`.
  - [x] Keep the JSON frame wire format and the 16 MiB frame guard.
- [x] **Lot 4 — Raft handle API**
  - [x] Linearizable read policy, `Wait` timeouts, `Config` literal, error paths.
- [x] **Lot 5 — Tests**
  - [x] Keep the existing consensus tests; add adapter tests (storage mapping, vote/log-id conversion).
- [ ] **Lot 6 — Final validation**
  - [x] `make lint`, `make test`, `make cargo-audit`, `make check-no-python`, `make scope-check`,
    `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`.
  - [x] Review round 2 P1: the snapshot-vote test drives the real peer-RPC listener and fails
    when the handler fix is reverted.
  - [x] Review round 2 P2-c: the 0.9 golden raft state is dumped by openraft 0.9 itself.
  - [x] Review round 2 P2-a: the snapshot handler hands a stale leader the higher vote.
  - [x] Review round 2 P2-b: the oversized batch test pins a contiguous maximal prefix.
  - [x] Review round 2 P2-d: append_entries measures the built frame instead of a clone.
  - [x] Cross reviews: muse-wonder-full-1.0 r1 CHANGES (P1 oversized AppendEntries never replicate, 4 P2), fixed; Gemini 4 Carbon r2 CHANGES (P1 vacuous snapshot test, 4 P2: stale-leader vote, maximal prefix, golden 0.9 dump, hot-path clone), fixed, golden fixture dumped by real openraft 0.9 code; Gemini 4 Carbon r3 CHANGES (P1 snapshot test body never polled on a current-thread runtime, P2 no-op round-trip), fixed: the test now runs under block_on with a 10 s deadline and passes. Conductor gates: make lint, make test (consensus suite green), scope-check, check-attribution.
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
