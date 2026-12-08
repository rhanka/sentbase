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

### BR18-EX1 — `Cargo.toml` (workspace openraft version line only)
- **Reason**: Dependabot PR #43 bumps `openraft = { version = "0.9", features = ["serde"] }` to
  `0.10`; the dependency version line lives in the workspace manifest and nowhere else. No other
  line of `Cargo.toml` is touched (no new member, no other version, no feature change beyond what
  the 0.10 crate requires).
- **Impact**: the whole workspace resolves `openraft` 0.10; only `crates/opendb-consensus` names
  openraft types, so the compile impact is confined to that crate (`Cargo.lock` follows).
  openraft 0.10 is `MIT OR Apache-2.0`, MIT-compatible per `rules/MASTER.md`.
- **Rollback**: revert the `Cargo.toml` line to `version = "0.9"` and run
  `make cargo-update CRATES="-p openraft --precise 0.9.24"`; the consensus crate sources revert with
  the same commit range. Persisted `raft-state.json` (version 1) stays readable by 0.9 because the
  `Entry`/`SnapshotMeta`/`StoredMembership` literals are byte-identical (see Lot 1).
- subagent/agent: `attention` — openraft 0.10's `install_snapshot` errors still carry
  `SnapshotSignature` without `snapshot_id`; the message text already asserted the snapshot is
  unsupported before that type is formatted, so the wire body changes only in a failure path.
- conductor/owner: `clarification` — none at this time.

## Plan / Todo (lot-based)
- [ ] **Lot 0 — Baseline & constraints**
  - [ ] Confirm worktree `tmp/raft10` and branch `chore/openraft-0.10`.
  - [ ] Declare `BR18-EX1` and confirm scope boundaries.
  - [ ] Record the openraft 0.10 licence from the crate metadata (`MIT OR Apache-2.0`).
- [ ] **Lot 1 — Dependency bump**
  - [ ] Bump the workspace openraft line to `0.10` and refresh `Cargo.lock` via `make cargo-update`.
- [ ] **Lot 2 — Storage API: `RaftStorage` + `Adaptor` -> `RaftLogStorage` + `RaftStateMachine`**
  - [ ] Split `RootRangeRaftStore` into a log store and a state machine sharing one persisted state.
  - [ ] Keep `PersistedRootRangeRaftStoreState` field layout and `RAFT_STORE_VERSION = 1` unchanged.
  - [ ] Map `truncate` -> `truncate_after`, `purge_logs_upto` -> `purge`, `apply_to_state_machine` -> `apply`.
  - [ ] Lot gate: `make lint` + `make test`.
- [ ] **Lot 3 — Network API: `RaftNetwork` -> `RaftNetworkV2`**
  - [ ] `append_entries` -> `AppendResult`, `install_snapshot` -> `full_snapshot`.
  - [ ] Keep the JSON frame wire format and the 16 MiB frame guard.
- [ ] **Lot 4 — Raft handle API**
  - [ ] Linearizable read policy, `Wait` timeouts, `Config` literal, error paths.
- [ ] **Lot 5 — Tests**
  - [ ] Keep the existing consensus tests; add adapter tests (storage mapping, vote/log-id conversion).
- [ ] **Lot 6 — Final validation**
  - [ ] `make lint`, `make test`, `make cargo-audit`, `make check-no-python`, `make scope-check`,
    `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`.
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
