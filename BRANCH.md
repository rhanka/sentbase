# feat(raft): Not-leader forwarding v2 (ODB-RAFT-08)

## Objective
Implement the approved design `docs/notes/raft-not-leader-forwarding-v2-2026-12-11.md`
(forward SQL units to the leader, leader fences Rule P/N, fenced WAL v2 group apply,
bounded unknown-leader retry then 57P03 with leader hint; forwarding test-only until
ODB-RAFT-11).

## Scope / Guardrails
- Scope limited to the paths below. Make-only workflow; branch work in worktree `tmp/raft08v2`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- TMPDIR=<worktree>/.h2a/tmp. Never touch `.track`.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `Makefile` (BR08-EX2 fixture targets and BR08-EX3 release guard)
  - `crates/opendb-node/Cargo.toml` (BR08-EX1 passthrough only)
  - `admission/sbom/cargo.cdx.json` (BR08-EX1: regenerated SBOM input digest after the new manifest feature)
  - `crates/opendb-node/build.rs` (BR08-EX4 release profile guard)
  - `docs/notes/raft-not-leader-forwarding-v2-2026-12-11.md`
  - `crates/opendb-common/src/error.rs`
  - `crates/opendb-sql/src/**`
  - `crates/opendb-storage/src/wal.rs`
  - `crates/opendb-storage/src/jsonb.rs` (BR08-EX6 streamed exact-decimal decoding for v1 WAL recovery)
  - `crates/opendb-storage/src/row_projection.rs` (BR08-EX5 shared SQL checkpoints)
  - `crates/opendb-storage/src/wal_writer.rs`
  - `crates/opendb-storage/src/commit_stream.rs`
  - `crates/opendb-storage/tests/wal_golden.rs`
  - `crates/opendb-consensus/src/**`
  - `crates/opendb-consensus/build.rs` (BR08-EX3 release-profile guard, review round 11)
  - `crates/opendb-node/src/**`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `crates/opendb-consensus/Cargo.toml` (exception BR08-EX1 below)
  - `crates/opendb-storage/Cargo.toml` (exception BR08-EX7 below)
- **Exception process**:
  - Declare exception ID `BR08-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- BR08-EX1: add default-off feature `test-forward-auth` to `crates/opendb-consensus/Cargo.toml` and the passthrough to `crates/opendb-node/Cargo.toml`.
  Reason: design §3.10 requires the fixture authenticator and forward ingress wiring compiled
  only in a separate test build, with the release binary rejecting `OPENDB_TEST_FORWARD_WRITES=on`.
  Impact: one feature flag, no new dependency (`Cargo.lock` unchanged). Rollback: revert the
  feature declaration and its `cfg` gates; default builds never enable it.
- BR08-EX2: add `build-test-forward` / `test-test-forward` Makefile targets (conditional path `Makefile`).
  Reason: the `test-forward-auth` fixture code (forward ingress, leader handler) only compiles
  behind the feature; make-only rules forbid direct cargo, so the feature build needs a target.
  Impact: two additive targets, default `build`/`test` unchanged and still release-safe (feature off).
  Rollback: remove the two targets; no other target changes.
- BR08-EX3: guard the workspace release build and the musl build that supplies the shipped image.
  Reason: design §3.10 requires release builds to refuse fixture authentication and to exercise both startup flags on the release executable.
  Impact: shipping builds set a compile-time marker, a separate target tests the executable, and `make check` verifies that Cargo rejects the release fixture.
  Review round 11 adds one build script, `crates/opendb-consensus/build.rs`: `debug_assertions` is
  configured per profile, so a release build that enables it compiled the fixture past the in-source
  `cfg(not(debug_assertions))` guard. The new source file reads `PROFILE` and
  `CARGO_FEATURE_TEST_FORWARD_AUTH`, like `crates/opendb-node/build.rs`, and the release fixture target
  now also runs with `CARGO_PROFILE_RELEASE_DEBUG_ASSERTIONS=true`.
  Rollback: remove the marker from both build targets, the executable test target, the release fixture
  check prerequisite and `crates/opendb-consensus/build.rs`.
- BR08-EX4: check the node's Cargo release profile before compiling the forwarding fixture.
  Reason: a release profile selected outside Make must also reject `test-forward-auth`.
  Impact: one dependency-free build script and one regression target under BR08-EX3.
  Rollback: remove the build script and regression target.
- BR08-EX5: share projected tables across pinned SQL checkpoints.
  Reason: replay must allocate for tentative changes without copying the historical projection.
  Impact: copy-on-write tables in the projection and memory reservations at the executor.
  Rollback: restore owned projected tables and checkpoint construction from records.
- BR08-EX6 allows `jsonb.rs` to share the exact-decimal parser with the WAL and retained Raft readers.
  Legacy JSONB numbers must survive recovery without rounding. The reader reuses the existing
  grammar and nesting limit with bounded input. Revert the round-6 decoder to roll back this exception.
- BR08-EX7: enable the `raw_value` feature of the existing workspace `serde_json` dependency for
  `opendb-storage` only. Superseded in review round 8: the feature is removed again.
  Reason: review round 7 (P1-2) requires streaming legacy WAL decoding straight into typed records
  while capturing exact decimal token text for `Json` and `Float64` values; `RawValue` provides
  that capture without a whole-record intermediate tree. Round 8 replaces it with a streaming
  legacy deserializer that enforces type, nesting and size limits before any raw-value
  accumulation, so the feature flag is no longer needed.
  Impact: one feature flag on an existing dependency, no new crate (`Cargo.lock` unchanged), no
  serialization format change. Rollback: restore the feature and the `RawValue` legacy decoder.
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`

## Plan / Todo (lot-based)
- [x] **Lot 0 — Design note committed**
  - [x] Commit `docs/notes/raft-not-leader-forwarding-v2-2026-12-11.md` first.
  - [x] Declare scope above (incl. BR08-EX1) and write the early report.
- [x] **Lot 1 — Error codes + SQL clock parameter (design §3.6, §3.3)**
  - [x] Typed SQLSTATE errors (40001, 08007, 54000, 22003, 25P01) in `error.rs` + pgwire mapping.
  - [x] `parse_at` / `prepare_at` / engine clock so `now()`, `CURRENT_TIMESTAMP`, `DEFAULT now()` use the captured clock.
  - [x] Lot gate: `make lint` + `make test` (green at Lot 6).
- [x] **Lot 2 — WAL v2 group frames + raft state v2 (design §3.3–§3.5)**
  - [x] One v2 WAL frame per accepted command; keep v1 frame decoding.
  - [x] `raft-state.json` v2 with `applied_wal_len` + rejection map; v1 migration derives `W`.
  - [x] `base_records` on new commands; checked ID allocation (`Proposal::commit`).
  - [x] Startup R1–R3: validate within `W`, truncate suffix to `W`, reject purge/snapshot/gaps.
  - [x] Lot gate: `make lint` + `make test` (green at Lot 6; earlier timeouts were host load, not code).
- [x] **Lot 3 — Leader lane fences Rule P / Rule N (design §3.1–§3.2, §3.8)**
  - [x] `begin_proposal` lane: reserve by `S`, sample `(E,A,W)` under the store mutex, pin the snapshot, release before execution.
  - [x] Rule P via `client_write_many` + `WriteOption::expect_leader((T,L)).with_last_log_id(B)`; `Proposal::commit` stamps checked IDs.
  - [x] Rule N via fresh `get_read_linearizer(ReadIndex)` barrier check.
  - [x] Lot gate: `make lint` + `make test` (green at Lot 6).
- [x] **Lot 4 — Retry policy + forward RPC + production gate (design §3.7, §3.10)**
  - [x] Carry `not_leader_retry` policy (bounded unknown-leader retry, then 57P03 + hint).
  - [x] Forward ingress/client with Hello, budgets, origin binding behind `test-forward-auth`.
  - [x] `OPENDB_FORWARD_WRITES=on` fails startup; test flag rejected in the release binary.
  - [x] Lot gate: `make lint` + `make test` (green at Lot 6, incl. `test-test-forward`).
- [x] **Lot 5 — pgwire transaction replay (design §3.6, §3.9)**
  - [x] Follower transaction buffer records SQL + results with the BEGIN clock; COMMIT replays and compares (40001 on change).
  - [x] Session states `I/T/E`, repeated COMMIT warns 25P01, 08007 closes the session.
  - [x] Lot gate: `make lint` + `make test` (green at Lot 6, incl. `test-test-forward`).
- [x] **Lot 6 — Acceptance tests + final validation (design §4)**
  - [x] Deterministic §4 checks alongside each lot; record unimplemented points in `.h2a/REPORT.md`.
  - [x] `make lint`, `make test`, `make check-no-python`, `make scope-check` — all green (plus `test-test-forward`).
  - [ ] PR body = this `BRANCH.md`; owner sign-off; remove `BRANCH.md` in the last commit before merge.

## Review round 1 (ChatGPT)

- [x] Merge the fetched `origin/main` into the worktree.
- [x] Reproduce the local SQL, post-commit replay conflict, unpublished WAL, retained-history, and waiter cancellation failures.
- [x] Verify published-prefix reads, proposal fencing, oversized command rejection, and recovery of local SQL writes in the forwarding fixture build.
- [x] Verify leader-side replay comparison, definite COMMIT failure, and the session floor on a real three-replica promotion.
- [x] Verify that the built release executable refuses both forwarding flags before opening storage.
- [x] Pass `make lint`, `make test`, `make test-test-forward`, `make check-no-python` and `make scope-check`.
- [ ] Complete the deterministic acceptance matrix. The report records open memory accounting, recovery decoding and fault coverage.

## Review round 2 (ChatGPT)

- [x] Fetch and merge `origin/main`.
- [x] Verify the transaction clock and executor ordering evidence regressions against the baseline and corrected code.
- [x] Verify incremental execution memory accounting and recovery decoding against the baseline and corrected code.
- [x] Verify the release profile rejects the forwarding fixture.
- [x] Pass the build dossier gates and record the results in `.h2a/FIX-CHATGPT-R2-REPORT.md`.

## Review round 4 (ChatGPT)

- [x] Run the release fixture rejection target from `make check` (BR08-EX3).
- [x] Reserve grouped MIN/MAX values before cloning in projection and HAVING paths.
- [x] Charge foreign-key cascade work as each dependent is collected.
- [x] Reject legacy Raft WAL payloads above 256 KiB before reading them during retained-prefix verification.
- [x] Reproduce all three P1 regressions on the baseline and pass the build dossier gates with the fixes.

## Review round 5 (ChatGPT)

- [x] Replace the 256 KiB v1 WAL limit with bounded verification against the retained encoding, including 300 KiB payloads.
- [x] Reserve each `ON DELETE SET DEFAULT` value before cloning and retain the reservation with the projection.
- [x] Reserve the encoded group key before allocation in both aggregation paths.
- [x] Pass the build dossier gates and record the regression results in `.h2a/FIX-CHATGPT-R5-REPORT.md`.

## Review round 6 (ChatGPT)

- [x] Reproduce the v1 WAL recovery failure after retained state reserialization using frames emitted by historical main.
- [x] Verify v1 frames by decoded record equality when their encodings differ, with bounded streaming and CRC checks.
- [x] Preserve exact JSONB decimals when loading historical single-record Raft entries.
- [x] Pass the build dossier gates and record the regression results in `.h2a/FIX-CHATGPT-R6-REPORT.md`.

## Review round 7 (ChatGPT)

- [x] Reject retained Raft entries whose payload does not decode to exactly one valid variant, before any startup mutation.
- [x] Stream legacy WAL records directly into typed records with bounded scratch; confine exact-decimal normalization to the affected `Json` and `Float64` values.
- [x] Pass the build dossier gates and record the regression results in `.h2a/FIX-CHATGPT-R7-REPORT.md`.

## Review round 8 (ChatGPT)

- [x] Stream the legacy WAL decoder with type, nesting and size limits enforced before any raw-value accumulation; reject a structured `Float64` value and an oversized `Json` value within a fixed scratch bound.
- [x] Stop holding overlapping raw, parsed and canonical copies of a `Json` value during legacy decoding.
- [x] Add early-rejection and memory-bound regression tests for both `Float64` and `Json` (the round-7 test covers only the `version` field).
- [x] Pass the build dossier gates and record the regression results in `.h2a/FIX-CHATGPT-R8-REPORT.md`.

## Review round 9 (ChatGPT)

- [x] Enforce the Float64 token limit and the remaining historical-length budget while scanning a string, before accumulating it.
- [x] Derive the Json size bound from the verified historical payload length (each node costs at most its encoded bytes); remove the arbitrary 16-byte per-node charge so dense values below the historical cap still decode.
- [x] Decode legacy numbers through the enum channel instead of a synthetic map key, so a real object key cannot collide with number delivery.
- [x] Add peak-allocation (counting allocator) regressions for oversized quoted Float64 and Json strings, a dense-array historical-compatibility test, and a former-marker-key object test; remove the round-8 oversized-array test that codified the regression.
- [x] Pass the build dossier gates and record the regression results in `.h2a/FIX-CHATGPT-R9-REPORT.md`.

## Review round 10 (ChatGPT)

- [x] Reject `test-forward-auth` inside `opendb-consensus` itself with `compile_error!` under `cfg(all(feature = "test-forward-auth", not(debug_assertions)))`, and check both the feature-owning crate and the node in `make test-release-fixture-rejection`.
- [x] Replay a committed-but-unapplied legacy normal entry (no `base_records`) with the v1 single-record frames it was committed with, so an entry above the 16 MiB v2 group cap still applies after restart.
- [x] Enforce the 16 MiB v2 frame cap while encoding (bounded buffer, no full encoding allocated before the check) and split CommitWorker coalescing at the cap so one oversized batch cannot fail valid requests.
- [x] Add the round-10 regressions: the 17 MiB committed suffix replayed and re-verified on a second open, peak allocation while rejecting a 36 MiB group frame, and two coalesced 9 MiB requests both committing.
- [x] P2-2 (legacy decoder peak-memory coverage), P2-3 (real multi-node transaction test) and P2-4 (the `(ChatGPT)` mention in an earlier commit subject) are deferred with their reasons in `.h2a/FIX-CHATGPT-R10-REPORT.md`.
- [x] Pass the build dossier gates and record the regression results in `.h2a/FIX-CHATGPT-R10-REPORT.md`.

## Review round 11 (ChatGPT)

- [x] Reject `test-forward-auth` from a release-profile build script in the feature-owning crate (`crates/opendb-consensus/build.rs`, BR08-EX3), reading `PROFILE` and `CARGO_FEATURE_TEST_FORWARD_AUTH`, so a release profile with debug assertions enabled cannot compile the fixture.
- [x] Extend `make test-release-fixture-rejection` with a release build that sets `CARGO_PROFILE_RELEASE_DEBUG_ASSERTIONS=true` for both the feature-owning crate and the node.
- [x] Confirm the extended target fails on the pre-fix source and passes with the build script; record the new source file under BR08-EX3 above.
- [x] P2-1, P2-2 and P2-3 are closed or deferred by the review itself. P2-4 (the `(ChatGPT)` mention in commit `a3e2f32`) stays deferred: rewriting a commit subject rewrites branch history, which is out of scope for a fix run.
- [x] Pass the build dossier gates and record the regression results in `.h2a/FIX-CHATGPT-R11-REPORT.md`.

## Merge review (linear fix r1)

- [x] `COPY ... FROM STDIN` fills column defaults from the captured unit clock (`self.clock()`), like INSERT, so `BEGIN; INSERT; COPY` writes one `DEFAULT now()` value and a replayed unit reproduces it (design §3.6, §4).
- [x] `Wal::append_encoded` reads the recovered-tail fence before encoding, so an append on an already fenced WAL reports the recovery requirement even when the request is over the v2 frame cap.
- [x] Add the regressions: an explicit transaction shares one clock between an INSERT row and a COPY row; a leader checkpoint at the captured clock reproduces the COPY default; a fenced WAL answers an oversize append with the fence error.
- [x] Pass `make lint`, `make test`, `make test-test-forward`, `make test-release-fixture-rejection`, `make test-release-forward-gates`, `make scope-check` and `make check-no-python`; record the results in `.h2a/FIX-LINEAR-R1-REPORT.md`.

## PR #90 review (round 3)

- [x] P1-3: close the session with FATAL `08007` and no `ReadyForQuery` on `OutcomeUnknown` from simple and extended `COPY` (`execute_copy_portal` and `run_copy_from_stdin`), with pre-fix failing tests kept as regressions.
- [x] P2-1: parse the first statement of a standalone implicit pipeline at the transaction clock captured for the pipeline.
- [x] P1-1 & P1-2: keep extended pipelines as one implicit transaction on Raft-backed leaders and forwarding followers (supporting DDL and COPY inside implicit pipelines, preserving suspended/completed portals until Sync), with regressions.
- [x] P2-2: add missing coverage tests (fatal `08007` close at Sync, split-chunk second-flush failure in `wal_writer`, and document cross-crate fenced probe constraints).
- [x] Pass all gates (`make lint`, `make test`, `make test-test-forward`, `make test-release-fixture-rejection`, `make test-release-forward-gates`, `make check`, `make scope-check`, `make check-no-python`) and write `.h2a/FIX-PR90-R3-REPORT.md`.

## Rebase onto origin/main (ODB-PLAT-01 / PR #92)

- [x] Replay `feat/raft-forward-linear3` linearly onto `origin/main` (`d696207`), keeping `main`'s pre-auth/TLS/SCRAM state machine and `write_and_flush` alongside this branch's post-auth Raft forwarding and transaction replay semantics, and regenerating `admission/sbom/cargo.cdx.json`.
- [x] Update branch pgwire tests to pass `startup::TlsOffering::plaintext()` and `test_verifiers()` to `serve_on`, and provision a `0600` verifier file via `tools/pgwire-verifier-cli.ts` in `make test-release-forward-gates`.
- [x] Pass all gates (`make lint`, `make test`, `make test-test-forward`, `make test-release-fixture-rejection`, `make test-release-forward-gates`, `make test-node`, `make check`, `make scope-check`, `make check-no-python`) and write `.h2a/REBASE-LINEAR3-REPORT.md`.

## Rebase onto origin/main (ODB-SQL-23 / PR #94 + admin loopback / PR #95)

- [x] Replay `feat/raft-forward-linear3` linearly onto `origin/main` (`ef6e590`), keeping `main`'s `INSERT ... SELECT` / `generate_series`, PostgreSQL SQLSTATEs (`42601`/`42804`/`23503`), `SqlEngine::default` seeding, pgwire pre-auth/TLS boundary, and admin loopback checks alongside this branch's Raft forwarding, captured unit clock, implicit-pipeline atomicity, and `08007` close semantics.
- [x] Wire `INSERT ... SELECT` and `generate_series` to the captured transaction/unit clock (`self.clock()` / `self.clock_micros`), execution budget / memory tracking, `order_keys`, and forwarding replay allowlist (`forward_replay_allowed`), with deterministic clock regression coverage.
- [x] Pass all gates (`make lint`, `make test`, `make test-test-forward`, `make test-release-fixture-rejection`, `make test-release-forward-gates`, `make test-node`, `make check`, `make scope-check`, `make check-no-python`) and write `.h2a/REBASE-LINEAR3B-REPORT.md`.

## PR #99 review (round 4)

- [x] **Lot R4 — Replay catalog, COPY, and protocol handling**
  - [x] Resolve Parse, Bind, Describe, and COPY layout against the open unit's catalog (P1-1).
  - [x] Defer snapshot pinning to execution and retain the cached-plan checks for concurrent DDL.
  - [x] Preserve COPY target identities across durable and tentative SQL checkpoints.
  - [x] Forward simple and extended COPY with its pinned layout and cumulative byte limit (P1-2, P2-3).
  - [x] Roll back an implicit pipeline after a malformed Query (P1-3).
  - [x] Preserve the leader's SQLSTATE across forwarding (P2-1).
  - [x] Negotiate the unit protocol version before sending a request (P2-2).
  - [x] Reproduce the six regressions before the fixes.
  - [x] Pass all requested gates and record the results in `.h2a/RAFT08-R4-REPORT.md`.

## PR #105 review (round 5)

- [x] **Lot R5 — Catalog consistency and replay boundaries**
  - [x] Verify the worktree scope at review head `0ab19ff`.
  - [x] Reject embedded NUL bytes before a malformed Query can commit an implicit pipeline (P1-1).
  - [x] Wait for the session's applied log floor before catalog access, including COPY (P1-2).
  - [x] Reject changes to promised result types using the leader's result metadata (P1-3).
  - [x] Defer snapshot capture at extended BEGIN until the first data statement (P2-1).
  - [x] Budget the full expected-results array before accepting a replay prefix (P2-2).
  - [x] Record the failing regressions and validation results in `.h2a/RAFT08-R5-REPORT.md`.
- [x] **Lot L5 — Replay on main after PR #104**: the ODB-SQL-30 tests merged from #104 destructure `PreparedQuery::Read` without the `order_keys` field this branch adds; four patterns gain `..` (test-only, `crates/opendb-sql/src/executor.rs`).

## PR #105 review (round 6)

- [x] **Lot R6 — Unified catalog-refresh deadline and Extended Execute budget propagation**
  - [x] Bound the session floor wait and subsequent catalog refresh (`applied_semantic_snapshot` / Raft store mutex) under one absolute deadline returning `57P03` on expiry for Parse, Bind, Describe, and COPY (P1).
  - [x] Capture Extended Execute deadlines at statement receipt and propagate them through catalog synchronization and dispatch (P2-1).
  - [x] Add pgwire-level regressions for Parse, Bind, Describe, and COPY on a lagging follower covering expiry (`57P03`) and recovery after catch-up, including Raft store-lock contention (P2-2).
  - [x] Pass all gates (`make lint`, `make test`, `make test-test-forward`, `make check`, `make scope-check`, `make check-no-python`, `make check-attribution`) and record results in `.h2a/RAFT08-R6-REPORT.md`.

## PR #106 review (round 7)

- [ ] **Lot R7 — COPY deadline propagation and discovery-deadline retry recheck**
  - [x] Preserve `UnitDeadlines` captured at statement receipt across catalog synchronization and `CopyDone` dispatch in both extended and simple COPY paths (`run_statement_with_deadlines`), with extended and simple COPY regressions (P2-1).
  - [ ] Recheck the absolute discovery deadline `R` before/after retry backoff sleeps in `database.rs`, returning the last definite outcome on expiry while keeping the initial-attempt exception for zero retry, with a backoff-crossing-`R` regression (P2-2).
