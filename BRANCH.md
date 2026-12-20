# Feat: ODB-RAFT-11 lot 11d — Operator status envelope

## Objective
Make the operator's `/status` reader a bounded, additive envelope (spec
`docs/specs/2026-12-19-raft-peer-mtls-design.md` §12.2 Operator, §13, §14 lot 11d):
headers and body are capped while reading, unknown and nested additive fields are
ignored, required-field and type failures are reported, and a golden-fixture harness
serializes the node's real `/status` body so drift breaks the test.

## Scope / Guardrails
- Scope limited to the operator status reader and the node `/status` fixture harness.
- Make-only workflow; branch work in worktree `tmp/raft11d`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- Clean-room: no pgrust code read, no `.env` files read, real kube context untouched.
- No new dependency; no `Cargo.toml`, no dev-dependency, no lib target (conductor guidance).

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-operator/src/recovery.rs`
  - `crates/opendb-operator/src/main.rs`
  - `crates/opendb-operator/tests/fixtures/**`
  - `crates/opendb-node/src/health.rs`
  - `crates/opendb-node/tests/fixtures/**`
  - `.h2a/RAFT11D-REPORT.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `Cargo.lock`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
  - `docker-compose*.yml`
  - `Dockerfile*`
  - `rust-toolchain.toml`
  - `tools/check-attribution.sh`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `crates/opendb-node/src/**` (only `health.rs` is in scope)
  - `crates/opendb-operator/src/**` (only `recovery.rs` and `main.rs` are in scope)
- **Exception process**:
  - Declare exception ID `BR11d-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.
  - No exception is declared in this lot.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- No exception declared. No `BR11d-EXn` in use.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft11d` on `feat/operator-status-envelope` at `origin/main` (lots 11a, 11b, 11c).
  - [x] Confirm scope boundaries; no `BR11d-EXn` exception needed.
  - [x] Disk floor checked before each compile (stop below 52 GB free).
- [x] **Lot 1 — Node golden fixtures for the real `/status` body**
  - [x] In `crates/opendb-node/src/health.rs`, add a test that serializes the real
    `/status` bodies (current version, missing optional blocks, nested additive
    fields, mixed-version body) and compares them byte-for-byte with committed JSON
    fixtures; explicit regenerate switch via env var, documented in the test.
  - [x] Commit the fixtures under `crates/opendb-node/tests/fixtures/`.
  - [x] Lot gate: `make lint` + `make test` + `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`
- [x] **Lot 2 — Operator bounded additive envelope decoder**
  - [x] `crates/opendb-operator/src/recovery.rs`: cap headers and body while reading
    (bounded reads, refusal during the read, not after buffering); drop
    `deny_unknown_fields` so unknown and nested additive fields are ignored; keep
    required-field and type failures reported as decode errors.
  - [x] `crates/opendb-operator/src/main.rs`: no change needed — the fetcher wiring
    is unchanged (`HttpRecoveryStatusFetcher` keeps its signature).
  - [x] Lot gate: `make lint` + `make test`
- [x] **Lot 3 — Operator decode tests against fixtures and old bodies**
  - [x] Decode the node fixtures plus hand-crafted old-version bodies; missing
    blocks, nested additive fields and mixed versions decode; required-field and
    type failures are reported; oversized headers or body refused while reading.
  - [x] Lot gate: `make lint` + `make test` + `make test-test-forward`
- [x] **Lot 4 — Final validation**
  - [x] `make check`, `make scope-check`, `make check-no-python`,
    `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`, one at a time under the locks.
  - [x] Report `.h2a/RAFT11D-REPORT.md`; `make clean-target` at the end.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
- [x] **Lot 5 — Review r1 fixes** (Helium review `.h2a/REVIEW-raft11d-helium.md`, verdict CHANGES: 0 P0, 1 P1, P2s)
  - [x] P1: streaming-refusal tests where the server keeps the socket open
    (header stall past the cap, body streamed in chunks without EOF), asserting
    `FetchError::Oversized("header")` / `Oversized("body")` return promptly,
    well before the timeout. Verified by temporarily replacing
    `read_bounded_response` with an unbounded `read_to_end` plus a post-check:
    the new streaming tests failed, then the bounded implementation was restored.
  - [x] Header read in bounded chunks with an incremental terminator scan
    (O(n) total instead of O(n²) byte-by-byte rescans); body read into a
    buffer capped at `MAX_STATUS_BODY_BYTES` plus a one-byte probe (no more
    `take(MAX+1)` geometric growth to ~2 MiB).
  - [x] HTTP status checked right after the header block, before any body byte
    is read: a non-200 answer fails as `FetchError::HttpStatus` even when its
    body is oversized or stalled.
  - [x] `OPENDB_STATUS_FIXTURES_REGENERATE` matches `"1"` only (any other value
    keeps the drift assertion active).
  - [x] `main.rs` logs the `FetchError` (pod, ip, error) before summarizing, so
    `Oversized`/`Decode` stay distinguishable from network I/O in the logs.
  - [ ] Timeout test (stalled mid-body server), exact-cap header boundary test
    (at cap accepted, cap + 1 refused), missing/mistyped-field tests for
    `walReplayCompleted`, `archiveMetadataReplayed` and
    `rangeCatalog.activeRangeCount`.
  - [ ] Stale doc comments fixed (fixture byte-for-byte claim, `rangeCatalog`
    default comment, fake-server `&'static str` comment).
  - [ ] Lot gate: `make lint` + `make test` + `make test-test-forward` +
    `make check` + `make scope-check` + `make check-no-python` +
    `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`.
