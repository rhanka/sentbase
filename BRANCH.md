# feat(raft): snapshot codec and projection iteration surface (ODB-RAFT-09a)

## Objective
Land lot ODB-RAFT-09a of the Raft snapshots design
(`docs/specs/2026-12-16-raft-snapshots-design.md`, section 12): the ODS1
format-v1 snapshot codec (encode from `SemanticReplay` parts to a writer,
streaming decode to a `SemanticReplay`, CRCs, bounded allocation per Rule
S-6), the read-only iteration surface and from-parts constructor on
`RowProjection`, the `Table`/`ProjectedTables` field classification
(UNVERIFIED-2), and the copy-on-write pin test (UNVERIFIED-1). Nothing in
this lot is reachable from production paths: no snapshot policy, no
building in the Raft loop, no purge, no transfer (later lots).

## Scope / Guardrails
- Scope limited to the paths below. Make-only workflow; branch work in
  worktree `tmp/raft09a` on branch `feat/raft-snapshot-codec`, based on
  `docs/raft-snapshots-design` (PR #108). Never push.
- Commits via `make commit` with selective `git add`; no AI/agent
  attribution (hook + CI).
- Zero Python (no python, python3, or any Python script, in any form).
  All new text in English.
- Clean-room: no pgrust code read. Never touch `.track`.
- Lock order for Rust builds: kiri fleet lock outside, sentbase Rust
  build lock inside, `DOCKER_CONTEXT=kiri` without `BUILDX_BUILDER`;
  one cargo build at a time; `TMPDIR=<worktree>/.h2a/tmp`.
- No new dependency (CRC-32 is implemented in the codec module with the
  same polynomial and parameters as the WAL `crc32fast` checksums).

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-consensus/src/raft/snapshot.rs`
  - `crates/opendb-consensus/src/raft.rs` (module declaration only)
  - `crates/opendb-storage/src/row_projection.rs`
  - `crates/opendb-consensus/src/raft/fixtures/snapshot-v1-golden.odsn` (golden test fixture)
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `Cargo.lock`
  - `rust-toolchain.toml`
  - `tools/**`
  - `tests/**`
  - `deploy/**`
  - `packages/**`
  - `admission/**`
  - `.github/**`
  - `.githooks/**`
  - `LICENSE`
  - `plan/**`
  - `spec/**`
  - `rules/**`
  - `docs/**`
  - `crates/opendb-common/**`
  - `crates/opendb-sql/**`
  - `crates/opendb-node/**`
  - `crates/opendb-operator/**`
  - `crates/opendb-storage/src/wal.rs`
  - `crates/opendb-storage/src/wal_writer.rs`
  - `crates/opendb-storage/src/jsonb.rs`
  - `crates/opendb-storage/src/lib.rs`
  - `crates/opendb-consensus/src/lib.rs`
  - `crates/opendb-consensus/src/commit_worker.rs`
  - `crates/opendb-consensus/src/forward.rs`
  - `crates/opendb-consensus/src/write_unit.rs`
  - `crates/opendb-consensus/src/not_leader_retry.rs`
  - `crates/opendb-consensus/src/raft/retained_log.rs`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `crates/opendb-storage/src/range_catalog.rs` (exception BR09a-EX1)
  - `crates/opendb-storage/src/archive_manifest.rs` (exception BR09a-EX1)
  - `crates/opendb-consensus/src/root_range.rs` (exception BR09a-EX1)
  - `crates/opendb-storage/src/commit_stream.rs` (exception BR09a-EX2)
- **Exception process**:
  - Declare exception ID `BR09a-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- BR09a-EX1: add missing accessors and from-parts constructors to
  `range_catalog.rs` (descriptor map accessor; validated from-parts
  constructor), `archive_manifest.rs` (validated from-parts
  constructor), and `root_range.rs` (`SemanticReplay` parts accessors
  and a from-parts constructor).
  Reason: the codec in `raft/snapshot.rs` must read the catalog
  descriptors and the `SemanticReplay` fields (projection ref,
  catalog/manifest `Arc`s, tail, last split/merge) and must build a
  `SemanticReplay` on decode; none of that is reachable today because
  the fields are module-private and the catalog has no descriptor
  enumeration. This is the spec section 12 "missing accessor" case,
  extended to `SemanticReplay` itself.
  Impact: additive `pub`/`pub(crate)` accessors and constructors only;
  no behavior change on any existing path, no signature changes.
  Rollback: revert the three accessor/constructor additions with the
  codec; nothing else depends on them in this lot.
- BR09a-EX2: widen `LegacyDeserializer` visibility in
  `commit_stream.rs` (`pub(crate)` -> `pub` on the struct, `new`, `end`).
  Reason: snapshot row/schema payloads carry `Value`s, and only the
  token-exact legacy deserializer decodes `Float64` and `Json` numbers
  without loss (`serde_json` parsing shifts some float tokens by 1 ulp,
  which the property round-trip caught; exact decimals require it by
  design, spec section 5.2). This is the same one-codec reuse the WAL
  decoder already performs.
  Impact: visibility only; no behavior change for existing callers.
  Rollback: revert the visibility widening and the codec's legacy
  decode path together.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft09a` on `feat/raft-snapshot-codec` from `docs/raft-snapshots-design`.
  - [x] Read `docs/specs/2026-12-16-raft-snapshots-design.md` sections 3, 4, 5, 12 (09a), 14, 15.
  - [x] Declare scope boundaries above and exception BR09a-EX1 before touching conditional paths.
- [x] **Lot 1 — Projection iteration surface (UNVERIFIED-1/2)**
  - [x] Field classification table for `Table`/`ProjectedTables`/`RowProjection` as a code comment.
  - [x] Read-only table iterator and from-parts constructor on `RowProjection` with key/generation/type validation.
  - [x] Accessors/constructors under BR09a-EX1 (catalog, manifest, `SemanticReplay` parts).
  - [x] Copy-on-write pin test: inserts/updates/deletes/DDL against a clone leave the pinned projection unchanged.
- [ ] **Lot 2 — ODS1 format-v1 codec**
  - [ ] `raft/snapshot.rs`: encode from `SemanticReplay` parts to a writer; streaming decode to a `SemanticReplay`; header/section/file CRCs; versioned header; caps checked before allocation (Rule S-6).
  - [ ] Module declaration only in `raft.rs`.
- [ ] **Lot 3 — Tests**
  - [ ] Golden-file test: fixed small state encodes to pinned bytes; golden decodes and re-encodes identically.
  - [ ] Property round-trip: random record streams -> rebuild -> encode -> decode -> encode, byte equality and `PartialEq`.
  - [ ] Corruption suite: every CRC flipped, truncation at each section boundary, oversized lengths/counts, duplicate sections, trailing bytes; peak allocation bounded by input length (wal.rs helper pattern).
  - [ ] Legacy `Value` edge cases: exact decimals, `JsonKey`.
- [ ] **Lot 4 — Final validation**
  - [ ] `make lint`, `make test`, `make check`, `make scope-check`, `make check-no-python`, `make check-attribution ATTRIBUTION_RANGE=origin/docs/raft-snapshots-design..HEAD` — one at a time.
  - [ ] Small atomic commits via `make commit`; report at `.h2a/RAFT09A-REPORT.md`; `make clean-target`.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.
