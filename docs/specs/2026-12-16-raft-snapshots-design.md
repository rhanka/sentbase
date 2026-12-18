# Raft snapshots and log compaction (ODB-RAFT-09)

Date: 2026-12-16 (revision r5b, 2026-12-18, see the [r5b disposition](#r5b-disposition))
Status: Lots 09a-09e are merged. Revisions r5 and r5b specify 09f/09g.
This branch changes documentation only.
Base: r1-r4 used `e13d4f1`. The r5 as-built record covers 09a-09e at
`41cfd3c` on `docs/raft-snapshots-design-r5`. Revision r5b checks the
review of `586d7c0` against that base and the ODB-RAFT-15 follow-ups
now on `origin/main` (`fe4281a`). The §12 prerequisites still apply.
Pinned consensus library: `openraft 0.10.2` plus `openraft-legacy 0.10.2`
(`Cargo.toml` requires `0.10`; `Cargo.lock` resolves both crates to `0.10.2`).
Revision r2 folds in a cross-family design review (7 P0 / 5 P1 / 4 P2) and a code
review of lots 09a-09c built on r1 (09a approved; 09b/09c changes requested).
Revision r3 folds in the round-2 review of r2 (four round-1 findings only
partial, plus new 2 P0 / 3 P1 / 2 P2). Revision r4 folds in the round-3
review of r3 (VERDICT: CHANGES with no P0 left: all round-1 and round-2
findings closed, one new P1 in the §10.1 gate predicates and two P2
precision items). Every finding was re-verified against
the sources before it changed this text; the disposition section near the end
lists each finding, its verdict, and where r2/r3/r4 address it. Revision r5
(2026-12-18) records owner decisions D-9 and D-10 closing OQ-1/OQ-2, specifies
the D-9 finalized-cluster mechanism for lot 09f (§9.2, §10.1, §12), and marks
where the merged 09a-09e code deviates from the r4 text (§12, "As-built
deviations (r5)"). Owner decisions D-1..D-8 (section 14) are unchanged.
Revision r5b accepts all five findings from the cross-family Hydrogen
review of r5 (three P1, two P2). It clarifies activation, startup,
voter confirmation, constructor defaults and status reporting. The
[r5b disposition](#r5b-disposition) records the source checks. D-9 and
D-10 stand.

## 1. Problem and goal

The root-range Raft group disables snapshots today, so two files grow without
bound and every restart replays all history:

(r5 note: the table below is the pre-ODB-RAFT-09 baseline at `e13d4f1` that
r1-r4 designed against. Lots 09a-09e have since merged and changed rows 1-7
in fixture/test builds; shipping builds still rest in the disabled mode
until 09f and ODB-RAFT-11. §12 records the as-built state per lot.)

| # | Fact on `main` (baseline `e13d4f1`) | Evidence |
|---|---|---|
| 1 | Snapshot building never triggers | `root_range_raft_config()` sets `snapshot_policy: SnapshotPolicy::Never` in `crates/opendb-consensus/src/raft.rs` |
| 2 | `SnapshotData` is `()` on the state machine, the builder and the network; build, install and send all return "root range raft snapshots are disabled in milestone 1" | `RaftStateMachine` / `RaftSnapshotBuilder` / `RaftNetworkV2::full_snapshot` impls and `snapshots_disabled_error()` in `raft.rs` |
| 3 | Prefix purge is refused in storage | `RaftLogStorage::purge()` returns the same error in `raft.rs` |
| 4 | Startup requires the unpurged retained log from index 0 through the exact `last_applied`, and rejects any purge marker or installed snapshot before mutating anything | `validate_persisted_state_matches_wal()` in `raft.rs` (§3.4 R1 of `docs/notes/raft-not-leader-forwarding-v2-2026-12-11.md`) |
| 5 | Every metadata persist rewrites the whole retained log, so each vote, commit advance, append and apply costs O(total log bytes) | `RootRangeRaftStoreState::persist()` -> `write_state_file_atomic()` -> `RetainedLog::write_state()` in `raft.rs` / `raft/retained_log.rs` (on-disk spans are copied, not re-encoded, but still copied) |
| 6 | The WAL is one append-only file with tail truncation only; no prefix reclamation exists | `Wal::truncate_and_sync(len)` in `crates/opendb-storage/src/wal.rs`; path fixed to `<data_dir>/root-range/commit.wal` in `root_range.rs` |
| 7 | A peer that asks for a snapshot gets a vote observation plus a `Fatal` refusal, so the leader backs off instead of resetting a chunk offset forever | `handle_peer_rpc()` `InstallSnapshot` arm in `raft.rs` |

Goal: bound the Raft log (`raft-state.json`), the WAL (`commit.wal`) and restart
time for the single root-range Raft group, and let a lagging follower or a new
learner catch up from a snapshot instead of the full history. The design keeps
the invariants of the forwarding design (§3.4 of the note above): Rule P
(fenced proposals), Rule N (ReadIndex barriers) and Rule D (WAL sync, metadata
sync, publish, then answer) do not change. Only the retention rule changes:
"require the unpurged log" becomes "require a verified snapshot plus the
retained suffix after it".

Non-goals for ODB-RAFT-09:

- No per-range Raft groups, no physical sharding, no second WAL per range.
  Sprint 4/5 ranges stay logical metadata inside the root stream
  (`docs/specs/2026-05-11-opendb-milestone-2-sprint-4-design.md`,
  `docs/specs/2026-05-12-opendb-milestone-2-sprint-5-design.md`).
- No object-storage snapshot upload/download. Archive pointers stay metadata
  (`ArchiveManifest`); peer-to-peer transfer is the only snapshot transport.
- No WAL payload codec change. The `ODW1` v1/v2 JSON framing stays as-is
  (`docs/roadmap/wal-framing-2026.md` decides a future binary codec separately;
  the snapshot format below does not depend on it).
- No production peer authentication. That stays ODB-RAFT-11. Snapshot transfer
  uses the existing Raft peer RPC ingress, with the same trust boundary as
  AppendEntries today (see §9, risk R-6).
- No change to standalone (non-Raft) mode. A `RootRange` on the `Local`
  proposal path keeps full WAL replay and never writes snapshot files.

## 2. Current state the design builds on

### 2.1 Files on disk (Raft mode)

Both files live in `<data_dir>/root-range/`:

- `commit.wal` — the canonical commit stream. Frames carry magic `ODW1`, a
  frame version (v1: one record per frame; v2: one Raft command group per
  frame with a `u32` record count), payload length and CRC-32
  (`crates/opendb-storage/src/wal.rs`). Full v2 frames cap at 16 MiB
  (`MAX_WAL_FRAME_LEN`). `CommitRecord::VERSION` is 2
  (`crates/opendb-storage/src/commit_stream.rs`).
- `raft-state.json` — one JSON document, format version 2
  (`RAFT_STORE_VERSION`), holding the retained log (`logs`), `vote`,
  `committed`, `last_applied`, `last_membership`, `current_snapshot`,
  `last_purged_log_id`, `applied_normal_count` (`A`), `applied_wal_len` (`W`)
  and the `rejections` map keyed by full log ID
  (`PersistedRootRangeRaftStoreState` in `raft.rs`). Replacement is atomic:
  write `<file>.tmp`, `sync_all`, rename, sync the parent directory
  (`write_state_file_atomic()`, `sync_directory()`).

### 2.2 In-memory applied state

Apply produces a `SemanticAppendSnapshot { wal_len, replay }` where
`SemanticReplay` holds the full SQL-visible state of the root range
(`root_range.rs`):

- `projection: RowProjection` — every table definition and live row
  (`crates/opendb-storage/src/row_projection.rs`);
- `range_catalog: Arc<RangeCatalog>` — range descriptors and routing
  (`range_catalog.rs`);
- `archive_manifest: Arc<ArchiveManifest>` — archive/recovery pointers
  (`archive_manifest.rs`);
- `count` (`A`), `tail: Option<(tx_id, ts)>`, `last_split`, `last_merge`.

`sql_state()` exposes `(projection, range_catalog, tail tx_id, wal_len)` to the
SQL layer. The Raft store publishes `(last_applied, A, W)` as one tuple on a
watch channel (`PublishedPrefix`, `publish()` in `raft.rs`), and
`RootRange::pin_semantic_snapshot()` returns the `Arc<SemanticAppendSnapshot>`
for exactly the published `W` via `cached_applied_projection(wal_len)`.
Readers, `replay*`, `wal_byte_len` and apply waiters all consume that tuple.

Two properties matter for snapshots:

- The pinned snapshot is already a consistent applied view. Cloning it is
  cheap at the top level (`RowProjection` wraps `Arc<ProjectedTables>` with
  one `Arc<Table>` per table; catalog and manifest are `Arc`s updated through
  `Arc::make_mut` in `apply_record_to_projection()`). Whether every
  `RowProjection::apply` path is copy-on-write per table was not fully verified
  in this lane; lot 09a must pin it with a test before the builder reads a
  pinned view concurrently with apply (see §5.1, UNVERIFIED-1).
- State can be rebuilt deterministically from records:
  `RowProjection::rebuild`, `RangeCatalog::rebuild` and
  `ArchiveManifest::rebuild` over the WAL prefix
  (`load_semantic_snapshot_from_wal()`). The snapshot codec gets an independent
  oracle for free: decode-and-compare against rebuild in tests.

### 2.3 Apply, publish and recovery contract (§3.4 S1-S5, R1-R3)

`apply_normal_entry()` runs S2 (pure disposition against the prefix at `A`,
`group_disposition()`), S3 (append the WAL group at `W` and sync), S4 (persist
`last_applied`, new `A,W` and any rejection in one metadata replacement) and
S5 (publish, then answer). S1 rebuilds the answer for a redelivered entry from
the retained entry plus the persisted rejection map. Startup runs R1 (stream
retained entries, recompute dispositions, strict-decode the WAL inside `W`),
R2 (`wal.truncate_and_sync(W)` discards the suffix unread) and R3 (make
metadata durable, `install_recovered_projection()`, publish). Snapshots must
slot into this contract without weakening it (§6, §8).

### 2.4 Consumers that assume unpurged history

- `RootRangeRaftHarness::wait_for_applied(floor, deadline)` waits for the
  published `last_applied` index, then requires
  `state.logs.id(floor.index) == floor`. After a purge that entry is gone, so
  every session floor at or below the purge point would fail with
  "session floor differs from retained Raft log". This backs
  `Session::wait_for_min_applied()` / `min_applied` in
  `crates/opendb-node/src/database.rs` (§3.9 of the forwarding note).
- S1 redelivery checks the retained entry bytes (`state.logs.read(index)`)
  before rebuilding a response.
- `validate_replay_sequence()` requires the first WAL record to equal the
  expected root bootstrap record for the configured replicas. A suffix-only
  WAL after rotation has no bootstrap record.
- `cached_applied_projection(wal_len)` keys the cache on exact `W` equality.
  WAL rotation changes what `W` means (§7.3).

### 2.5 openraft 0.10.2 snapshot surface (as pinned)

Verified against the vendored crate sources for `openraft 0.10.2` and
`openraft-legacy 0.10.2`:

- `RaftStateMachine::SnapshotData` lives on the state machine (moved from the
  type config in 0.10). Required methods: `applied_state()`, `apply()`,
  `try_create_snapshot_builder(force)` (the 0.10 entry point; the deprecated
  `get_snapshot_builder()` only backs its default impl), `install_snapshot(meta,
  snapshot)` and `get_current_snapshot()`. `RaftSnapshotBuilder::build_snapshot()`
  returns `Snapshot { meta, snapshot }`. `SnapshotMeta` now carries only
  `last_log_id` and `last_membership` (the 0.9 `snapshot_id` slot serializes
  empty and is ignored on read).
- **Every storage `Err` below stops `RaftCore`; none is retried by openraft**
  (re-verified in r2 — this is the single most load-bearing fact in this design).
  The state-machine worker always calls `try_create_snapshot_builder(false)` at
  runtime (`core/sm/worker.rs`); returning `None` yields `BuildSnapshotDone(None)`,
  which just clears the building flag (`engine/engine_impl.rs`), while any
  `Err(io::Error)` from `build_snapshot()`, `install_snapshot()` or
  `get_current_snapshot()` becomes a `StorageError` that
  `RaftCore::handle_state_machine_result` (`core/raft_core.rs`) turns into
  `Fatal::StorageError`, terminating the core. `RaftLogStorage::purge()` errors
  take the same `Fatal` path (`run_purge_log`). Section 3 Rule S-8 and sections
  6–8 exist to keep peer-caused and transient snapshot failures off these paths;
  only genuine local storage failure (the node can no longer persist anything,
  today's `apply_failed` posture) may reach them.
- `try_create_snapshot_builder(true)` — "must return `Some`" — is called in
  exactly one production place: `StorageHelper::get_initial_state()`
  (`storage/helper.rs`), at startup, when purged logs exist but
  `get_current_snapshot()` did not return a snapshot covering them; it `unwrap`s
  the `Option`, so `None` there panics. Runtime replication never force-builds:
  a leader that must send a snapshot reads `get_current_snapshot()` through the
  snapshot transmitter (`replication/snapshot_transmitter.rs`). r1's claim that
  replication requests `force = true` builds was wrong; section 6.1 is corrected.
- `RaftLogStorage::purge(log_id)` purges up to and including `log_id` and must
  not leave a hole. `get_log_state()` reports `last_purged_log_id`. The engine
  advances its in-memory purged cursor (`accept_purge`) *before* the storage
  call runs (`engine/handler/log_handler/mod.rs`), so a `purge` impl must never
  return `Ok(())` without actually purging, and policy refusals must never be
  expressed as purge errors (section 7.2). Policy purge computes its target as
  `snapshot.last_log_id.next_index() - max_in_snapshot_log_to_keep`
  (`calc_purge_upto`), so with the default keep of 1000 the argument is
  `L_s.index - 1000`, never `L_s` itself; only snapshot install and manual
  `trigger().purge_log()` purge through `L_s`. Install purges
  *unconditionally*: `FollowingHandler::install_full_snapshot`
  (`engine/handler/following_handler/mod.rs`) sets `purge_upto` to the
  snapshot's last log ID and queues `purge_log` immediately after queueing
  `install_snapshot`, so every successful install is followed at once by
  `purge(L_s)`, whatever the local build policy is. A `purge` that refuses
  merely because local *building* is switched off therefore crashes
  `RaftCore` on exactly the nodes that just caught up (rolling-upgrade
  phase 2, joining learners); section 7.2 forbids any build-switch gate in
  `purge` for this reason.
- `Config` carries `snapshot_policy` (`LogsSinceLast(u64)` or `Never`; 0 is
  rejected), `snapshot_max_chunk_size` (default 3 MiB),
  `max_in_snapshot_log_to_keep` and `purge_batch_size`. Defaults on `main` are
  openraft's, except `snapshot_policy` which is overridden to `Never`.
- `Raft::trigger().snapshot()` requests a manual snapshot and
  `trigger().purge_log(upto_index)` a manual purge. `SnapshotPolicy::Never`
  still allows manual triggers, which the byte-size watchdog in §6.1 uses.
- The network contract is `RaftNetworkV2::full_snapshot(vote, snapshot, cancel,
  option)`. The implementation owns fragmentation. It must return `Ok` only
  with the `SnapshotResponse` that `Raft::install_full_snapshot(vote,
  snapshot)` returned on the target; the leader records
  `snapshot.meta.last_log_id` as the target's match index from that response.
  Returning `Ok` for a merely staged snapshot corrupts replication state. A
  cancelled call may be dropped at any await and retried on the same `self`,
  possibly with a newer snapshot; a half-written connection must be discarded,
  never reused.
- `install_full_snapshot` panics on a snapshot inconsistent with the vote or
  with locally committed logs (forged/corrupt input). The receiver must
  therefore validate ordering before calling it, or isolate the call so a bad
  peer cannot take the process down (§8.2, risk R-5).
- The legacy chunk protocol stays available: `InstallSnapshotRequest { vote,
  meta, offset, data, done }` with the 0.9 wire layout (`meta` keeps
  `snapshot_id`), a `ChunkedSnapshotReceiver` extension trait that assembles
  chunks into a `SnapshotReceiverFactory` handle
  (`AsyncWrite + AsyncSeek`) and then calls `install_full_snapshot`. The root
  range already frames this exact request type
  (`RootRangeRaftRpcRequest::InstallSnapshot`), which is why §8 reuses its
  shape instead of inventing a third protocol.
- `RaftMetrics` exposes `snapshot` (last log ID in the latest snapshot) and
  `purged`, which §10 surfaces without new plumbing.

Membership note: nothing on `main` calls `change_membership` or `add_learner`.
The harness only exposes `initialize_cluster()` with the fixed initial member
set. A brand-new node therefore cannot join a running cluster today, snapshot
or not. §8.4 and decision D-5 scope what ODB-RAFT-09 does about that.

## 3. Design invariants

These extend Rules P/N/D. Every lot in §12 must preserve them; acceptance
tests name them directly.

- **Rule S-1 (exact prefix).** A snapshot describes exactly one applied
  prefix: full `last_applied` log ID `L_s`, membership at `L_s`, applied
  record count `A_s`, ID tail `(tx_id, ts)` and the materialized state after
  applying every normal entry up to `L_s` with its S2 disposition. No snapshot
  ever covers an uncommitted or unapplied entry. This keeps the Sprint 2
  boundary: recoverable only if it references an exact prefix of the canonical
  commit stream.
- **Rule S-2 (snapshot before purge).** No log entry or WAL byte is discarded
  until a snapshot covering it is durable (file synced, directory synced) and
  selected (the selecting metadata replacement is durable). Purge and WAL
  rotation are separate, later, idempotent steps; a crash between them leaves
  redundant bytes, never missing state.
- **Rule S-3 (one selection record).** `raft-state.json` stays the only
  selection record. Its v3 form (§7.1) names the current snapshot generation.
  Directory listing order, timestamps and peer-supplied IDs never select a
  snapshot. Orphan snapshot files are reclaimed only after the selected
  generation validates at startup, under exclusive ownership of the data dir.
- **Rule S-4 (publish atomically).** Building or installing a snapshot never
  mutates the published tuple in place. The new `SemanticAppendSnapshot`,
  `A/W` bases and `PublishedPrefix` swap in one step under the store mutex,
  after durability. Readers keep seeing either the old complete prefix or the
  new one. Rule D ordering (durable, publish, answer) is unchanged.
- **Rule S-5 (floors survive compaction).** A session floor (`min_applied`)
  at or below `L_s` is satisfied by the snapshot itself: once the snapshot is
  installed locally, `wait_for_applied(floor)` succeeds without the retained
  entry. A floor above `L_s` keeps today's retained-entry equality check on
  the suffix. A floor that names a different full log ID at an index still in
  the suffix keeps failing; a floor inside the purged prefix can no longer be
  byte-compared, and §8.5 defines why index comparison is sufficient there.
- **Rule S-6 (bounded everything).** Snapshot build, transfer, decode and
  install stream with fixed scratch bounds independent of database size
  (one chunk buffer, one table at a time on encode; one section at a time on
  decode). No length or count from disk or wire is trusted for allocation
  before it is checked against a cap and against the remaining file/frame
  length, matching the R1 decoder discipline.
- **Rule S-7 (disabled stays a valid mode).** With snapshots *not
  permitted* in this process (the D-6 gate, §9.2/§10.1), behavior is
  `Never` policy, no new snapshots, no binary receiver and the pre-lot
  `InstallSnapshot` refusal. Startup validates the §9.2 latch and still
  loads any selected v3 snapshot. With snapshots permitted but
  local *building* switched off (`OPENDB_RAFT_SNAPSHOTS=off`), the node
  still builds and sends nothing, but the receiver, install, snapshot-aware
  startup and the purge that openraft queues immediately after an install
  (§2.5) stay live; "builds off" must never mean "purge refused" (§7.2).
  From 09f (D-9, §9.2/§10.1) "builds off" also covers *permitted,
  build-configured, but not yet finalized*: local builds and sends stay
  inactive until every voter is confirmed snapshot-capable, while the
  receiver, install, snapshot-aware startup and install-driven purge stay
  live exactly as above. Finalization never gates purge or install.
  Each build lot keeps both modes working, so every lot is independently
  mergeable and revertible.
- **Rule S-8 (snapshot failure is never fatal).** No snapshot build, purge, or
  install error caused by a peer, by transient disk pressure (`ENOSPC` while
  staging one snapshot), or by policy (D-3) may reach openraft as an `Err` on
  `build_snapshot()`, `install_snapshot()`, `get_current_snapshot()`, or
  `purge()` — in 0.10.2 each of those stops `RaftCore` (§2.5). Builds run in a
  store-owned background task and reach openraft only as an already-durable
  file (§6.3); received snapshots are fully validated before
  `install_full_snapshot` is called (§8.2); D-3 suppresses builds instead of
  failing purge (§7.2, §9.2), and `purge` itself carries no configuration
  gate at all — it executes whenever a durable selection covers its
  argument, including the purge openraft queues immediately after an
  install on a node whose own builds are off (§2.5, §7.2) — and, from 09f,
  the D-9 finalized flag joins the list of things `purge` and
  `install_snapshot` must never read (§9.2 re-verifies this); WAL rotation
  failures before its WAL rename degrade to "log bounded, WAL not yet
  rotated", never to a purge or apply error (§7.3). The only
  snapshot-path failures allowed to stop the node are local persistence
  failures of already-validated state — the node can no longer persist
  anything, which is today's `apply_failed` posture, not a new failure class.
  This matches how etcd and TiKV treat snapshots: in etcd a failed snapshot
  send is reported back to raft as a snapshot status and retried while the
  member keeps serving, and in TiKV snapshot generation runs in a worker pool
  whose generation/send errors are logged and retried without stopping the
  raftstore. In both systems a snapshot is a catch-up aid; only corruption of
  the primary store is fatal. openraft 0.10.2 gives us no status-report
  channel for build failure, so §6.3's background-build-plus-handoff is how
  the same posture is obtained here.

## 4. Snapshot contents

### 4.1 What must be captured

The snapshot is the materialized state machine state at `L_s`, i.e. everything
needed so that a node with an empty (or older) data directory can, after
install, (a) answer `applied_state()` with `(L_s, membership)`, (b) publish
the same `SemanticAppendSnapshot` the builder saw, and (c) apply the next
entry `L_s + 1` through the unchanged S2-S5 path. Concretely:

| Field | Source on `main` | Why it is required |
|---|---|---|
| `last_log_id = L_s` (full: term, leader node, index) | `RootRangeRaftStoreState::last_applied` | openraft `SnapshotMeta`; defines the purge point and the replication resume point |
| `last_membership` at `L_s` | `RootRangeRaftStoreState::last_membership` | openraft `SnapshotMeta`; a learner restored from snapshot must know the voter set without the membership entries |
| `applied_normal_count = A_s` | `applied_normal_count` | `base_records` checks and `apply_normal_entry` prefix-length checks continue from `A_s` |
| ID tail `(tx_id, ts)`, `last_split`, `last_merge` | `SemanticReplay::{tail, last_split, last_merge}` | ID stamping (`stamp_group_ids`) and strictly-increasing validation continue without the prefix records |
| Bootstrap replica node IDs | `RootRange::bootstrap_replica_node_ids` | `expected_bootstrap_record()` validation for any later full replay; also detects installing a snapshot from a different cluster incarnation |
| Materialized tables: per table, column definitions, constraints/indexes as held by `RowProjection`, table generation, `legacy_json_keys`, and every live row (physical key plus column values) | `SemanticReplay::projection` | The SQL-visible data. Dead history (updated/deleted row versions, dropped tables) is exactly what compaction drops. `legacy_json_keys` (below) decides how stored keys are validated and how future duplicate-PK checks behave |
| `next_table_generation` | `RowProjection::next_table_generation` (`last_table_generation()`) | COPY guards and forward catalog generations must not reuse a generation after restore |
| Range catalog state | `SemanticReplay::range_catalog` | Routing and descriptor validation. r1 wrongly claimed `Serialize`/`Deserialize`: `RangeCatalog` itself derives neither (only `RangeDescriptor` does) and its fields are private, so the codec serializes validated parts (descriptors, active IDs, split/merge history) and rebuilds through a `from_snapshot_parts` constructor that re-checks the catalog invariants (§4.3) |
| Archive manifest state | `SemanticReplay::archive_manifest` | Archive/recovery pointers. Same correction: `ArchiveManifest` derives neither serde trait; the codec serializes the pointer lists and rebuilds through `from_snapshot_parts` (§4.3) |
| Format pins: snapshot format version, `CommitRecord::VERSION` the state was built under, raft store version | constants in `raft.rs` / `commit_stream.rs` | Refuse, rather than misread, a snapshot from an incompatible binary (§9) |

What is deliberately **not** in the snapshot:

- The WAL prefix bytes. Storing them would move bytes instead of reclaiming
  them; see the rejected alternative in §4.2.
- The rejection map entries at or below `L_s`. After install, openraft never
  redelivers entries at or below `last_applied` for apply, so S1 never needs
  their reasons. Entries above `L_s` cannot exist at build time by definition.
  Lot 09d must still prove this with a redelivery test across the purge point
  (§12), because restart replays the committed-but-unapplied suffix through
  `apply()`.
- Vote and committed index. Those are log-storage state, not state-machine
  state; openraft keeps them in `raft-state.json` across install. A fresh
  learner starts with no vote, which is correct.
- Session state, prepared statements, transaction buffers. Sessions do not
  survive restart today either (`Session` in `database.rs` is per-connection).
- Derived caches. The SQL layer rebuilds from `sql_state()` on the published
  snapshot, same as after startup recovery today.

### 4.2 Why materialized state, not a WAL copy

Two candidate payloads were considered:

| Criterion | WAL-prefix copy (bytes `WAL[0, W)`) | Materialized state (this design) |
|---|---|---|
| Disk reclaimed by purge + rotation | Raft log only; WAL bytes move into the snapshot file, total unchanged | Both logs; dead row versions and dropped objects disappear |
| Restart / install cost | O(prefix) replay through `rebuild`, same as today | O(live state) decode; no per-record semantic validation of history |
| New code | File copy plus header; reuses strict WAL decode | New versioned codec over `RowProjection` internals |
| Correctness oracle | Existing R1 verification unchanged | Must prove decode(build(state)) equals `rebuild(prefix)`; the rebuild path serves as the test oracle |
| Bounds restart time (task goal) | No | Yes |

The task requires bounding restart replay as well as disk, so the WAL copy
fails the goal even though it is cheaper to build. The design therefore
specifies the materialized payload as the ODB-RAFT-09 target. As a sequencing
device only, lot 09b may first ship the transfer/purge machinery with the
payload produced by the same section writer fed from a rebuild (identical
bytes contract, different producer), so no lot has to change the wire or disk
format twice. Decision D-1 records this for the owner.

### 4.3 Encoding the projection without a second source of truth

`RowProjection`, `RangeCatalog` and `ArchiveManifest` have no `Serialize`
derive on `main` (re-verified in r2; r1's parenthetical was wrong — only leaf
types such as `RangeDescriptor` and the pointer structs derive serde traits,
and both containers keep private fields). The codec therefore needs a
read-only iteration surface on the projection: tables in name order
(the backing store is a `BTreeMap`, so iteration is already deterministic),
and per table its columns, constraints, generation, `legacy_json_keys` and
rows in physical-key order — plus parts accessors on the catalog and manifest.
Lot 09a adds that surface as `pub(crate)` iterators plus `from_snapshot_parts`
constructors that build each container from decoded parts while re-running the
internal invariants `apply` maintains (key encoding; generation assignment is
*not* re-run: generations are restored verbatim; for the catalog, the
parent-graph and active-sibling invariants; for the manifest, per-pointer
shape invariants, with cross-pointer conflict checks completed by the 09a
follow-up in §12 before peer installs ship). The decoder must reject, before
publishing anything: duplicate tables/keys, unknown column types, a
`next_table_generation` below any restored generation (the counter holds
the last assigned generation, so equality with the newest restored table
is the normal shape — the built 09a check; r2's "not greater than every"
would have rejected it), and —
keyed on the per-table `legacy_json_keys` flag — bad row keys: when
`legacy_json_keys` is false, every stored physical key must re-encode exactly
to the projected key under the table's key columns; when it is true (the table
holds migrated legacy records whose physical keys were written before semantic
JSONB key encoding, `row_projection.rs`), the stored key must instead
*normalize* to the projected key, keys must be non-empty and well-formed, and
no two stored keys may project to the same key. r1 specified only the strict
rule and omitted the flag from the format, which would have rejected valid
snapshots of migrated clusters and silently broken duplicate-PK checks after
restore (`has_primary_key_conflict` consults the flag). Lot 09a as built
already carries the flag and this two-branch rule, so r2 documents the frozen
as-built format; no 09a format change is needed. These checks mirror the
strictness of `validate_entry_envelope()` in `retained_log.rs`: validate the
envelope while streaming, with bounded scratch, and fail before mutation.

UNVERIFIED-2: the full set of per-table internal state (reservations in
`ProjectionReservations`, secondary structures) was not enumerated
field-by-field in this lane. Reservations are runtime-only (they belong to
open transactions) and must decode as empty; lot 09a starts by listing every
field of `Table`/`ProjectedTables` and classifying it as persisted or
runtime-only, with a round-trip equality test as the gate. If a field cannot
be classified safely, that is a stop-and-report for the lot, not a guess.

## 5. On-disk snapshot format

### 5.1 File layout

One generation is one file plus its selection in `raft-state.json`:

```text
<data_dir>/root-range/
  commit.wal                  (active suffix after rotation; full WAL before first snapshot)
  raft-state.json             (v3 selection + retained suffix log; see §7.1)
  snapshot-00000000000000000123.odsn        (generation: covered index, zero-padded)
  snapshot-00000000000000000123.odsn.tmp    (build/receive staging, same directory)
```

The file name carries the covered log index for operator visibility only;
Rule S-3 forbids selecting by name. Staging files always use the `.tmp`
suffix in the same directory, so rename stays on one filesystem, matching
`temp_state_path()` today. Directories per generation were rejected: a single
file keeps the `SnapshotData` handle a thin file wrapper (§5.3), keeps the
fsync checklist short, and matches the openraft guidance that the transport
prepares a private receive target and the state machine owns durable
publication.

### 5.2 Byte format (format version 1)

Little-endian integers, CRC-32 (IEEE, the same parameters as the `crc32fast`
WAL frame checksum) over explicitly named byte ranges. No new dependency:
`crc32fast` is a workspace dependency of `opendb-storage` but not of
`opendb-consensus`, so the codec carries a small local CRC-32 implementation
pinned against the IEEE check vector (as built in 09a) instead of widening the
consensus crate's dependency list. Payloads reuse the existing serde JSON leaf
types (`StoredMembership`, `RangeDescriptor`, the archive pointer structs,
`ColumnDefinition`, `Value`) inside codec-owned parts payloads for the three
containers (§4.3), so 0.9/0.10 `SnapshotMeta` wire compatibility and strict
`deny_unknown_fields` behavior carry over; only the framing (magic,
lengths, CRCs, section kinds) is binary.

```text
offset  size  field
0       4     magic "ODS1"
4       2     format_version (u16, = 1)
6       2     reserved (u16, = 0; nonzero is an error in v1)
8       4     header_len (u32, bytes of header JSON; cap 1 MiB, see §10)
12      4     header_crc32 (over bytes 0..12 || header JSON)
16      H     header JSON (SnapshotHeader, below)
16+H    ..    sections until EOF-12, each:
                1   section_kind (1=catalog, 2=manifest, 3=table_schema, 4=table_rows, 5=end)
                4   section_len (u32, payload bytes; cap 16 MiB per section)
                4   section_crc32 (over kind || len || payload)
                N   payload
EOF-12  8     total_len (u64, whole file length; must equal file size)
EOF-4   4     file_crc32 (over all preceding bytes)
```

`SnapshotHeader` (JSON, `deny_unknown_fields`):

- `format_version`, `commit_record_version`, `raft_store_version`
- `last_log_id` (full log ID, same serde shape as in `raft-state.json`)
- `last_membership` (`StoredMembership`)
- `applied_normal_count` (`A_s`), `tail_tx_id`, `tail_ts`,
  `last_split`, `last_merge`, `next_table_generation`
- `bootstrap_replica_node_ids`
- `table_count`, `row_count` (totals; decoder cross-checks while streaming)
- `builder_node_id`, `built_at_log_index` (diagnostics only; never trusted)

Sections: exactly one catalog (catalog parts payload, §4.3), exactly one
manifest (manifest parts payload), then per table one `table_schema`
(name, columns, constraints/index metadata, generation, `legacy_json_keys`)
followed by one or more `table_rows` sections (each a JSON array of
`{key, values}` entries in physical-key order, split so one section stays
under the 16 MiB cap — the same cap discipline as v2 WAL group frames), then
one `end` section with final table/row counts. `legacy_json_keys` is a
required field of the frozen v1 `table_schema` payload (`deny_unknown_fields`,
no serde default; 09a's golden fixture already pins it), and §4.3 defines the
decode rule it selects. Unknown section kinds, out-of-order sections,
duplicate catalog/manifest, count mismatches and any trailing byte are
errors. The decoder validates every length against the remaining file length
before allocating (Rule S-6), streams section by section, and builds the
replacement `SemanticReplay` off to the side; nothing publishes until the
`end` section and the file CRC verify. One format-v1 limit to state plainly:
the catalog, manifest and each `table_schema` are single sections, so a state
whose split/merge history, pointer lists, or one table's schema serializes
past 16 MiB — or a single row whose entry alone exceeds the cap (possible
only by accumulating wide columns across many updates, since one command is
capped at 15 MiB) — fails encoding with a clean "section exceeds cap" error.
Under Rule S-8 that is a non-fatal build failure (counted, retried, alarmed),
never a truncated snapshot; multi-section continuations for these payloads
are deferred to a format v2 (§12, deferred list).

Two format consequences to state plainly:

- Row payloads reuse the `Value` JSON encoding, so a snapshot is larger than
  a future binary encoding would be. That is accepted for v1: correctness
  reuses one codec (`Value`, exact-decimal `JsonKey` handling included)
  instead of forking a second one. A format v2 can switch the row section
  payload codec behind the same section framing (see the `WalCodec`
  direction in `docs/roadmap/wal-framing-2026.md`). No compression in v1.
- The file has no internal index; install is a single sequential pass. Point
  lookups into a snapshot file are never needed: it is either streamed to a
  peer or decoded whole at install/startup.

### 5.3 `SnapshotData` handle

`SnapshotData` is one wrapper type for the state machine, the builder and the
network (`RaftStateMachine::SnapshotData` and `RaftNetworkV2::SnapshotData`
must denote the same handle type in 0.10 — r1's lot text named only two of the
three sites; all three change in 09b, as the built 09b already does for the
raw file type):

```text
struct SnapshotFile {
    file: tokio::fs::File,          // positioned at offset 0 when lent for reading
    loan: Option<SnapshotLoan>,     // Some for a lent generation, None for receiver staging
}
```

`SnapshotFile` forwards `AsyncRead + AsyncWrite + AsyncSeek + Unpin` to the
inner file, which also keeps the door open to the legacy
`SnapshotReceiverFactory` shape — but §8.1 keeps the existing custom network
instead of adopting the legacy `Adapter`, because the root range already
hand-rolls `RaftNetworkV2` with its own frame budget logic
(`TcpRaftNetwork::append_entries` prefix splitting) that the adapter would
replace wholesale. r1 specified a bare `tokio::fs::File`; the built 09b showed
why that cannot honor the lifetime rule below — a bare file carries no place
to release the loan, its `loans` counter only ever incremented, and handles
were opened *after* dropping the store mutex, so a concurrent build could
unlink the target first and turn `get_current_snapshot` into a fatal `ENOENT`
(§2.5). The wrapper plus these two rules close that whole class:

- **Open under the lock, lend the handle.** Every path that lends a generation
  (`get_current_snapshot`, the prebuilt-builder handoff in §6.3, the
  idempotent-rebuild fast path) opens the `std::fs::File` while holding the
  store mutex and while the generation's loan count is already incremented,
  then converts it to `tokio::fs::File`. No path opens by path after releasing
  the mutex, so unlink can never race an open. If the open itself fails, the
  loan increment is rolled back before the error propagates, and the error is
  a genuine storage failure (Rule S-8), never a lifecycle artifact.
- **RAII loan release.** `SnapshotLoan` holds an `Arc` to the generation's
  loan counter (`AtomicUsize`, so `Drop` never needs to await the store
  mutex). On drop it decrements; a retired generation whose count reaches
  zero becomes unlink-eligible. Unlink itself happens only under the store
  mutex — at the next selection change (B6) and in the startup orphan sweep
  (R3') — never from `Drop`, and never for the selected generation. On POSIX
  an unlink of a still-open file would be safe for existing handles, but the
  design does not rely on it: selection changes first, loans drain, then the
  retired file goes. The receiver path uses `loan: None` for its staging file
  (§8.2); the loan is created only when a durable generation is lent out.

## 6. Building a snapshot without stopping writes

### 6.1 Trigger policy

Three triggers, checked in this order; all are subject to the master enable
switch (§9):

1. **openraft entry-count policy.** `SnapshotPolicy::LogsSinceLast(N)` with
   `N` from configuration (§10). From 09f the operator arm configures
   this policy and byte accounting even while builds await confirmation.
   Openraft compares the committed next index with `N` plus the greater
   of the last snapshot and last queued policy attempt (next indices).
   A deferral still spends that window (§6.3). One entry can carry a
   15 MiB command (`MAX_RAFT_COMMAND_LEN`), so entry count alone cannot
   bound bytes.
2. **Application byte watchdog.** The store tracks retained-log bytes plus
   WAL suffix bytes since `L_s` (both already known to the store: the
   persisted document size class and `applied_wal_len - wal_unrotated`,
   §7.1). Crossing a configured byte threshold asks for a snapshot —
   legal even under `SnapshotPolicy::Never`, which is why lots before 09f
   can exercise the whole pipeline while the automatic policy stays off.
   The check runs inside `apply()` after publish, never inside the
   proposal lane, but `apply()` cannot call `raft.trigger().snapshot()`
   itself: the store holds no `Raft` handle (the state-machine type is part
   of the store, §6.3 B6). It therefore only records a coalesced
   `watchdog_pending` flag under the store mutex and wakes a `Notify`; the
   harness forwarder (§6.3 B6) performs the trigger but never clears the
   flag itself — the store clears it under the same mutex only when a
   trigger actually spawns a build, when a selection makes it stale (§6.3
   B5 or install), or on a preflight failure while builds are active.
   A disabled Case 3 preserves the flag for activation (§9.2).
   The watchdog is edge-triggered with a failure cooldown, not a per-apply
   level signal: it signals once when the byte count crosses the next
   armed level (initially the configured threshold past `L_s`); a
   successful selection resets the count and re-arms at one threshold past
   the new `L_s` (§6.3 B5 *assigns* `watchdog_pending = (post-selection
   bytes >= byte_threshold)` and records the arm as already fired iff that
   holds — a full threshold accrued during the encode, including one that
   accrued after Case 3 cleared the flag for a watchdog-triggered build,
   sets the flag for an immediate next build); after a background build failure (e.g. `ENOSPC`) it
   re-arms one full threshold past the failure-point count, so a doomed
   encode is retried as the log keeps growing (and by the
   `LogsSinceLast` window when the policy is on) instead of being
   respawned by every subsequent `apply()`. If writes stop right after a
   failure, the alarm on `/status` (F-1) is the retry prompt until the
   next write, policy window, or manual trigger.
3. **Manual.** `raft.trigger().snapshot()` (tests, the byte watchdog, an
   operator path later). openraft forwards it to the same
   `try_create_snapshot_builder(false)` call as the policy trigger
   (`raft/trigger.rs`), so manual requests get exactly the §6.3 treatment —
   including a `None` deferral while a background build runs. Replication is
   *not* a build trigger in 0.10.2: a follower below the purge point is served
   from `get_current_snapshot()` (§2.5), which Rule S-2 guarantees is populated
   before anything it needs can be purged. The one `force = true` caller is
   startup's `get_initial_state()` (§6.4).

Only one build runs at a time per node (a store-owned build slot). A trigger
that fires during a build records the newest applied index seen and is
re-evaluated when the build finishes, instead of queueing a second encode of
nearly the same state. While any voter is marked snapshot-incapable (D-3,
§9.2), all three triggers are suppressed before they start a build — that,
not a purge refusal, is the D-3 mechanism. From 09f the same suppression
point also enforces D-9: until the cluster is finalized (§9.2), all three
triggers are suppressed before they start a build, with the
incapable-voter suppression kept as the damage limiter after finalization.
(As built at 09e, neither suppression exists yet: `SnapshotPolicy` is still
`Never`, `snapshot_byte_threshold` rests at `0` so the watchdog flag is
never actionable, and builds start only from the manual trigger when the
runtime gates allow it. The flag plumbing in §6.3 is merged; the arming
accounting, the policy wiring and both suppressions land in 09f.)

### 6.2 Consistent view

Pinning (step B1 in §6.3) takes the store mutex only long enough to read
`(last_applied, last_membership, A)`, the current `wal_base` (§7.1), and pin
the matching applied view `Arc<SemanticAppendSnapshot>` through the same path
readers use (`cached_applied_projection` on the published watermark, §8.5).
It records the *absolute* WAL boundary of the pin,
`wal_abs_s = wal_base.wal_abs_offset + pinned.wal_len`, under the same lock;
absolute offsets stay meaningful across any rotation that runs while the
encode proceeds, where the pinned file-relative `wal_len` would go stale.
The mutex is then released and the encode streams sections from the pinned
view on a blocking task (`spawn_blocking`, as `RetainedLog::load` and
`write_state_file_atomic` already do for file work). Apply proceeds
concurrently: it clones-and-mutates its own working snapshot
(`semantic_snapshot_for_append()` clones the pinned value;
`apply_record_to_projection` uses `Arc::make_mut` for catalog/manifest), so
the builder's view stays at `L_s`.

UNVERIFIED-1 (from §2.2): `RowProjection::apply` must be copy-on-write at
table granularity for the pinned view to stay immutable while apply runs.
The structure (`Arc<ProjectedTables>`, `Arc<Table>` entries) points that
way, but this lane did not read every mutation path in
`row_projection.rs` (2,884 lines). Lot 09a therefore starts with a test that
pins a snapshot, applies inserts/updates/deletes/DDL against a clone, and
asserts the pinned projection is byte-identical under the new encoder. If
any path mutates shared state in place, 09a fixes that path to `Arc::make_mut`
semantics before any builder ships — that fix is in-scope for 09a and is the
kind of same-root-cause place that must not be left as a finding.

### 6.3 Background build with prebuilt handoff (crash points B1-B6)

r1 ran B1-B6 inside `build_snapshot()` and returned `Err(io::Error)` on
failure, expecting openraft to retry. In 0.10.2 that error is
`Fatal::StorageError` (§2.5): one `ENOSPC` during encode would stop the node,
and disk pressure shared by all voters could stop every core at once. The
built 09b's mitigation — deferring only builds whose staging file cannot be
*created* — still left every mid-encode, sync, verify and rename failure on
the fatal path, and its writability probe even reported success on
`AlreadyExists` without testing writability. Two conductor alternatives were
considered and rejected: a free-space precheck alone (kept below as preflight,
but an estimate cannot close the race with concurrent WAL growth), and
"return the previously selected generation when the new build fails" (there
may be no previous generation; it reports success for a build that did not
happen; and on the startup `force` path it could hand back a snapshot that
does not cover the purged logs). r2 therefore inverts the flow: **all fallible
work happens in a store-owned background task, and the builder openraft
receives has nothing left that can fail.**

`try_create_snapshot_builder(false)` (the only runtime entry, §2.5) never
blocks the state-machine worker and implements this state machine under the
store's build slot:

1. **Completed slot populated** — a finished background build left
   `(meta, generation_index)` there. Take it (firing the
   `completed_drained` signal the B6 forwarder waits on), open the
   generation file under the store mutex with its loan incremented (§5.3),
   and return
   `Some(PrebuiltBuilder { meta, file: SnapshotFile })`.
   `watchdog_pending`, if set, is left untouched: handing out the completed
   snapshot consumes no watchdog request, and openraft's building flag is
   still set at this point (it clears only when `RaftCore` processes the
   spawned `build_snapshot()` task's `BuildSnapshotDone(Some(meta))`), so
   any watchdog trigger the forwarder sends on this drain can still be
   dropped — which is why the flag must survive it (§6.3 B6).
   `PrebuiltBuilder::build_snapshot()` performs no I/O at all: it moves the
   pre-opened handle (fresh, at offset 0) into `Snapshot { meta, snapshot }`
   and returns `Ok`. There is no encode, no open-by-path and no seek left to
   fail, so the §2.5 fatal path is unreachable from a build.
2. **Build already running** — return `None` immediately.
   openraft records `BuildSnapshotDone(None)` and clears its building flag;
   apply is untouched. The running build's completion (step B6 below)
   re-triggers openraft, so the deferral costs no extra `LogsSinceLast`
   window. Both pending requests (§9.2) survive cases 1 and 2.
3. **Idle** — check `snapshot_build_enabled()` first. If false, record
   the reason and return `None` without clearing `watchdog_pending` or
   `activation_pending`, moving the failure re-arm or consuming a fixture
   permit. B6 ignores pending work while inactive. In 09e this branch
   clears the byte flag. That must change before 09f arms it.
   When active, require a healthy store, `last_applied` ahead of the
   selection, the §10 free-space floor and staged-size budget. On failure
   record `lastError`, consume both requests with the §6.1 failure re-arm
   and return `None`. On success pin B1, consume both requests under the
   mutex, spawn B2-B5 and return `None`. Only a spawn may spend a test
   permit (§12 ODB-RAFT-16).

All build steps run without the store mutex except B1's pin and B5's
selection:

- B1. Pin `(L_s, membership, A_s, wal_abs_s, Arc<SemanticAppendSnapshot>)`
  under the store mutex (§6.2); release it. If `L_s` equals the
  already-selected snapshot's `last_log_id` *as a full ID*, skip the build:
  the selected generation already answers `get_current_snapshot()`, and
  reporting the same meta again would be ignored by the engine anyway.
- B2. Encode to `snapshot-<index>.odsn.tmp`: header, catalog, manifest, per
  table schema+rows in deterministic order, end section, trailer. Chunked
  writes with one reused buffer (Rule S-6), staged bytes counted against
  `OPENDB_RAFT_SNAPSHOT_MAX_BYTES` (§10). Encoding reads only the pinned
  view.
- B3. `sync_all` the staging file. Then self-verify cheaply: re-read header
  and trailer, check CRCs and counts. (Full decode-compare against rebuild is
  a test oracle, not a runtime step.)
- B4. Rename staging to `snapshot-<index>.odsn`; sync the parent directory
  (`sync_directory()`, existing helper). The generation is now durable but
  not yet selected.
- B5. Take the store mutex and select, in this order:
  1. *Supersede check.* Require `last_applied >= L_s` (full-ID order) and
     `current_snapshot.last_log_id < L_s` and `last_purged_log_id < L_s`. The
     r1 check (`last_applied` only) let a slow encode overwrite a newer
     snapshot installed from the leader (§8.3) backwards; openraft's engine
     would ignore the regression, but our persisted selection and startup
     decode would not. If the check fails, this build lost the race: unlink
     the new generation file (unless its path *is* the selected generation's
     path — same index installed concurrently; B4's atomic rename already
     swapped in an equivalent encoding of the same prefix, so keep the file),
     clear the build slot, and exit silently. No completed slot, no error.
  2. *Persist before publishing.* Build the candidate v3 document
     (`current_snapshot`, `snapshot_base` with `wal_abs_offset = wal_abs_s`,
     rejections pruned to indices `> L_s.index` per §7.2) and persist it
     through `write_state_file_atomic` *without* mutating the in-memory
     selection first. The built 09c mutated `current_snapshot` /
     `snapshot_base` / `store_version` and then persisted, so a pre-rename
     failure left memory ahead of disk for a later unrelated `persist()` to
     flush. On `Ok`, swap the candidate into memory under the same lock hold.
     On `Err`: if the rename inside the atomic write already committed and
     only the directory sync failed, the outcome is ambiguous — set
     `apply_failed = true` (the store requires recovery, F-10) rather than
     guess; if the failure is provably pre-rename, discard the candidate,
     leave memory untouched, record the build failure, and exit. Either way
     openraft is never notified: this all runs in the background task.
     `write_state_file_atomic` must therefore report which side of the rename
     a failure fell on (§12 names this for the 09c rework).
  3. Register the generation (§5.3), set
     `wal_unrotated = wal_abs_s - wal_base.wal_abs_offset` (derived, §7.1;
     `>= 0` because rotation never passes the selected boundary), store
     `(meta, generation_index)` in the completed slot, and settle the
     watchdog under the same lock hold: re-arm one threshold past the new
     `L_s` (§6.1) and *assign* `watchdog_pending = (byte_threshold > 0 &&
     bytes_since_selection >= byte_threshold)`, recording the
     new arm as already fired iff that holds and waking the watchdog
     `Notify` when it is `true` (this selection already covers the crossing
     that set the flag). A full threshold accrued during the encode sets
     the flag even when Case 3 already cleared it for a watchdog-triggered
     build, so the next build starts as soon as this one is handed out
     instead of waiting for another threshold. A conditional clear of an
     already-set flag would lose the watchdog-triggered case; never
     clearing would spawn a redundant immediate rebuild whenever a
     crossing raced the encode. (r4 review P2-1, applied by the conductor.)
- B6. Retire the previously selected generation per §5.3 (unlink-eligible once
  its loans drain), clear the build slot, and nudge openraft until it
  takes the result. The store cannot hold the `Raft` handle (the state
  machine type is part of it), so the harness owns one forwarder task,
  spawned right after `Raft::new`, driven by store-level state rather than
  by a one-shot wakeup. A single `Notify` + single
  `raft.trigger().snapshot()` (r2) can lose the build: `RaftCore`'s
  runtime loop (`core/raft_core.rs`) processes `RaftMsg` — which carries
  `ExternalCommand::Snapshot` — *before* pending notifications, so a
  trigger that arrives while the `BuildSnapshotDone(None)` for case 3's
  deferral is still queued reaches `SnapshotHandler::trigger_snapshot`
  (`engine/handler/snapshot_handler/mod.rs`) with the building flag still
  set and is dropped; the queued notification then clears the flag with
  nothing left to pull the completed slot. Under `SnapshotPolicy::Never`
  that stalls until a manual trigger, and under `LogsSinceLast` until
  another full threshold past `snapshot_tried_at` accrues. The forwarder
  therefore loops on the predicates, not on the wakeup: while
  `store.has_completed_snapshot() || store.has_watchdog_pending()` it
  calls `raft.trigger().snapshot()`, then waits for the store's
  `completed_drained` signal (fired under the store mutex when case 1
  takes the completed slot, and when an install clears it in §8.3), the
  watchdog `Notify` (fired when the flag is set and when case 3 or B5
  clears it), or a short backoff of a few milliseconds, and re-issues the
  trigger while either predicate still holds, serving a pending
  completed slot first on each pass. In 09f `has_watchdog_pending()`
  reports `snapshot_build_enabled() && (activation_pending ||
  (byte_threshold > 0 && watchdog_pending))`. Thus a log-only request
  survives even with the byte watchdog disabled. The loop idles on both
  requests while builds are inactive. `trigger()` returning `Ok` only
  proves the command was queued, never that it was honored, so the
  predicates are the loop condition, and the forwarder never clears
  either one itself. r3 drained the watchdog with a single trigger after
  the completed-slot loop, which loses the request in the same window it
  had just fixed for builds: `completed_drained` fires inside case 1
  while the building flag is still set (the `BuildSnapshotDone(Some)`
  notification, like a still-queued `BuildSnapshotDone(None)` from an
  earlier deferral, has not been processed), so that one trigger is
  dropped by `trigger_snapshot` and the already-cleared flag never
  refires until another full threshold accrues. Looping on the flag
  until the store consumes it (Case 3 spawn or active refusal, or
  selection covering the request) closes that window. The same retry
  protects the §9.2 activation request. The loop exits on
  `Err(Fatal::Stopped)` from the trigger or on harness
  shutdown (`RootRangeRaftHarness::shutdown()` signals it and awaits its
  join handle, §12 09b). Once openraft takes the slot it pulls the
  `PrebuiltBuilder` (case 1 above), records `BuildSnapshotDone(Some(meta))`
  and schedules purge (§7). Purge and WAL rotation are **not** part of
  building; rotation is attempted after B5 as its own step (§7.3) and its
  failure never fails the build.

Failure handling inside the background task is uniform: any B2-B4 error
(encode error, section-cap overflow, `MAX_BYTES`, `ENOSPC`, B3 CRC mismatch,
rename/sync failure) deletes the staging file, increments
`snapshot_build_failures`, records `lastError`, clears the build slot and
exits. openraft hears nothing, apply never stopped, and the next trigger —
the next `LogsSinceLast` window or the watchdog's re-armed level (§6.1) —
starts a fresh build from the then-current state. A failure also moves
the watchdog's armed level one threshold past the failure point (the flag
was already consumed when the doomed build spawned, case 3, so it stays
clear until that next armed crossing), and a
full disk cannot turn every following apply into a fresh doomed encode.
There is no writability probe anymore:
preflight's cheap checks run before spawning, and everything else is learned
by trying, off the fatal path. A fault-injection test that fails the encode
*mid-stream* (not just at staging creation) and proves apply stays green is a
09b rework acceptance item (§12).

Crash matrix: before B4, only a `.tmp` orphan exists (reclaimed at startup).
Between B4 and B5, a durable-but-unselected generation exists; startup keeps
the previously selected snapshot (or none) and treats the new file as an
orphan. After B5's persist, the new generation is selected whether or not the
process lived to report it — startup recovers from the selection record
(§8.6) and `get_current_snapshot()` agrees; whether openraft had already
scheduled purge from it is immaterial because purge is idempotent. The old
generation may or may not be unlinked yet — both states validate. At no
point is the live WAL or the retained log touched by building, so a failed
or crashed build costs disk scratch only.

### 6.4 The startup `force = true` path

`try_create_snapshot_builder(true)` is called only by
`StorageHelper::get_initial_state()` before `Raft::new` returns, and it
`unwrap`s the result (§2.5), so this path must always return `Some` and may
legitimately abort startup on failure — there is no running core to protect
yet. It behaves as follows:

- If the completed slot or the selected generation already covers
  `last_purged_log_id`, return the `PrebuiltBuilder` over it. Under Rule S-2
  (`last_purged_log_id <= current_snapshot.last_log_id`) this is the normal
  case — in fact the helper only enters its rebuild branch when
  `get_current_snapshot()` returned `None` or a snapshot behind the purge
  point, which for this persistent store means the selected generation file
  was lost outside our protocol.
- Otherwise pin the recovered applied view (startup recovery §8.6 has already
  rebuilt it) and run B2-B5 *synchronously* in `build_snapshot()`. A failure
  aborts startup before serving: the node has purged logs no snapshot covers
  and cannot answer replication honestly until it can snapshot. This is the
  one place a build error is allowed to be fatal, and it is fatal *at
  startup*, in the same posture as an R1 validation failure.

## 7. Log purge and WAL rotation

### 7.1 Raft store format v3

`RAFT_STORE_VERSION` goes 2 -> 3. v3 keeps every v2 field with the same name
and serde shape (the golden-fixture discipline in `raft.rs` tests pins the
document keys), changes two meanings and adds the fields below. All new
record types carry `#[serde(deny_unknown_fields)]` (the built 09c omitted it
on its two new records; §12 lists the fix).

- `current_snapshot` (already present, always `null` today) now carries the
  selected openraft `SnapshotMeta { last_log_id, last_membership }`.
- `last_purged_log_id` (already present, always `null` today) now records the
  durable purge point. It never exceeds `current_snapshot.last_log_id`.
- New `snapshot_base` (absent in v1/v2 documents; `#[serde(default)]` on
  read; in v3 it is non-null **iff** `current_snapshot` is non-null — r1 also
  said "required non-null in v3", contradicting its own no-snapshot
  migration; the iff is the rule):
  `{ generation_index, applied_normal_count: A_s, wal_abs_offset,
  tail: (tx_id, ts), last_split, last_merge, next_table_generation,
  bootstrap_replica_node_ids }`. This duplicates the snapshot header on
  purpose: startup can cross-check header against selection before decoding
  sections, and a header/selection mismatch fails before mutation.
  `wal_abs_offset` replaces r1's file-relative `snapshot_wal_len` (`W_s`): it
  is the *absolute* WAL boundary at `L_s` (§6.2), a node-local accounting
  value that is never transferred — an installed snapshot gets
  `wal_abs_offset = 0` locally (§8.3), because the leader's absolute offsets
  mean nothing on this node's fresh WAL. (The built 09c persists the
  file-relative form; §12 states how its rework migrates the field before
  any rotation ships, still inside the unshipped v3.)
- New `wal_base` (absent in v1/v2; `#[serde(default,
  skip_serializing_if = "Option::is_none")]`, so it stays *absent* — not
  JSON `null` — until the first rotation or snapshot install, matching the
  built lazy-v3 discipline for `snapshot_base`/`pending_wal_rotation`):
  `{ log_id, applied_normal_count, wal_abs_offset }` — what has *actually*
  been rotated out of `commit.wal`. ("Null" for any v3-only `Option` field
  in this section means `None`, serialized as an absent key.)
  r1 tracked only the selected snapshot, so after `L_1` rotated, `L_2`
  selected and `snapshot-<L_1>.odsn` unlinked, a crash before `L_2`'s
  rotation left no record that the WAL starts at `L_1 + 1`: startup could
  neither find the `L_2` boundary inside the file nor rebuild the missing
  prefix. Keeping `wal_base` separate from `snapshot_base` fixes that whole
  sequence: the selected boundary inside the active file is *derived* as
  `wal_unrotated = snapshot_base.wal_abs_offset - wal_base.wal_abs_offset`
  (`wal_base` absent means offset 0), so there is no second stored copy to
  disagree. Invariants, checked before mutation at startup:
  `wal_base.log_id <= snapshot_base`'s `L_s` when both are set,
  `wal_base.applied_normal_count <= A_s`, `wal_unrotated >= 0`, and
  `wal_unrotated <= applied_wal_len`.
- New `wal_generation` (in memory a `u64`; in the document an
  `Option<u64>` with `#[serde(default, skip_serializing_if =
  "Option::is_none")]`, written **only when `version == 3`**): a v1/v2
  document never carries the key — otherwise merely adding the field would
  rewrite every lazily-still-v2 document and break §9.2's binary rollback
  — and loads as `1` in memory; the first v3 persist writes
  `"wal_generation": 1`, and every v3 document from then on carries
  `Some(generation)` with `generation >= 1`. Load rejects, before
  mutation, a v3 document whose `wal_generation` is absent or `Some(0)`,
  and an explicit `Some(0)` in any version (lot 09c, where nothing can
  increment it yet, additionally rejects any value other than `Some(1)`,
  §12). The in-memory value is incremented on every WAL replacement —
  each rotation's final persist (§7.3), each snapshot install's final
  persist (§8.3), and each R0' adoption of a renamed WAL (§8.6).
  Generation `0` is never published; it is the reserved "invalid
  watermark" value. Together `(wal_generation, applied_wal_len)` form the
  WAL *watermark* every length-keyed consumer must use (§8.5): a bare
  length aliases across rotation (the file shrinks, then regrows through
  the same length with different bytes) and across install (length `0`
  collides with the SQL layer's invalidated watermark).
- New `pending_wal_rotation` (`null` except between rotation steps W3-W4,
  §7.3): `{ from_wal_len, suffix_len, new_wal_base }`. Startup resolves it
  before any other validation.
- New `pending_snapshot_install` (`null` except inside install step I4,
  §8.3): `{ meta, snapshot_base, old_wal_len }`. Install gets its own intent
  (r1 reused the rotation intent, whose two lengths describe one consistent
  state; install's old WAL and new empty WAL belong to *different*
  `last_applied` values, and each crash interleaving of the shared record
  corrupted one side). At most one of the two intents may be non-null; both
  set is corruption and fails startup before mutation.
- `applied_wal_len` (`W`) keeps meaning "durable byte length of the active
  `commit.wal` file" — after rotation that file holds only the suffix, so
  `W` is file-relative and the absolute applied position is
  `wal_base.wal_abs_offset + W`; `A` stays the absolute applied record count
  (`A_s` + suffix count once rotated). §7.3 lists every consumer that must
  learn the base and the watermark.

Migration v2 -> v3 with no snapshot is a pure metadata rewrite at startup,
exactly like the v1 -> v2 migration in R3 (in-memory `snapshot_base: None`,
`wal_base: None`, `wal_generation: 1`, both intents `None`) — and, per
§9.2, it is written *lazily*: documents stay byte-identical v2, with no
v3-only key present at all (`wal_generation` included), until the first
snapshot selection persists v3. A v3 document with exactly one of
`current_snapshot` / `snapshot_base` set, a `wal_base` ahead of the selected
snapshot, or both intents set fails startup before mutation.

### 7.2 Purge steps (crash points P1-P3)

openraft calls `RaftLogStorage::purge(log_id)` after a snapshot is built or
installed, bounded by `max_in_snapshot_log_to_keep` and `purge_batch_size`,
or when `trigger().purge_log()` is used. Two 0.10.2 facts shape the impl
(§2.5): a purge `Err` stops `RaftCore`, and the engine has already advanced
its in-memory purged cursor before the call, so `Ok(())` without purging
desyncs engine from storage. Purge therefore has exactly two honest
outcomes — purge durably, or stop the node because persistence itself
failed. Policy (D-3) is enforced by never creating new purgeable snapshots
while an incapable voter is flagged (§6.1, §9.2), never inside this method;
r1's store-level purge guard is removed. Configuration is likewise never
consulted here (r2 still gated purge on the build switch in §9.2/§10.1,
which crashes every install-capable node whose builds are off, because
openraft queues `purge(L_s)` unconditionally right after an install,
§2.5): `purge` does not read `snapshot_build_enabled()`,
`snapshots_permitted()`, the D-9 finalized flag, or any env-derived flag
(r5 re-verified this against the merged `purge()` in `raft.rs`, whose only
refusals are `apply_failed` and P1 below). Its only admission test
is P1's coverage invariant against the durable selection. With builds off
and no snapshot ever selected, `SnapshotPolicy::Never` plus
`current_snapshot == None` means openraft never calls `purge` at all; a
node that just installed `L_s` has a selection covering `L_s` (§8.3 I3/I4
persist it before `install_snapshot` returns), so the queued `purge(L_s)`
proceeds to P2 on that node even with `OPENDB_RAFT_SNAPSHOTS=off`. This
does not weaken D-3: an install-driven purge only drops local entries the
installed snapshot already covers on this node; it creates no new
purgeable progress other nodes must consume.

- P1. Under the store mutex, treat `log_id > current_snapshot.last_log_id`
  (including any call while `current_snapshot` is `None`)
  or `log_id > last_applied` as a programming error: log it as such and
  return `Err` *without mutating anything*. openraft turns that into
  `Fatal`, which is the correct outcome for a contract violation (continuing
  would corrupt); it must be unreachable when openraft's own guarantees
  hold, and §12 tests assert it stays unreachable through every trigger.
  This is the only refusal left in purge.
- P2. Drop retained entries with `index <= log_id.index` from `RetainedLog`
  (new prefix-drop operation beside today's `retain()` suffix truncation),
  set `last_purged_log_id = max(existing, log_id)`, and drop rejection-map
  entries at or below the purge point. The rejection map is keyed by
  `format!("{log_id:?}")` (`log_id_key`), which cannot be pruned by string
  comparison: enumerate the retained IDs being dropped (`logs.id(index)`
  before the drop) and remove those exact keys. B5 already pruned rejections
  to `> L_s.index` at selection time (§6.3) for the same reason — startup's
  suffix check counts only keys it can still recompute (§8.6) — so P2's
  pruning covers the `(purge_point ..= L_s]` leftovers. Persist candidate-
  first as in B5 (ambiguous post-rename failure sets `apply_failed`). Because
  `persist()` rewrites the whole document, the file actively shrinks at P2 —
  this is the step that bounds `raft-state.json` and every later persist
  cost. A persist failure returns `Err` (Fatal): the engine already believes
  the entries are gone, the node can no longer persist, and stopping for
  recovery (F-10) is the existing posture for exactly that condition.
- P3. WAL rotation (§7.3) is a separate maintenance step, *decoupled from
  the purge argument*. r1 ran it "only when `log_id == L_s`", which with
  `KEEP_LOGS = 1000` never happens in steady state (`calc_purge_upto` purges
  to `L_s.index - 1000`, §2.5), leaving the WAL unbounded forever. In r2,
  rotation is due whenever a snapshot is selected and
  `wal_unrotated > 0` — i.e. `wal_base.log_id < L_s` — and is attempted after
  each B5 selection and retried at each P2 and at startup. From `purge()`,
  the attempt happens *after* P2's persist and its result is never returned:
  `purge()` returns `Ok` once P2 is durable, and a rotation failure is
  logged, counted and alarmed on `/status` (F-9) while the Raft log stays
  bounded. Retained entries after `last_purged_log_id` stay in
  `raft-state.json`, so `KEEP_LOGS` follower log catch-up keeps working
  after the WAL rotates — purge bounds the Raft log, rotation bounds the
  WAL, and neither waits for the other.

Purge is idempotent: replaying `purge(x)` after a crash either finds
`last_purged_log_id >= x` (no-op) or redoes P2. A crash inside P2's persist
recovers either the old document (entries still present, snapshot already
selected — valid, purge retried by openraft) or the new one (entries gone,
snapshot covers them). `get_log_state()` already reports
`last_purged_log_id` and falls back to it in `last_log_id()`, so openraft
sees a consistent log state in both cases. Today's "disabled in
milestone 1" purge error survives only as the P1 branch when no selection
covers the argument — unreachable in every correctly driven mode, since
`SnapshotPolicy::Never` plus no snapshot means `calc_purge_upto` never
yields a target, gated processes never install (§9.2), and any process
that did install already persisted the covering selection in I4. It is a
contract-violation error, not a configuration refusal, and no lot may
reintroduce a build-switch check in front of P2.

`try_get_log_entries()` for a range starting below the purge point returns
only the retained suffix (openraft treats a short read at the start as
"send a snapshot instead" on the leader). The `RaftLogReader` impls must
not fabricate purged entries; lot 09d adds explicit boundary tests for
ranges straddling the purge point.

### 7.3 WAL rotation (crash points W1-W4)

Rotation replaces the prefix of `commit.wal` covered by the *selected*
snapshot with nothing: the active WAL becomes suffix-only past `L_s`. It is
due whenever `wal_unrotated > 0` (§7.1, §7.2 P3) — independent of how far
purge has advanced, so it works with `KEEP_LOGS > 0`. It is the only step
that touches the live WAL outside append, so it runs under both the store
mutex and the WAL writer exclusion that `truncate_and_sync` already uses
(the `durable_len` mutex inside `Wal` excludes appends for the whole
operation). Leader proposals stall for the rotation duration because apply
holds the store mutex; rotation copies at most the suffix since the selected
snapshot, which §10 bounds by policy. Follower apply stalls identically,
which is acceptable for the same reason metadata persist stalls today.

- W1. Preconditions under the mutex: snapshot at `L_s` selected and durable,
  `wal_unrotated > 0`, `pending_snapshot_install` is `null`, and the WAL is
  not fenced — `wal.failure().is_none()` and no `commit.wal.recovery-required`
  fence present (rotation renames over `commit.wal` outside the append path,
  so it must check the fence itself; a fenced WAL is never overwritten).
  Compute the suffix byte range `WAL[wal_unrotated, W)`. The suffix start is
  a frame boundary: `wal_unrotated` derives from two published absolute
  boundaries (§7.1). If two rotations would race (a B5 selected `L_2` while
  `L_1`'s rotation is queued), only the newest runs: `new_wal_base` is always
  the currently selected `snapshot_base`, recomputed under the lock at W1.
- W2. Copy `WAL[wal_unrotated, W)` to `commit.wal.rotate.tmp` (streamed,
  fixed buffer), `sync_all` it. Verify by strict-decoding the copy against
  the retained suffix entries after `L_s` (`RetainedWalVerifier` discipline:
  group frames must match the suffix commands' records). Any mismatch aborts
  rotation before anything is replaced; the old WAL stays authoritative.
- W3. Persist `raft-state.json` with the rotation intent record
  `pending_wal_rotation: { from_wal_len: W, suffix_len: W - wal_unrotated,
  new_wal_base: { log_id: L_s, applied_normal_count: A_s, wal_abs_offset:
  snapshot_base.wal_abs_offset } }` — the intent carries the base to adopt so
  recovery never has to recompute it. Sync order: metadata file, then
  directory (inside `persist()` as today). Candidate-first persist as in B5.
- W4. Rename `commit.wal.rotate.tmp` over `commit.wal`, sync the WAL file,
  sync the directory, update the `Wal` durable-length cache to the suffix
  length, then persist the final state (`applied_wal_len = suffix_len`,
  `wal_base = new_wal_base`, `wal_generation += 1`,
  `pending_wal_rotation` cleared). **Any failure of this closing
  `persist()` — before or after its own `raft-state.json` rename — sets
  `apply_failed = true` immediately (F-10).** That is stricter than B5
  (§6.3), where a provably pre-rename failure can discard the candidate
  because `commit.wal` was never touched; here the WAL has already been
  replaced and the durable document still carries the intent, so letting
  apply continue would append past `suffix_len` and leave R0'(b) a length
  that is neither `from_wal_len` nor `suffix_len` — permanent "corruption"
  on the next restart. With `apply_failed` set, nothing further mutates
  the WAL and restart resolves the intent from exactly `suffix_len`. The
  failure is still never returned through `purge()` (§7.2 P3 already
  returned); it stops future applies in today's recovery-required posture.
  On success, install the equivalent applied view under the new watermark
  `(wal_generation, suffix_len)` (same replay content,
  §8.5) and publish — all in the same critical section, so no reader can
  observe the new generation with a stale view or vice versa (Rule S-4).

Recovery with `pending_wal_rotation` set decides by file length, before
serving (§8.6 R0'), and resolves **in memory only**: if `commit.wal`
still has length `from_wal_len`, rotation never renamed — keep the old
WAL and the old `wal_base` as the in-memory candidate, clear the intent
in memory, and leave the `.tmp` for R3' orphan reclaim. If it has length
`suffix_len`, rotation renamed but the final persist may be missing —
adopt `applied_wal_len = suffix_len`, `wal_base = new_wal_base`,
`wal_generation += 1` and a cleared intent as the in-memory candidate.
Neither arm persists in R0': R1' then strict-decodes the selected
snapshot and the WAL against the resolved candidate (for the
`suffix_len` arm, proving the file is the suffix after
`new_wal_base.log_id`) before any disk mutation, and R3' performs the
single durable persist. A crash before R3' re-resolves the same durable
intent from the same length — R2' truncation leaves exactly
`from_wal_len` or `suffix_len` — so deferring the write loses nothing,
while persisting in R0' would rewrite `raft-state.json` even when R1'
is about to refuse a bit-rotted snapshot or suffix. Any other length or
an R1' decode failure is corruption: fail startup without mutation (same
posture as R1). A crash during W2 leaves only a `.tmp` orphan. This two-persist
intent protocol exists because rename-over-WAL and the metadata update
cannot be one atomic operation; it mirrors the WAL recovery fence idea in
`docs/roadmap/wal-commit-delay-2026.md` (a durable intent read before
mutation) but scoped to rotation only, so the append hot path pays nothing.
Successive snapshots compose: `L_2` selecting while `wal_base = L_1` leaves
`wal_unrotated = W_abs(L_2) - W_abs(L_1) > 0`, startup validates that
*unrotated middle* by the strict-stream sub-case (§8.6 R1'(b2): count,
tail, CRCs — no disposition recomputation, because no replay at `L_1`
survives), and the next rotation jumps `wal_base` straight to `L_2` — no
step needs `snapshot-<L_1>.odsn` to still exist.

Consumers that must become base- and watermark-aware in the same lot (09d),
each named so the lot cannot silently miss one (§8.5 gives the full
watermark contract):

- `PublishedPrefix` gains `wal_generation: u64`, `base_log_id: Option<LogId>`
  (the `wal_base` log ID) and `base_records: u64` (the `wal_base` count), and
  keeps `records` as the absolute `A` (callers compare counts, e.g.
  `ensure_bootstrapped()` checks `records != 0`; absolute counts keep those
  checks valid). `wal_len` stays the active-file length, but it is only ever
  compared as the watermark pair `(wal_generation, wal_len)`; any caller
  that needs an absolute byte position adds `wal_base.wal_abs_offset`
  explicitly. Grep targets for the lot: every use of `PublishedPrefix`,
  `wal_byte_len()` and `SemanticAppendSnapshot::sql_state()`.
- `SemanticAppendSnapshot` gains `wal_generation`; `sql_state()` returns the
  watermark pair in place of the bare length. Every consumer that stored the
  length as a replay watermark — `Database::last_replayed_wal_len` and
  `OpenerSnapshot` in `database.rs` (§8.5) — stores the pair, with `(0, 0)`
  as the invalid value.
- `RootRange::load_semantic_snapshot_from_wal()` becomes: start from the
  snapshot `SemanticReplay` (or empty when no snapshot), then apply suffix
  records through `apply_record_to_projection`, which already validates
  strictly increasing `(tx_id, ts)` from `replay.tail` — the snapshot tail
  replaces the bootstrap-first check for suffixes. `validate_replay_sequence`
  keeps its bootstrap check only for the no-snapshot full-WAL path.
- `replay()` / `replay_with_wal_len()` return suffix records only after
  rotation (and the watermark pair instead of a bare length). Callers that
  assume "replay returns full history" or that `wal_byte_len()` is monotonic
  (today: tests — including `pgwire.rs` helpers that poll
  `while wal_byte_len() < base` and would spin after a shrink — startup
  validation, diagnostics) must be audited in 09d; this retires UNVERIFIED-3,
  whose audit r2 completes for the watermark-relevant callers in §8.5. The
  recovery-lab drill (`tests/recovery-lab/`) is the external check. The same
  audit moves the `commit_worker.is_some()` precondition in
  `Database::append_guarded_sequenced` (`database.rs`) above its
  `replay_with_wal_len()` call: in Raft mode that function must refuse before
  paying a replay, and after rotation the replay is suffix-only, so refusing
  first is also the only order that cannot misread a suffix as history.
  (Standalone mode never rotates, so its semantics there are unchanged.)
- `cached_applied_projection` keys on the watermark pair, not the bare
  length. r1 argued republication under the same lock made a bare-length key
  safe; that holds only for readers inside the store's publish path, not for
  the SQL layer's external watermark (§8.5), so the pair is the key
  everywhere. A pre-rotation pinned `Arc` remains valid for in-flight
  readers (publication swaps the `Arc`; pinned readers keep theirs) — the
  lot tests this.
- `RetainedWalVerifier` gains `offset()` (the current verified byte offset —
  needed to cross-check the snapshot boundary inside an unrotated WAL in
  the transitional sub-case §8.6 R1'(b1) only) and a start-at-offset
  constructor so suffix verification can begin at `wal_unrotated` instead
  of byte 0. The offset accessor alone is small enough to land in the 09c
  rework (§12); the start-at-offset form lands in 09d with rotation. Lot
  09d also adds a bounded strict-stream WAL reader (frame headers, CRCs,
  strict record decode, record count and `(tx_id, ts)` monotonicity, no
  retained-group matching) for §8.6 R1'(b2), where the span's base entries
  or base snapshot file no longer exist and the group verifier therefore
  cannot run.
- `Wal::truncate_and_sync` (R2 suffix discard) keeps its meaning on the
  active file: `len` is now suffix-relative `W`. R1/R2 callers pass the
  verified suffix `W` (§8.6).

Standalone mode never rotates: no snapshot, no `snapshot_base`, full WAL,
existing code path untouched (Rule S-7).

## 8. InstallSnapshot: transfer, install, resume

### 8.1 Sender (`RaftNetworkV2::full_snapshot`)

`TcpRaftNetwork::full_snapshot(vote, snapshot, cancel, option)` replaces
today's immediate `StreamingError::Unreachable`. It streams the generation
file over a fresh peer-RPC connection in chunks of the snapshot chunk size
(§10), reusing the legacy chunk message shape
`InstallSnapshotRequest { vote, meta, offset, data, done }` with a fresh
transfer ID per call (`snapshot_id` identifies the transfer, not the
snapshot; two sends of the same generation use different IDs, so a retry is
never mistaken for a continuation). Logically each chunk is one
`{offset, data, done}` unit that waits for its vote ack before the next is
sent (stop-and-wait, exactly as the legacy sender does; pipelining is not
needed to meet the goal and complicates cancellation). How that unit is
framed on the wire is the decision below: the existing JSON
`RootRangeRaftRpcRequest::InstallSnapshot` frame can carry it today, but
should not (next paragraph).

Wire-cost problem that lot 09e must solve explicitly: today's frames are
JSON (`write_json_frame`, 4-byte big-endian length + serde_json payload,
cap `MAX_RAFT_RPC_FRAME_LEN` = 16 MiB), and a `Vec<u8>` chunk encodes in
JSON as an array of numbers — roughly 4x the raw size plus a full
encode/decode of every byte. Options, in design order of preference:

1. **Binary snapshot frames on a dedicated connection (recommended, D-2).**
   `full_snapshot` opens its own TCP connection (it already does per `call`)
   and speaks: 4-byte length + 1-byte kind (`H` header JSON with vote/meta/
   total length/file CRC, `C` chunk with 8-byte offset + raw bytes, `A` ack
   JSON with vote). The peer listener must distinguish this from the JSON
   protocol: first byte `S` (0x53) magic + version `1` before the first
   frame. Dispatch is on `first_byte == b'S'` exactly — r1 described it as
   "not 0x00", which is wrong arithmetic: a maximal legal JSON frame length
   of 16 MiB is `0x0100_0000`, whose first big-endian byte is `0x01`, so
   legal JSON connections start with `0x00` *or* `0x01`, and only equality
   with `0x53` is an unambiguous dispatch. Chunk payloads are sized so the
   whole binary frame stays under `MAX_RAFT_RPC_FRAME_LEN` after the
   13-byte envelope (§10.1 validates this at startup; the effective chunk is
   the minimum of the configured value and `option.snapshot_chunk_size`
   when openraft supplies one). Lot 09e adds that dispatch in
   `handle_peer_rpc`'s connection prologue. Old peers never see these
   connections in the gated rollout (§9.2); an old binary receiving one
   anyway reads `S...` as a huge frame length, fails, and closes — a
   definite send failure, not corruption, and (§9.2) never by itself
   evidence that the peer is permanently snapshot-incapable.
2. Base64 chunk strings inside the existing JSON frame. No listener change,
   4/3 size overhead, still a full JSON pass. Acceptable fallback if the
   owner rejects a second frame kind; chunk size then accounts for encoding
   overhead so the encoded frame stays under the cap.

Whichever framing: respect `option.soft_ttl()` and the `cancel` future at
every chunk boundary; on cancel or any I/O error, drop the connection (never
reuse it for the retry — `TcpRaftNetwork` is stateless per call today and
must stay so), and return `StreamingError::Unreachable` so replication backs
off and retries with a possibly newer snapshot. A response vote greater
than the sent vote is returned as `Ok(SnapshotResponse { vote })` so the
leader steps down — that is openraft's contract, not an error. Only the
final `done` ack, which the receiver sends after `install_full_snapshot`
returns, may be reported as success (§2.5). Intermediate chunk acks are a
receiver-local "staged" signal and must never surface as the
`full_snapshot` result.

Backpressure and isolation: chunk sending runs on the replication task
openraft already owns, on the Raft peer ingress — not the forward ingress.
The forward path (`forward.rs`, 16 slots, own budgets) is untouched, so a
saturating snapshot transfer cannot consume forward slots; conversely the
receiver caps concurrent incoming transfers at 1 (§8.2), so snapshot load
cannot starve AppendEntries handling beyond one file writer. Election
timers are unaffected *by transfer streaming*: chunk transfer does not
block heartbeats, which use their own connections and the same listener
accept loop (`serve_peer_rpc_with_listener` spawns per connection today).
As built in 09e there is one bounded exception r4 did not contain: the
receiver holds an exclusive AppendEntries/install gate across the
`with_raft_state`-to-`install_full_snapshot` window (§8.2), so peer
AppendEntries (heartbeats included) to the installing follower wait for
that window. ODB-RAFT-15 tracks bounding that hold so a large install
cannot starve heartbeats past the election timeout, and ODB-RAFT-16
hardens its tests (§12 09f prerequisites); 09f must not enable the
automatic policy until both are green.

### 8.2 Receiver (peer RPC handler)

The current `InstallSnapshot` arm (vote observation via an empty
AppendEntries, then `Fatal` refusal) is replaced by a chunk receiver with
the same vote discipline:

- One active incoming transfer per node, keyed by `snapshot_id`, held in
  the harness (not in the store mutex, so chunk staging never blocks
  apply). State: `{ snapshot_id, meta, vote, staging File, next_offset,
  deadline }`. A chunk for a different `snapshot_id` at offset 0 abandons
  the previous staging file (deleted) and starts fresh; a chunk for an
  unknown ID at offset > 0 gets `SnapshotMismatch`-style refusal — here, a
  closed connection in binary mode, or the existing `RaftError::Fatal`
  JSON response in fallback mode — and the sender restarts from offset 0
  with a new transfer ID. Out-of-order or overlapping offsets for the
  active ID are refused the same way; chunks must arrive in order
  (`offset == next_offset`). This matches the legacy `Streaming`
  receiver's contract without adopting its trait plumbing.
- Before staging the first chunk, observe the vote exactly as today
  (empty AppendEntries through `raft.append_entries`): a stale leader is
  refused with the higher vote and no file is created. This keeps the
  tested "surfaces vote and backs off" behavior
  (`install_snapshot_surfaces_vote_and_backs_off` test in `raft.rs`).
- Each chunk is written at its offset to
  `snapshot-<index>.odsn.tmp` (staging name derived from `meta.last_log_id`
  index, never from the peer-supplied `snapshot_id` string — peer IDs are
  opaque and must not become paths). Written bytes are counted against the
  declared total length and the configured snapshot size cap (§10) before
  each write; exceeding either aborts the transfer and deletes staging.
  The staging file is not synced per chunk (only at completion): a crash
  mid-transfer just loses staging, which the sender retries.
- On `done`: flush, `sync_all`, rewind, verify `total_len` and file CRC
  from the header frame against the staged bytes — and then, **in the
  receiver, before calling openraft**, run the full validation that r1 left
  to I1 inside `install_snapshot`: complete strict decode of the staged file
  (§5.2, §4.3, including the `legacy_json_keys` key rules), header/`meta`
  agreement (`last_log_id`, `last_membership`), `bootstrap_replica_node_ids`
  equal to this node's configured set, and both `install_full_snapshot`
  panic preconditions (§2.5) — snapshot leader ID not beyond the vote's
  committed leader ID, and, when the snapshot is ahead of the locally
  committed log ID, a strictly greater index. Local committed state is read
  through `raft.with_raft_state(|st| st.local_committed().cloned())`, not
  `RaftMetrics`, whose snapshot of committed state can lag `RaftState`. Any
  failure closes the connection with a log line and deletes staging;
  `install_full_snapshot` is never called. This ordering is what keeps
  peer-caused errors off the fatal path (§2.5): an `Err` from
  `install_snapshot` stops `RaftCore`, so a wrong-cluster or forged snapshot
  must be rejected here, where rejection is still just a dropped transfer.
  The decode result is discarded and `install_snapshot` decodes again (I1):
  the double decode costs CPU on a rare catch-up path and buys a state
  machine whose install entry cannot fail on peer input — accepted for v1.
  Only then call `raft.install_full_snapshot(vote, Snapshot { meta,
  snapshot: SnapshotFile })`; its response vote becomes the final ack. A
  `Fatal` from that call now means local storage failed while persisting
  already-validated state: abort the connection and mark the store failed
  exactly as an apply failure does today (`apply_failed` posture: stop and
  recover before serving). §12 (09e) fuzz-tests these pre-checks with the
  corruption suite, including snapshots crafted to hit each panic
  precondition.
- Transfer idle timeout (§10) abandons staging. Concurrent second transfer
  attempts (two leaders after a partition) serialize on the one receiver
  slot; the vote check ensures only the current leader's transfer can
  reach `install_full_snapshot`.
- (r5, as built in 09e) Precondition-2 serialization: r4 read
  `local_committed()` through `with_raft_state` and then called
  `install_full_snapshot`, which left a window where a concurrent peer
  AppendEntries could advance `local_committed()` between the check and
  the core call and re-open the panic the check exists to prevent. The
  merged receiver closes it with `append_entries_install_gate` (an
  `RwLock` on the harness): peer AppendEntries forwarding takes the read
  side, the receiver takes the write side (bounded by the transfer
  deadline) before `with_raft_state` and holds it until
  `install_full_snapshot` returns, and `snapshot_install_epoch` makes any
  AppendEntries that waited across an install drop its connection instead
  of forwarding stale pre-install entries. The receiver also re-checks
  `snapshots_permitted()` and `apply_failed` under that gate immediately
  before the core call, so a mid-transfer gate flip refuses
  connection-side instead of reaching the defense-in-depth `Err` inside
  `install_snapshot` (§8.3 I1). These are part of the §8.2 contract from
  r5 on; their hold-time bounds and test hardening are ODB-RAFT-15/16.

Authentication gap, stated plainly: the Raft peer RPC has no peer
authentication today (any TCP peer can send AppendEntries/Vote frames; the
forward ingress fixture auth in `forward.rs` does not apply here).
Snapshots raise the stakes (a forged install replaces all state), but a
forged AppendEntries stream is already state-replacing in effect.
ODB-RAFT-09 does not widen the trust boundary; it inherits it, and the
production gate remains ODB-RAFT-11. Until then, §10's size caps and the
strict decoder are the only resource guard, same as for log entries. Risk
R-6 and decision D-6 record this.

### 8.3 State-machine install (crash points I1-I5)

`RaftStateMachine::install_snapshot(meta, file)` replaces the live state
atomically. openraft calls it from `install_full_snapshot` after its own
log/membership bookkeeping decides the snapshot should be installed, and
also at startup for a transient state machine — the root-range store is a
*persistent* state machine (apply syncs WAL + metadata before answering),
so startup recovery (§8.6) decodes the selected snapshot itself during
`open()`; `get_current_snapshot()` then returns the selected generation so
openraft's view and the store's agree.

- I1. Decode and validate the whole file off to the side (header pins,
  section CRCs, counts, key rules, §5.2/§4.3) into a new `SemanticReplay`.
  Cross-check header `last_log_id`/`last_membership` against the `meta`
  argument and `bootstrap_replica_node_ids` against this node's configured
  set (`root_range.bootstrap_replica_node_ids` — the built 09c startup path
  checked header only against the persisted selection, never against local
  config; §12 closes that at startup too). Any mismatch: error, live state
  untouched. These checks are defense in depth: on the peer path the
  receiver already ran them before `install_full_snapshot` (§8.2), so an I1
  failure there means the staged bytes changed under us or local state moved
  — and because an `install_snapshot` error is fatal (§2.5), everything
  peer-influenceable must stay in §8.2, with I1 reserved for re-checking, not
  first checking. I1 also runs on the startup path (§6.4-adjacent transient
  restore does not apply here; this store is persistent), where failure is a
  startup failure, not a core fatal. No store mutex needed for decode; take
  it only at I3. (openraft calls `install_snapshot` on the state-machine
  worker, so apply is already serialized against it at the openraft level;
  the store mutex still guards against concurrent `persist()` callers such
  as `save_vote`, and against a background build reaching B5 — whose
  supersede check (§6.3) is what stops the build from regressing this
  install.)
- I2. Make the received generation durable as a local file: if the handle
  is the receiver staging file, rename it to `snapshot-<index>.odsn`
  (already synced at `done`), sync the directory. A pre-existing
  same-index file is kept **only** when it is already the selected
  generation (`current_snapshot.last_log_id` equals its verified header
  `last_log_id` as a full ID) or it holds active loans (`loans > 0`, §5.3)
  with a verified header whose `last_log_id` equals the received `meta`'s
  as a full ID; different bytes for the same full `last_log_id` are legal
  in Raft (same committed prefix, different encoding), so keeping the
  already-durable lent/selected file and dropping the duplicate is safe
  in those two cases. In every other case — an unselected residue from a
  crashed local build, an unreadable header, or a same-index file from
  another term whose header `last_log_id` differs — atomically rename the
  fully verified (§8.2/I1) staging file over the generation path and sync
  the directory. r2 kept any same-index file after a CRC comparison,
  which could preserve a different-term residue whose header then
  disagrees with the new selection at every later startup (R1'(a)).
- I3. Under the store mutex, prepare (but do not yet publish) the
  replacement state: new `SemanticReplay` from I1, `last_applied = L_s`,
  `last_membership` from meta, `A = A_s`, rejection map cleared (all entries
  are at or below the new `last_applied`), retained log truncated to entries
  strictly after `L_s` that still match (in practice openraft discards
  conflicting suffix entries through its own rules; entries at or below
  `L_s` are dropped and `last_purged_log_id = L_s`), `current_snapshot =
  meta`, `snapshot_base` from the header with local `wal_abs_offset = 0`,
  `wal_base = { log_id: L_s, applied_normal_count: A_s, wal_abs_offset: 0 }`.
  Also require the WAL unfenced (§7.3 W1) and `pending_wal_rotation` null —
  rotation and install serialize on the mutex, and install waits for an
  in-flight rotation to finish its W4 rather than interleave intents. The
  WAL cannot be patched incrementally to match: it is replaced. Prepare,
  as part of this same replacement state, the local-build cleanup r2
  omitted: any populated completed slot (§6.3) is cleared and the prior
  `current_snapshot` generation is retired through the §5.3 loan registry,
  both taking effect with I4's closing persist below — never before it,
  so a failed install leaves the old selection and slot exactly as they
  were. Without the clear, a finished local build's stale
  `(meta_old, generation_old)` would survive the install and a later
  case-1 handoff could try to open a retired or superseded file. Retiring
  is a no-op for the file itself when I2 kept the selected same-index
  generation (the new selection *is* that file); otherwise the prior
  generation becomes unlink-eligible once its loans drain, exactly as at
  B6.
- I4. WAL replacement under install's *own* intent record (r1 reused the
  rotation intent; §7.1 explains why that record cannot describe two
  different `last_applied` values). Steps, all under the store mutex plus
  the WAL `durable_len` exclusion. *Empty-WAL shortcut:* when
  `old_wal_len == 0` and `commit.wal` is already 0 bytes or absent (a
  brand-new joining learner, §8.4/09g, or a follower with no normal
  records since a prior install), skip steps 1-2 entirely — no intent is
  ever written with `old_wal_len == 0`, because its two lengths would
  coincide at recovery — and commit step 3 directly. That is safe: there
  are no WAL bytes to lose, and a crash before step 3's persist simply
  recovers the old (still consistent, `W == 0`) state for the leader to
  resend to. Otherwise:
  1. Persist `pending_snapshot_install: { meta, snapshot_base, old_wal_len:
     W }` (`W > 0`) while keeping the *old* `last_applied`, `logs`,
     `current_snapshot`, `snapshot_base`, `wal_base` and `applied_wal_len`
     untouched (candidate-first persist as in B5). After this persist, a
     crash still recovers the old state if the rename never happened.
  2. Stage an empty WAL (`commit.wal.rotate.tmp`, 0 bytes), `sync_all` it,
     rename it over `commit.wal`, sync the file and the directory, and reset
     the `Wal` durable-length cache to 0.
  3. Persist the final I3 state (`applied_wal_len = 0`,
     `wal_generation += 1`, `pending_snapshot_install` cleared), then, in
     the same critical section, swap the replacement state into memory —
     including clearing the completed slot, firing `completed_drained`
     (§6.3 B6), and retiring the prior generation (I3) — publish the new
     watermark `(wal_generation, 0)`, and install the decoded replay as
     the applied view (Rule S-4; memory mutated only after the persist
     succeeds). **Any failure of this closing `persist()` — before or
     after its own rename — sets `apply_failed = true`,** exactly as at
     W4 (§7.3) and for the same reason: `commit.wal` has already been
     replaced (or, on the empty-WAL shortcut, the persist is the whole
     commit), so no further apply may append until restart resolves the
     intent. r2's "ambiguous post-rename failure as in B5" was too narrow:
     a provably pre-rename failure here is *not* discardable, because the
     WAL rename in step 2 already committed.
  Recovery (§8.6 R0') with the intent set resolves **in memory only**:
  `commit.wal` length equal to `old_wal_len` means step 2 never renamed —
  clear the intent in memory and recover the old state; length `0` means
  the rename committed — adopt the intent's snapshot state in memory
  exactly as step 3 would have persisted it (in a fresh process the I3
  slot clear is the empty completed slot startup already has, and
  prior-generation retirement is the resolved selection superseding the
  old one, with unlink deferred to R3' orphan reclaim), let R1' decode
  that generation before any disk mutation, and let R3' perform the
  single durable persist before recovering into `L_s`; any other length
  fails startup without mutation. Persisting at R0' here would commit
  the new selection before the snapshot file it names has been decoded. An intent
  found with `old_wal_len == 0` (never written by this protocol; a
  hand-built or pre-r3 artifact) resolves by the `old_wal_len` arm —
  clear it and recover the old state — which is safe because at length 0
  no WAL records were lost on either arm and the leader resends.
- I5. Return success only after I4's persist and publish. Postconditions
  openraft requires: `applied_state()` reports `(L_s, membership)`,
  `get_current_snapshot()` returns this generation, readers pin the new
  state. Replication then resumes with AppendEntries after `L_s` through
  the unchanged path.

Crash matrix: before I2 completes, nothing durable changed (staging orphan
at worst). Between I2 and I4's closing persist, the generation file is
durable but unselected; startup keeps the old state and orphans the file —
the leader resends. After I4, the snapshot is the state; a crash recovers
through §8.6. An install that would move `last_applied` backwards never
reaches I3: openraft itself discards snapshots it does not need, and I1
additionally refuses `L_s <= last_applied` with a success-shaped no-op only
when `L_s == last_applied` and the full log ID matches (idempotent retry),
error otherwise. UNVERIFIED-4: exact 0.10.2 core behavior for "snapshot
already covered by local logs" (whether `install_snapshot` is invoked at
all in that case) must be pinned by a lot-09e integration test against the
real `Raft` core, not assumed from this text.

Node-local consequences of install: in-flight sessions keep their pinned
`Arc<SemanticAppendSnapshot>` (Rule S-4), so a follower installing a
snapshot does not tear reads already executing. New pins see the new
state. Transaction buffers on the installing node hold tentative state
against the old projection; on a follower those are replay transactions
whose next leader round-trip re-validates anyway (§3.6 of the forwarding
note), and on a node that was leader, losing leadership already
invalidates them through Rule P/N fences. No session migration is needed;
lot 09e adds a test for a read pinned across an install.

### 8.4 New learners

With install working, a node starting from an empty data directory still
cannot join today, because membership never changes (§2.5). ODB-RAFT-09
scope, per decision D-5 (recommended: include the minimal plumbing):

- `RootRangeRaftHarness` gains `add_learner(node_id, addr)` and
  `change_membership(...)` wrappers over openraft, exposed through
  `RootRange` behind the same internal boundary as `initialize_cluster()`.
  No pgwire or admin HTTP surface in this lot; the operator/admin wiring
  is a follow-on Track item.
- Join mode, separated from genesis config. Today a 4th node cannot even
  start as a learner: `NodeConfig::validate_openraft_runtime` and
  `RootRange::new_raft_backed_with_commit_delay` both require `node_id` to
  appear in `initial_peers`, the harness derives
  `bootstrap_replica_node_ids` from that same set (so adding the learner to
  it would make I1 compare `[1,2,3,4]` against a `[1,2,3]` snapshot header
  and refuse), and `main.rs` calls `initialize_cluster()` unconditionally,
  initializing the empty node as its own cluster before any snapshot can
  arrive. Lot 09g therefore adds an explicit join mode (`--join` /
  `OPENDB_JOIN`, exact surface in the lot's `BRANCH.md`, which declares
  `config.rs`, `main.rs` and `root_range.rs`): in join mode `initial_peers`
  names the *existing cluster's* peers (discovery plus the bootstrap set —
  the learner's own ID is not in it and is not required to be),
  `bootstrap_replica_node_ids` is that set verbatim, and `initialize_cluster()`
  is skipped. Genesis mode keeps today's validation untouched.
- Join sequence: start the empty node in join mode (it creates an empty
  store and a peer listener; `load()` already handles "no state file +
  empty WAL" via `new_empty`), leader calls `add_learner`, replication
  finds no logs to send below the purge point and sends the current snapshot
  via `full_snapshot`, learner installs (§8.3), catches up on the suffix,
  then `change_membership` promotes it to voter. Until promotion it must not
  serve client reads (it has no linearizable view) — `check_proposal_leader`
  and the existing follower `NotLeader` paths already refuse writes;
  follower autocommit reads already return 57P03 (§3.6 note).
- The bootstrap check needs care: a learner restored from snapshot never
  writes the bootstrap `CommitRecord`. Its `bootstrap_replica_node_ids`
  come from its join-mode peer set for the receiver/I1 cross-check (§8.2),
  which therefore also validates "same cluster" — the set identifies the
  cluster incarnation, not current membership, so promotion does not change
  it. A learner started with a wrong peer set fails install loudly instead
  of joining the wrong cluster. Test both directions in 09g.

### 8.5 Session floors, forwarding and read policies after compaction

- **Session floor (`min_applied`).** `wait_for_applied` today waits for the
  published index, then requires `state.logs.id(floor.index) == floor`. r2
  keeps that exact check wherever the entry still exists and relaxes it only
  for entries provably purged. Under one hold of the store mutex (after the
  published wait; first re-check `last_applied.index >= floor.index`,
  since publication and the log can have moved between the wait and the
  lock — if the index has not been reached, keep waiting and run none of
  the branches below. The re-check is on the index, never on full-ID
  order: `LogId`'s derived order is `(leader_id, index)` lexicographic
  (`openraft-0.10.2/src/log_id/mod.rs`), so `last_applied >= floor` can
  hold after a leader change while `last_applied.index` is still below
  the floor, and entering branch 4 then would report a hole instead of
  waiting):
  1. If `state.logs.id(floor.index)` is `Some(id)`: succeed iff `id ==
     floor`, else fail — exactly today's behavior. With `KEEP_LOGS > 0` this
     preserves full-ID checking for the whole `(last_purged ..= L_s]` window
     and the suffix, not just the boundary.
  2. Else if `floor.index == last_purged_log_id.index`: succeed iff
     `floor == last_purged_log_id` as full IDs. A same-index different-ID
     floor at the boundary means the session's write was on a divergent log
     this node will never apply; it must fail, not hang.
  3. Else if `floor.index < last_purged_log_id.index`: succeed iff
     `floor.leader_id <= last_purged_log_id.leader_id` (committed-leader
     order). Justification: Raft's log-matching property guarantees the
     entry this node purged at that index is the same committed entry the
     session observed whenever the session's floor came from an ancestor of
     this log — committed leader IDs are non-decreasing along one history,
     so a floor *ahead* in leader order at a *lower* index cannot be such an
     ancestor and fails instead of hanging. Index-only comparison (r1) would
     have released that divergent floor silently.
  4. Else (index past the purge point but no retained entry — a hole): fail.
     Contiguity of the retained suffix is an invariant (§8.6), so reaching
     this branch with `last_applied` covering the floor is a store bug and
     must be loud.
  Lot 09d encodes all four branches as unit tests over hand-built store
  states (inside prefix, at the boundary matching and divergent, in the
  KEEP window, in the suffix), plus the existing node-level floor tests in
  `database.rs`
  (`forwarded_session_keeps_its_log_floor_when_the_follower_becomes_leader`
  and friends) re-run across a purge.
- **Follower forwarding.** Forwarding executes on the leader against its
  pinned applied snapshot and returns `Committed { log_id, … }`; the
  follower then waits or records `min_applied` (§3.9). Snapshots change
  nothing in the `WriteUnit`/`ForwardOutcome` shapes (`write_unit.rs`).
  Two interactions to test: (a) a follower so far behind that it receives
  a snapshot between forwarding a unit and its next local read — the floor
  logic above must release the session once the installed snapshot covers
  the floor; (b) a leader building a snapshot concurrently with forwarded
  load — build must not take the proposal lane or the store mutex beyond
  B1/B5 (§6.3), and the §3.10 saturation test (forward ingress saturated
  while replication proceeds) gains a snapshot-build variant.
- **Read policies.** Reads stay `ReadPolicy::ReadIndex`
  (`ensure_linearizable_leader`, `confirm_read_index`); snapshots do not
  introduce lease reads. The leader's ReadIndex barrier compares full log
  IDs against a pinned base `B`; a purge between pin and barrier cannot
  remove `B` because purge only reaches applied-and-snapshotted entries
  and `B` is the last *log* ID, at or ahead of `last_applied`. One new
  case: `Proposal` preparation samples `(E, A, W)` under the store mutex
  and pins `WAL[0, W)` state via the applied view — after rotation the
  "prefix" is snapshot+suffix, but the pinned `Arc<SemanticAppendSnapshot>`
  is identical either way, so preparation does not change. Lot 09d re-runs
  the §4 fence acceptance cases (step-down between prepare and enqueue,
  foreign entry at the gate) with a purge+rotation injected at the same
  gate.
- **WAL watermark (`wal_generation`).** r1 left the applied cache keyed on
  the bare active WAL length and deferred the audit (UNVERIFIED-3). The
  audit is done in r2, and the bare length does not survive it: readers
  *outside* the store cache by length today. `Database` (`database.rs`)
  keeps `last_replayed_wal_len` per session: `refresh_engine_from_wal()`
  skips its rebuild whenever `wal_byte_len()` equals the stored value, and
  `execute_reserved()` compares the same pair. After rotation shrinks the
  file, later appends regrow it through an open session's stored length with
  different bytes — the session would skip the rebuild and serve stale
  state. `invalidate_replay_watermark()` stores `0`, which collides with a
  post-install length of `0` (I4) and with fresh sessions. Inside consensus,
  `RootRange::begin_proposal_until()` samples the store fence and pins the
  semantic snapshot under two separate lock acquisitions; if a rotation
  plus appends lands between them and coincidentally restores
  `prefix.wal_len`, its record-count check fires a spurious hard `Storage`
  error instead of looping. The fix is one watermark used everywhere:
  `(wal_generation, wal_len)` (§7.1), carried by `PublishedPrefix` and by
  `SemanticAppendSnapshot` (`sql_state()` returns the pair). Key
  `Database::last_replayed_wal` and `OpenerSnapshot` on the pair, with
  `invalidate_replay_watermark()` setting `(0, 0)` — generation `0` is never
  published, so invalidation can no longer alias a real state. Key
  `cached_applied_projection` on the pair. In `begin_proposal_until()`,
  loop (`continue`, as the length-mismatch branch already does) whenever
  the pinned pair differs from the sampled pair, and keep the hard
  record-count error only for equal pairs with different counts — that is
  real corruption, not a race. `RootRange` grows `wal_watermark()` beside
  `wal_byte_len()`; byte-accounting callers keep the length, every
  equality-comparing caller takes the pair. Lot 09d is not done until a
  test rotates, regrows the WAL through a live session's old length, and
  proves the session still refreshes — plus the install-to-`0` variant.
  Standalone mode never rotates or installs, so its generation stays `1`
  and behavior is unchanged (Rule S-7).

### 8.6 Startup recovery with a snapshot (R1'-R3')

From 09f, `open_with_policy` validates the §9.2 latch **before**
`RootRangeRaftStoreState::load`, even with snapshots gated off. Only then
do `load` / `from_persisted` run the following recovery sequence. Every
check precedes truncate, persist or publish.

- R0'. Resolve intents first, in this order, before any other validation
  reads the WAL. **R0' resolves in memory only — it persists nothing,
  truncates nothing, unlinks nothing.** Both intents set at once fails
  before mutation (§7.1). (a) `pending_snapshot_install`: decide by
  `commit.wal` length exactly as §8.3 I4 specifies, testing
  `old_wal_len` first so a (never-written, hand-built)
  `old_wal_len == 0` intent resolves to the old state — `old_wal_len`
  clears the intent in memory and keeps the old state as the candidate;
  `0` with `old_wal_len > 0` adopts the intent's snapshot state as the
  candidate (`wal_generation += 1`, selected generation superseding the
  prior one, §8.3 I3 — the completed slot is empty by construction in a
  fresh process and the prior file is unlinked only at R3'); anything
  else fails. (b) `pending_wal_rotation`: decide as §7.3 specifies —
  `from_wal_len` keeps the old WAL and `wal_base` as the candidate (no
  generation bump: the WAL was never replaced); `suffix_len` adopts
  `new_wal_base` (`applied_wal_len = suffix_len`,
  `wal_generation += 1`); anything else fails. Either way the candidate
  is the tuple `(selection, wal_base, applied_wal_len, wal_generation,
  pending_* = None)` held in memory. R0' decides *which* candidate
  `(wal_base, W)` pair R1' must prove; the strict decodes that prove the
  choice run inside R1' below, still before any persist, truncate or
  publish, and R3' performs the single durable persist. r3 let R0'
  persist its resolution immediately, which rewrote `raft-state.json`
  (intent cleared, generation bumped) even when R1' was about to refuse
  a bit-rotted snapshot or suffix — violating the fail-before-mutation
  posture above and the byte-identical-file assertions in §12. A crash
  before R3' simply re-resolves the same durable intent from the same
  WAL length (R2' leaves exactly the length R0' tests), so the deferred
  write is idempotent and nothing is lost by validating first.
- R1'. Three validation segments, all fail-before-mutation.
  (a) *Snapshot segment* (skip when no snapshot selected): open the selected
  generation, verify header pins against `snapshot_base` and
  `current_snapshot` **and** `header.bootstrap_replica_node_ids` against
  this node's configured `root_range.bootstrap_replica_node_ids` (the built
  09c checked header only against the persisted base — a self-consistency
  check that cannot detect a data directory seeded from a different
  cluster), stream-decode all sections with CRC checks, and rebuild the
  base `SemanticReplay`. Verify `A_s`, tail and counts against the header.
  No retained-entry disposition recomputation is possible or needed for the
  purged prefix — the snapshot's own integrity (CRCs + strict decode +
  internal cross-checks) replaces it, and this is the explicit integrity
  trade: corruption *inside* a snapshot file that still passes CRCs is
  undetectable at startup, exactly as corruption inside `W` that passes
  frame CRCs is caught today only by the retained-log cross-check. See risk
  R-3 for the mitigation discussion (optional rebuild-compare audit mode).
  (b) *Unrotated-middle segment* (only when `wal_unrotated > 0`, i.e. a
  snapshot is selected whose prefix is still inside `commit.wal`): the bytes
  `WAL[0, wal_unrotated)` hold the frames for `(wal_base.log_id, L_s]`
  (genesis when `wal_base` is absent). This segment has exactly two
  sub-cases, and r2's single procedure was wrong in the second one: B5
  already pruned every rejection key at or below `L_s` (§6.3), so running
  today's disposition recomputation — which requires
  `rejections.get(key) == Some(reason)` for every rejected entry — over
  that span refuses every restart that ever rejected an entry in it; and
  once the span's base state is gone (entries purged, or
  `snapshot-<wal_base>.odsn` unlinked at a later B6) there is no
  `SemanticReplay` at `wal_base` or at `last_purged_log_id` to recompute
  dispositions from, nor any way to map WAL frames to retained entries
  (frames carry no Raft index and rejected entries emit no frame).
  (b1) *Transitional full check* — only while a genesis replay is still
  available: `wal_base` absent **and** `last_purged_log_id` absent, so the
  retained log still covers the first entry through `L_s` (the 09c shape,
  and 09d before its first purge, rotation, or install). Replay entries
  through `L_s` from `SemanticReplay::default()` with today's disposition
  recomputation and `RetainedWalVerifier` group checks, with one change:
  for entries at `index <= L_s.index` do **not** look up or count the
  rejection map (B5 pruned those keys in the same persist that selected
  the snapshot). At the entry whose full ID is `L_s` require the rebuilt
  `(A, tail)` to equal the header's `(A_s, tail)` and the verifier's
  `offset()` (§7.3) to equal `wal_unrotated` exactly. A rejection key at or
  below `L_s` that survived anyway is caught without parsing keys: segment
  (c) ends with `rejections.len() == suffix_matched_rejections`, so any
  unpruned key makes the counts differ and startup fails before mutation.
  (b2) *Strict-stream check* — every other case (`wal_base` is some
  earlier snapshot, or a purge already dropped the span's early entries):
  **no** `group_disposition` recomputation and **no** verifier-offset
  cross-check over this span. Strict-stream `WAL[0, wal_unrotated)`
  frame-by-frame with bounded scratch (frame headers and CRCs, strict
  record decode, strictly increasing `(tx_id, ts)` across the span's
  records): the total record count must equal
  `A_s - (wal_base.applied_normal_count or 0)`, and the final record's
  `(tx_id, ts)` must equal the snapshot tail. `wal_base` stores no tail
  (§7.1), so internal increase + final tail is all that can be checked
  against the base — the same integrity trade as (a), stated plainly. The
  strict-stream reader is its own bounded frame iterator (§7.3); it is not
  `RetainedWalVerifier`, whose group checks need the retained entries this
  sub-case no longer has at the span's base. Retained entries inside the
  span, when any survive (the `KEEP_LOGS` window above the purge point),
  get only envelope, contiguity, and — for the entry at `L_s.index` —
  full-ID equality with `L_s`, all in segment (c); their dispositions and
  rejection reasons are never recomputed here.
  (c) *Suffix segment*: today's R1, rebased — stream retained entries
  through exact `last_applied`, recompute dispositions for entries
  **after `L_s`** starting from the snapshot replay as the initial prefix,
  strict-decode `WAL[wal_unrotated, W)` with a start-at-offset
  `RetainedWalVerifier` (§7.3) fed by those suffix entries. Contiguity is
  required **from `last_purged_log_id.next_index()`** (from the first
  retained index before any purge), not from `L_s.index + 1`: with
  `KEEP_LOGS > 0` (and in 09c, where nothing is purged yet) the retained
  log legitimately starts below `L_s`, and r1's exact-`L_s + 1` rule would
  refuse every such restart. What retained entries at or below `L_s`
  receive depends on the sub-case above: in (b1) they were fully
  disposition-recomputed as the genesis replay; in (b2) they are checked
  only for envelope validity, contiguity from
  `last_purged_log_id.next_index()`, and full-ID equality at `L_s.index`
  when present.
  *Disposition agreement is mandatory, in the form each sub-case can
  check.* In (b1) the rebuilt full prefix still exists, so for every entry
  after `L_s` the disposition against the snapshot+suffix prefix must
  agree with the one against the rebuilt prefix — applied vs rejected, and
  the same rejection reason — and a rejected result must equal the
  persisted map entry. In (b2) no full prefix exists; the snapshot replay
  is authoritative, and each suffix disposition must agree with the
  persisted map directly (rejected with exactly the stored reason, applied
  with no stored key). Either way a `group_disposition` result is never
  swallowed: the built 09c's `Err(_) => {}` let a divergent snapshot start
  cleanly (an empty-records command even kept the final count check
  green); §12 makes propagation plus suffix-after-`L_s` tests (applied
  *and* rejected suffix entries, asserting the recovered
  `applied_semantic_snapshot()`) a 09c rework item. The rejection map is
  matched over the suffix only: B5 pruned it to indices `> L_s.index`
  (§6.3), P2 prunes by exact keys (§7.2), so R1' counts and verifies only
  keys whose entries it recomputed in this segment — the whole-map
  `rejections.len() == matched_rejections` equality applies to that
  suffix key set, never to keys at or below `L_s`, and is also what
  rejects a stale unpruned key in (b1).
- R2'. `truncate_and_sync(verified suffix W)` as today, now suffix-relative:
  the verified length is `wal_unrotated + verified suffix frame bytes`,
  still a single active-file length, and the intent/prefix bytes inside it
  are never truncated away by R2' — only rotation removes them. If a
  snapshot exists but purge/rotation never ran (crash between B5 and
  P2/rotation), `W` is still the full-WAL length, `wal_unrotated` records
  the pending boundary, and segments (b)+(c) have already validated the
  whole file against the snapshot.
- R3'. Persist v3 — the **single durable persist** for both migration and
  R0' in-memory intent resolution (the resolved selection/`wal_base`,
  `wal_generation` bumped only on the renamed-WAL adoption arms, both
  intents cleared) — with file + directory sync
  before publishing, `install_recovered_projection` with snapshot+suffix
  replay under the persisted watermark `(wal_generation, W)`, publish, then
  reclaim orphans (`.tmp` files, unselected generations whose loans are
  necessarily zero in a fresh process) — only now, after the selected state
  validated, and only files matching the exact snapshot/staging name shapes
  in the root-range directory: `snapshot-` + exactly 20 ASCII digits +
  `.odsn` (or `.odsn.tmp`), so a stray `snapshot-+5.odsn` is never parsed as
  generation 5 (the built 09c accepted any `u64`-parseable infix; §12 fixes
  it). After R3', attempt any due rotation (§7.3) as normal maintenance.

Restart with a partial snapshot (`.tmp` only, or unselected generation)
reduces to today's behavior plus orphan cleanup. Restart with a partial
purge (P2 durable, rotation not run) validates snapshot + middle + retained
suffix over the still-full WAL. Restart between successive snapshots
(`L_2` selected, `wal_base = L_1`, `snapshot-<L_1>.odsn` already unlinked)
validates through segments (b)+(c) without needing the unlinked file.
Restart with a partial install reduces to §8.3's matrix. Every cell is a
named crash-injection test in §12, including the fail-before-mutation cases
(v2 document carrying selection fields, `(current_snapshot: None,
snapshot_base: Some)`, a non-null intent in a lot that does not implement
it yet, `last_purged_log_id` set before its lot) asserting the files are
byte-identical afterwards.

## 9. Compatibility and upgrade

### 9.1 Version matrix

| Artifact | Today | ODB-RAFT-09 | Old binary reads new? | New binary reads old? |
|---|---|---|---|---|
| `raft-state.json` | v2 | v3 (v1/v2 accepted, migrated at startup) | No: v2 binary rejects `current_snapshot`/purge marker at startup; with no snapshot selected, v3 still fails its version check (`version != 1 && != 2`) | Yes, via the existing migration posture |
| `commit.wal` frames | v1 + v2, `CommitRecord` v2 | unchanged; suffix-only after rotation | Frames yes, but a suffix WAL without bootstrap fails old `validate_replay_sequence` | Yes, both full and (with snapshot) suffix |
| Snapshot file | none | `ODS1` format v1 | Ignored (unknown file) until the v3 state file makes startup fail anyway | n/a |
| Peer RPC frames | JSON `AppendEntries`/`Vote`; `InstallSnapshot` refused | same JSON frames; snapshot chunks on gated binary connections (§8.1) | JSON frames unchanged; binary connections never sent to old peers (§9.2) | Yes |

Downgrade is therefore a one-way door once a node selects its first
snapshot (and, strictly, once it rewrites state as v3). The upgrade runbook
must say: back up the data directory before enabling snapshots; rolling
back the binary after enablement requires restoring the backup or a full
re-sync from a still-unpurged peer. This matches the existing posture for
coordinated format upgrades (§5 of the forwarding note: "mixed-version
clusters … are outside scope" for that lot; here they are supported only in
the staged form below).

### 9.2 Two-phase enablement (mixed clusters)

Snapshot support ships behind configuration (§10) with safe defaults, in
two independently flippable capabilities — and, reconciling r1 with owner
decision D-6 (r1's §9.2/§10.1/§12 enabled the receiver in release builds with
no gate at all, which the decision never approved), both capabilities sit
behind the same production gate forwarding already uses (§10.1,
`validate_snapshot_gates()`): in a shipping build,
`OPENDB_RAFT_SNAPSHOTS=on` is refused at startup until ODB-RAFT-11, and the
test switch `OPENDB_TEST_RAFT_SNAPSHOTS=on` works only in the fixture build —
where by itself it grants permission (receiver + install + startup) without
enabling local builds, and `OPENDB_RAFT_SNAPSHOTS=on` is accepted only on top
of it (§10.1 gives the two predicates; r3 let the test switch enable builds
directly, which made "permitted with builds off" unconfigurable).
"Install-capable by default" below therefore means *by default within an
enabled (test, for now) deployment*, not "live on an unauthenticated port in
production".

- **Install-capable** (receiver + `install_snapshot` + snapshot startup +
  the install-driven `purge(L_s)` openraft queues right after every install,
  §2.5/§7.2): active whenever the gate above permits snapshots in this
  process, independent of the local build switch. An install-capable node
  with policy `Never` and builds off behaves exactly as today until a
  leader actually sends it a snapshot — which a pre-lot leader never does —
  and then installs and purges without its build switch ever being read by
  `purge`. When the gate does *not* permit snapshots (shipping build
  without test mode), the binary snapshot dispatch is not served and the
  JSON `InstallSnapshot` arm keeps today's
  vote-observation-plus-`Fatal` refusal verbatim — which is also what keeps
  the incapable-peer signal below meaningful. In that gated mode
  `install_full_snapshot` is never reached, so its queued purge never
  arises either.
- **Build-and-send** (`SnapshotPolicy` non-`Never`, byte watchdog on,
  `full_snapshot` sending; r2 called this "build-and-purge" and put purge
  acceptance behind it, which §7.2 now forbids): ships **disabled** by
  default (`OPENDB_RAFT_SNAPSHOTS=off`). Purge *acceptance* is not part of
  either capability: it follows the durable selection alone (§7.2 P1).
  What this switch gates is creating new selections other nodes may have
  to install. The danger it gates: a new leader purges
  entries a pre-lot follower still needs; that follower refuses
  `InstallSnapshot` with today's `Fatal`, replication to it stalls (backs
  off, cluster keeps quorum without it), and it can only recover by
  upgrading. No data loss, but an availability trap during rolling upgrade.

Rolling upgrade procedure (documented in the 09f lot, tested in 09g):

1. Upgrade every voter to the new binary (build switch off). Cluster runs
   exactly as before; the merged 09c writes v3 lazily (only when a snapshot
   is first selected), so a binary rollback during phase 1 still works.
2. Flip `OPENDB_RAFT_SNAPSHOTS=on` on all voters (rolling restart). That
   flip is the *operator arm* for D-9, not by itself permission to build:
   no voter builds or sends until the cluster is *finalized* (below).
   Once finalized, the first build+purge can happen anywhere; every peer
   can install.
3. Learners may be added (§8.4).

**Finalized cluster version (D-9, decided 2026-12-18; lot 09f).** Snapshot
builds activate only once every voter is confirmed on a snapshot-capable
binary — CockroachDB's cluster version in miniature (the version is
finalized only after every node reports the new binary) with etcd's
advertisement mechanism (members advertise their version and the cluster
version is the minimum over members). TiKV's ordering-only discipline and
PostgreSQL's retention-pinning analogue are recorded in the closed OQ-1
text; D-9 deliberately does not rely on ordering alone. The mechanism has
five parts, all in 09f:

- *Advertisement.* Each voter advertises `snapshot_receive_version`
  (`0` = cannot receive/install snapshots, `1` = serves the 09e binary
  receiver for ODS1 v1) plus `binary_version` (observability only; never
  compared). The carrier is one new JSON peer-RPC method,
  `SnapshotCapability`, on the existing peer listener — there is no hello
  or peer-status RPC today to extend (§15 r5 verification), and a new
  method keeps the change inside `handle_peer_rpc`'s dispatch. The
  handler is read-only (no vote observation, no store mutation, no
  `RaftCore` call beyond reading local predicates), answers in *every*
  build including gated-off shipping builds (`0` when
  `snapshots_permitted()` is false, `1` when true), and reports the
  responder's own finalized/build-active view for observability. A
  pre-09f binary does not know the method tag: its frame decode fails and
  the connection closes with no response. The prober therefore treats
  *any* non-response (decode failure, EOF, timeout, connect failure) as
  "unknown", never as confirmed capable and never as the D-3 incapable
  flag below — finalization requires positive `1` responses, so absence
  of evidence fails closed (no builds) without mislabelling a restarting
  peer. Probes use one fresh connection per attempt (as `full_snapshot`
  does), a short timeout, and backoff toward unknown peers so a mixed
  cluster does not spam old binaries.
- *Confirmation.* Every permitted node runs a harness-owned prober beside
  the §6.3 B6 forwarder (the store still holds no `Raft` handle and no
  sockets). It probes every other voter in the *effective* membership
  (read through `raft.with_raft_state` / metrics, never the genesis
  `initial_peers` list, so membership changes are honoured) and keeps
  `{receive_version, binary_version, observed_at}` per voter in the
  runtime policy. Self-confirmation is local (`snapshots_permitted()`),
  so a single-node cluster (effective voter set `{self}`, non-empty)
  finalizes with no probe at all. A peer counts as confirmed only on a
  fresh explicit `1` (observed within the prober's freshness window);
  `0`, stale, and unknown all count as unconfirmed. An **empty**
  effective voter set counts as unconfirmed as a whole, never as
  vacuously all-confirmed (r5b): before `initialize_cluster()` has run
  (the harness spawns its background tasks right after `Raft::new`, and
  the node entrypoint calls `initialize_cluster()` only after the
  harness returns), on a follower that has not yet received the genesis
  membership, and in 09g join mode before the join snapshot arrives,
  there are 0 effective voters, the prober confirms nobody, and no latch
  is written — "self plus every effective voter" below is only ever
  evaluated over a non-empty set.
- *Finalization latch.* A node finalizes locally when the operator arm
  (`OPENDB_RAFT_SNAPSHOTS=on`, §10.1) **and** full confirmation (self plus
  every voter of a **non-empty** effective voter set,
  `!effective_voters.is_empty()` — r5b) hold at the same time. There is no separate
  finalize switch and no force/override in 09f: an unreachable or
  un-upgraded voter blocks finalization until it is upgraded or removed
  from membership, which is exactly the window D-9 exists to close.
  Finalizing persists a monotonic latch —
  `{finalized: true, confirmed_voters, receive_version}` — to
  `snapshot-cluster-version.json` beside `raft-state.json`
  (tmp + `sync_all` + rename + directory sync, the
  `write_state_file_atomic` discipline; `#[serde(deny_unknown_fields)]`).
  A separate file, not a `raft-state.json` field, so latching before the
  first selection does not force a v3 document and phase-1 binary
  rollback stays possible (an old binary ignores the unknown file, as it
  ignores snapshot generation files); a replicated Raft-log record was
  rejected for 09f because no control-record type exists — it would need
  a new WAL disposition, `A`-count and snapshot-header semantics for a
  fact each node can re-derive by probing (D-9). The latch is loaded and
  validated **at the top of `open_with_policy`, before
  `RootRangeRaftStoreState::load`** (r5b — "in `open()` before
  `Raft::new`" was too weak: in the merged store, `open_with_policy`
  runs `RootRangeRaftStoreState::load` — which executes R2'
  `wal.truncate_and_sync` whenever a state file exists, plus R3'
  `state.persist()` on its migration/intent arms — then
  `reclaim_snapshot_orphans` and `attempt_wal_rotation`, all before
  `Raft::new`, so a latch loaded anywhere later than the top of
  `open_with_policy` would still let a corrupt latch fail startup only
  *after* WAL, state and snapshot files had already been mutated). The
  test-only `open()` delegates to `open_with_policy`, so this one point
  covers both entry points. Validation is exact: absent means
  unfinalized; a present latch must decode under
  `#[serde(deny_unknown_fields)]` with `finalized == true`,
  `receive_version == 1` **and `confirmed_voters` non-empty** (r5b: an
  empty set is exactly the vacuous latch the empty-voter-set guard
  forbids) — anything else, unreadable, undecodable, `finalized: false`,
  or a `receive_version` other than `1`, is corrupt and fails startup
  before any mutation or serving (the R1 posture — the operator repairs
  or explicitly deletes it; it is never guessed away). No code path writes `finalized: false` over `true`, and
  no timeout, probe failure or restart clears it: finalization is a
  historical fact about the cluster, distinct from whether builds are
  *currently* active (next bullet). A restarted node honours its latch; a
  new leader honours its own latch or, if it never latched (it was down
  while peers finalized), re-derives finalization by probing before its
  first build — either way it cannot build on a stale assumption, and it
  never needs another node's word for the latch.
- *What the latch gates.* Only build activation, through the §10.1
  effective predicate: `snapshot_build_enabled()` (effective) =
  configured-on (§10.1) **and** `snapshot_finalized()` (§10.1 gives the
  exact formula: latch `finalized`, current voter set non-empty, and
  every current voter in the effective confirmed set — latched or
  freshly confirmed, minus any voter freshly advertising `0`) **and**
  not D-3-suppressed. Its existing call sites are the whole enforcement
  surface — §6.3 case-3 spawn (returns `None`),
  `full_snapshot` sending (returns `Unreachable`),
  `has_watchdog_pending()` (reports non-actionable) — plus the 09f
  policy/watchdog arming that reads the same predicate. *Activation
  nudge (r5b).* Thresholds crossed while builds were inactive do not by
  themselves start a build when the predicate activates: pre-activation
  `LogsSinceLast` attempts advanced openraft's `snapshot_tried_at`
  (§6.3 case 3), so the entry-count policy will not refire until another
  threshold accrues, and a byte-watchdog crossing survives only as the
  preserved `watchdog_pending` flag (§6.1, §6.3). Whenever the prober /
  harness observes `snapshot_build_enabled()` transition
  `false -> true` — the latch write that finalizes, or the fresh
  confirmation (or fresh `1` replacing a fresh `0`) that clears a
  `membership-unconfirmed` pause — it therefore wakes the store's
  watchdog `Notify` and issues a one-shot `raft.trigger().snapshot()`
  iff `watchdog_pending` is set **or**
  `last_applied.index - current_snapshot_index >= log_threshold`
  (taking the current snapshot's covered index as `0` when there is no
  selected snapshot). The one-shot is a manual trigger, so it reaches
  `try_create_snapshot_builder(false)` directly instead of through
  `should_snapshot()` and is not suppressed by the advanced
  `snapshot_tried_at`; it still passes through §6.3 case 3, so a
  predicate that has flipped back refuses harmlessly (and preserves
  `watchdog_pending`, case 3). This nudge is what makes §12 09f's
  "builds start without further operator action" true when the
  threshold entries accrued *before* finalization and writes then stop;
  it is harness behavior, not an operator action and not a fourth
  enforcement call site. Sending an
  already-selected snapshot is deliberately *not* split out in v1: before
  finalization there is normally no selection to send except an installed
  one, and one predicate keeps the Rule S-8 audit to three call sites.
  The latch and the capability map are never read by `purge`,
  `install_snapshot`, `get_current_snapshot`, the §6.4 startup force
  path, or startup recovery of an already-selected snapshot — a node that
  restarts unfinalized (or gated off) with a selected v3 snapshot still
  loads it, still installs when permitted, and still executes the purge
  openraft queues after that install (§7.2).
- *Later membership changes (09g interplay).* Finalized does not mean
  builds can never pause again. The effective predicate re-checks the
  *current* voter set on every build decision (§10.1 exact formula).
  Three rules together define it (r5b; r5 stated only the first and, for
  removals, contradicted the third). **(a) Growth.** If membership grows
  to include a voter outside `confirmed_voters` with no fresh `1`
  advertisement, builds pause (reason `membership-unconfirmed`, §10.3)
  until the prober confirms it, at which point the latch file is
  re-persisted with the enlarged set (still monotonic `true`).
  **(b) Removal prunes (r5b).** On observing an effective membership
  that no longer contains a voter listed in `confirmed_voters`, the
  prober drops that ID from its runtime confirmed set at once and
  re-persists the latch (same tmp + `sync_all` + rename + directory-sync
  discipline, `finalized` stays `true`) with `confirmed_voters` set to
  the confirmed *current* voters — the surviving latched IDs plus any
  freshly confirmed current voter. If that set would be empty, the
  rewrite is deferred instead of writing the invalid empty set the
  load validation above rejects: builds are already paused by the
  subset check (or the empty-current-voters guard), and the next
  re-persist, once some current voter is confirmed, writes the pruned
  set. A pruned ID has lost its historical confirmation persistently:
  **re-adding the same node ID later — on any binary — needs a fresh
  `1`**, so a re-added non-capable binary pauses builds on detection
  exactly like a newly introduced voter ID. (r5's "removals need no
  rewrite because the check is current ⊆ confirmed-or-fresh" is
  withdrawn: with no prune, a removed-then-re-added ID `V` stayed in
  `confirmed_voters`, the subset check stayed `true`, and the
  builds-pause-on-detection claim below was false for re-added IDs.)
  **(c) Fresh `0` subtracts, stale/unknown does not (r5b, strengthened
  beyond the review's prune alone — pruning handles re-added IDs but
  not a voter that never left).** A *fresh* explicit `0`
  (`not-capable`) from a current voter removes that voter from the
  effective confirmed set while the observation is fresh, even when the
  voter's ID is in the latched `confirmed_voters`: builds pause (reason
  `membership-unconfirmed`, §10.3; the per-peer `state: "not-capable"`
  distinguishes this sub-case from a merely unconfirmed voter) until a
  fresh `1` restores it — no latch rewrite is needed for a voter
  already in the set, and the latch file is never rewritten `false`.
  This is confirmation accounting, not the D-3 flag (which an explicit
  `0` still never sets, below). Conversely, a latched voter that is
  merely stale or `unknown` (no fresh response, no fresh `0`) keeps its
  historical confirmation: no timeout, probe failure or restart makes a
  finalized cluster's builds wait for fresh probes of already-confirmed
  voters (previous bullet). Fresh probes therefore only ever *add*
  voters outside the latch, *restore* a voter subtracted under this
  rule on a fresh `1`, or *subtract* a voter on a fresh `0` — they are
  never a blanket re-confirmation requirement. Learners do not block
  finalization or builds — they hold no vote and a pre-09 binary cannot
  join at all (no join mode, §8.4) — but 09g's promotion path must
  require a fresh capability confirmation for the candidate *before*
  `change_membership` promotes it, and a leader never sends a snapshot
  to a learner that has not advertised `1` (its catch-up stalls; voters
  are unaffected). Re-adding a non-capable binary as a voter after
  finalization is an operator error the runbook forbids: builds pause
  on detection — by rule (b) when the ID was pruned and returns without
  a fresh `1`, by rule (c) when it advertises `0`, and for a binary so
  old it gives no advertisement at all by rules (a)/(b) (pruned or
  never-confirmed IDs are `unknown`, hence unconfirmed) — while
  already-purged progress stands, and that voter stalls until upgraded
  — the same availability trap as below, reachable now only by an
  explicit post-finalization membership action. Two cases still rely
  on D-3 as the late damage limiter rather than on detection, because
  no advertisement evidence distinguishes them before the first send:
  a voter that *lies* (freshly advertises `1` but refuses the actual
  install), and a voter downgraded *in place* — same ID, still a
  member, never removed — to a binary with no `SnapshotCapability`
  method at all, which presents only as stale/`unknown` and is
  therefore indistinguishable from a voter that is merely down or
  restarting (treating `unknown` as blocking would revoke the latch
  rule above and pause builds whenever any confirmed voter stopped
  answering probes). A binary that answers `SnapshotCapability` at all
  answers `0` when gated off, so rule (c) covers every downgrade to a
  09f-or-later build; only pre-09f binaries fall in this
  detection-blind case.

Frame/version negotiation (r5): r1-r4 avoided a capability handshake and
relied on configuration phase plus the runtime guard below. D-9 reverses
that avoidance for exactly one narrow purpose — the read-only
`SnapshotCapability` advertisement above, added as a fourth
`RootRangeRaftRpcRequest` method beside AppendEntries/InstallSnapshot/Vote.
Nothing else negotiates: JSON frames still carry no version field, and the
binary snapshot protocol keeps its own `S`+version prologue. The runtime
guard keeps its deliberately narrow trigger as the *damage limiter* behind
finalization. A peer is marked snapshot-incapable for the process
lifetime **only** on the explicit pre-lot refusal — the JSON `InstallSnapshot`
`Fatal` response carrying "disabled in milestone 1" (preserved verbatim by
gated builds, above). A closed connection, an EOF after a binary `H` frame,
or any other send failure is *not* evidence (it is just as likely a restart
or a TCP reset) and must never set the flag; r1 counted it, which would have
let one flapping peer suppress snapshots cluster-wide until restart.

D-3 enforcement then works by **suppressing builds, never by failing
purge**: while any voter is flagged incapable, `try_create_snapshot_builder(false)`
returns `None`, the byte watchdog is paused, and no background build starts
(§6.1) — so no new snapshot is selected and `calc_purge_upto` cannot advance
past the snapshot that already existed when the flag was set. r1's mechanism
(a store-level guard inside P1, optionally purging to a per-peer minimum
match index) is removed: in 0.10.2 a purge error stops the leader and an
`Ok`-without-purging desyncs the engine (§2.5, §7.2), so neither form of it
can be implemented. Two honest limits follow. First, runtime detection is
inherently *late*: `full_snapshot` only runs after a purge has already
deleted logs the peer needs, so the flag limits further damage but cannot
prevent the first purge. At r4 the phase discipline above was therefore
the primary guard; at r5 (D-9) finalization is the primary guard — no
first build, hence no first purge, until every voter has positively
advertised capability — the phase discipline tells the operator *when* to
arm, suppression still limits damage if an incapable voter appears
afterwards (downgrade, wrong-binary restart, post-finalization membership
error), and neither replaces the other. One as-built hazard 09f must code
around: the merged sender's *local* gate-off refusal in `full_snapshot`
also contains the substring "disabled in milestone 1", inside a
`StreamingError::Unreachable` the leader creates itself without contacting
the peer. Only the receiver's JSON `Fatal` response carrying that string
may set the flag; a locally generated `Unreachable`, a capability-probe
non-response, and an explicit capability `0` (which means "confirmed not
capable" for finalization, and — while fresh, r5b rule (c) above —
subtracts the voter from the effective confirmed set so builds pause,
but is still a different fact from the D-3 flag: it is cleared by a
fresh `1`, where the D-3 flag lasts the process lifetime) must never
set it.
Second, a purge already scheduled from the pre-flag snapshot still executes;
the stuck peer then stalls until it upgrades, exactly the availability trap
described above, with no data loss. D-3's decided intent — block purge
progress while an incapable voter exists — is preserved; its mechanism
changed because the decided mechanism is unimplementable on this openraft
version. The residual first-purge window was OQ-1; D-9 closes it by
finalization (the closed-questions section keeps the full record).
UNVERIFIED-5 (per-peer match-index metrics) stays retired: neither guard
needs it.

Re-verification at r5 (Fatal purge; no new Fatal path from D-9). The claim
that refusing purge is `Fatal` in openraft 0.10.2 was re-read in the
vendored sources for this revision: `LogHandler::purge_log`
(`engine/handler/log_handler/mod.rs`) calls `accept_purge` *before*
queueing `Command::PurgeLog`; `RaftCore::run_purge_log`
(`core/raft_core.rs`) runs `log_store.purge(...).sto_write_logs()?`
inside `run_command`, whose `?` surfaces as `Fatal` and stops the core;
`handle_state_machine_result` does the same for state-machine results.
So a policy `Err` from `purge()` still stops the leader and an
`Ok`-without-purging still desyncs the engine — unchanged from §2.5.
D-9 adds no path onto any of those: the capability handler returns only
connection errors outside `RaftCore`; the prober task holds no store lock
across the network and reports only through atomics/metrics; latch I/O
runs at the top of `open_with_policy` (before
`RootRangeRaftStoreState::load` and therefore before `Raft::new`, where
failure is a startup failure, not a core `Fatal`) and at finalize /
latch-rewrite time in the prober/harness (where
failure records `lastError` and leaves builds inactive — it is never
returned from `build_snapshot()`, `install_snapshot()`,
`get_current_snapshot()` or `purge()`); and the effective predicate is
consulted only where `None`/`Unreachable`/non-actionable are already the
non-fatal answers. Lot 09f acceptance must grep-prove the negative space
(no finalized/capability read inside `purge` or `install_snapshot`) in
addition to the behavioral tests (§12).

### 9.3 Existing data directories

- No snapshot, v1 or v2 state: startup migrates as today (R1-R3), keeps
  full history, snapshots remain off until enabled. The first enabled
  build snapshots the current applied state, which may cover years of
  history in one encode — duration and scratch disk for one full-size
  snapshot must be budgeted (§10, failure mode F-2).
- Historical WAL fixtures (0.9-era v1 frames, legacy decimal encodings —
  see the `round6_*` / `round5_*` tests and `raft/fixtures/`) still
  migrate through R1 before any snapshot exists, so the builder only ever
  encodes current-version in-memory state. The snapshot codec never has to
  understand legacy WAL *frame* encodings; that is a deliberate benefit of
  the materialized design. It does have to preserve legacy *key* state that
  survives into memory: tables carrying migrated rows with pre-semantic
  physical keys keep `legacy_json_keys` set, the format stores it, and the
  decoder validates those keys by normalization instead of exact
  re-encoding (§4.3, §5.2) — a snapshot of such a cluster must build,
  transfer and restore without weakening later duplicate-PK checks.
- A data directory copied from a standalone node: unchanged behavior —
  Raft open with non-empty WAL and no state file still fails. Snapshots do
  not become a standalone-to-Raft conversion path in this lot.
- (r5, from 09f) `snapshot-cluster-version.json` present with
  `finalized: true` in a copied/restored data directory is honoured as
  written (it is node-local durable state, backed up and restored with
  the directory like `raft-state.json`); restoring one node's directory
  onto a different cluster is already outside support for the same reason
  `raft-state.json` is. Deleting the latch file is the explicit,
  logged operator reset to unfinalized — builds stay off until
  re-finalization; nothing deletes it automatically.

## 10. Configuration, limits and observability

### 10.1 Configuration knobs

All knobs follow the existing `NodeConfig` clap/env pattern
(`crates/opendb-node/src/config.rs`) and are threaded into
`root_range_raft_config()` and the store; consensus stays free of env
reads. New builder API on `RootRange::new_raft_backed_with_commit_delay`
gains a `SnapshotConfig` parameter struct in `opendb-consensus` (lot 09f),
carrying the knobs below plus `binary_version` (the node's crate version,
threaded from `opendb-node`; consensus tests use a fixed test string) for
the §9.2 capability advertisement. The default boundary is exact (r5b):
`RootRange::new_raft_backed` **keeps its current three-argument
signature** and delegates with `WalCommitDelay::default()` plus
`SnapshotConfig::default_for_build()`; only
`new_raft_backed_with_commit_delay` gains the parameter.
`SnapshotConfig::default_for_build()` is the resting/test default —
gates from `SnapshotGates::default_for_build()` (shipping `disabled()`,
fixture/test `install_only()`), the table's default knob values below,
and the fixed test `binary_version` string — so every existing
`new_raft_backed` caller keeps today's resting behavior with no
call-site change: the `root_range.rs` suites and the test-only callers
in `crates/opendb-node/src/database.rs` and
`crates/opendb-node/src/pgwire.rs` (all under their `mod tests`, as
built) compile unchanged, and `pgwire.rs` therefore stays out of 09f's
file list (§12). The only production caller,
`crates/opendb-node/src/main.rs` (`open_root_range`, already on
`new_raft_backed_with_commit_delay` as built), passes the
`NodeConfig`-derived `SnapshotConfig` instead. As built at 09e none of
the `SnapshotConfig` threading exists
yet: `NodeConfig` has no snapshot fields, there is no
`validate_snapshot_gates()` or `SnapshotConfig`, and the gates rest at
`SnapshotGates::default_for_build()` (shipping `disabled()`, fixture/test
`install_only()`) with chunk/timeout constants in `raft.rs` — 09f replaces
that build-time default with the threaded config without changing the
resting behavior in any cell (§12).

| Env var | Default | Meaning |
|---|---|---|
| `OPENDB_RAFT_SNAPSHOTS` | `off` | Master switch for build-and-send (§9.2) and the D-9 operator arm. `off` = `SnapshotPolicy::Never`, no local builds, no sending; install (and the purge openraft queues after it, §7.2 — `purge` never reads this switch) still accepted when the D-6 gate permits. `on` *arms* policy + watchdog + sending where the gate already permits snapshots; builds/sends activate only once the cluster is finalized (§9.2, effective predicate below). Refused at startup in shipping builds until ODB-RAFT-11 and in every build while `OPENDB_TEST_RAFT_SNAPSHOTS=off`; accepted before ODB-RAFT-11 only in a fixture build with the test switch on (`validate_snapshot_gates()`, below). No separate finalize env var in 09f (D-9): this switch on every voter plus positive capability advertisements is the whole operator action |
| `OPENDB_TEST_RAFT_SNAPSHOTS` | `off` | Test-fixture permission switch mirroring `OPENDB_TEST_FORWARD_WRITES`: in a `test-forward-auth` fixture build it grants gate permission (receiver + install + snapshot startup) without enabling local builds by itself, and it is refused in any other build. Sets a `snapshot_test_mode` flag on `/status` (like `forward_test_mode`), so a test-enabled process is never mistaken for a production-safe one |
| `OPENDB_RAFT_SNAPSHOT_LOG_THRESHOLD` | `5000` | `SnapshotPolicy::LogsSinceLast(N)` when on. Matches openraft's own default so behavior is unsurprising |
| `OPENDB_RAFT_SNAPSHOT_BYTE_THRESHOLD` | `256MiB` | Byte watchdog: trigger a snapshot when retained-log + WAL-suffix bytes since `L_s` exceed this. `0` disables the watchdog |
| `OPENDB_RAFT_SNAPSHOT_CHUNK_BYTES` | `1MiB` | Transfer chunk payload. Also fed to openraft `snapshot_max_chunk_size`. 1 MiB keeps binary frames small enough to interleave with replication latency goals. Hard startup bound: `>= 1` and `<= MAX_RAFT_RPC_FRAME_LEN - 13` for binary framing (4 length + 1 kind + 8 offset) — and, if the D-2 base64 fallback is ever used, small enough that the *encoded* JSON frame stays under the same cap; values outside the bound are refused before binding, never clamped silently |
| `OPENDB_RAFT_SNAPSHOT_MAX_BYTES` | `0` (unlimited) | Hard cap on one snapshot file the receiver will stage and the builder will produce. `0` = bounded only by disk. Nonzero is the DoS guard until ODB-RAFT-11; exceeding it fails the build/transfer, never truncates state |
| `OPENDB_RAFT_SNAPSHOT_KEEP_LOGS` | `1000` | openraft `max_in_snapshot_log_to_keep`: entries retained past the snapshot point so slightly-lagging followers still catch up by log, not snapshot |
| `OPENDB_RAFT_SNAPSHOT_TRANSFER_TIMEOUT_SECS` | `300` | Whole-transfer and per-chunk idle bounds on both sides; expiry abandons staging / returns `Unreachable` |
| `OPENDB_RAFT_SNAPSHOT_MIN_FREE_BYTES` | `1GiB` | Build/receive refuse to start when free space on the data-dir filesystem is below this (checked via file length budgeting, not `statvfs` guesswork where unavailable — UNVERIFIED-6: exact free-space API without a new dependency; `std::fs` has none, so lot 09f either uses the already-vendored libc surface transitively or downgrades this to a staging-bytes budget check. Record the choice in the lot) |

Validation mirrors existing config: parse at startup, fail before binding
any socket, `0` rejected where it would mean "snapshot every entry"
(threshold) or "no bytes per chunk".

The D-6 gate is one function beside `validate_forwarding_gates()` in
`config.rs`, called from `main.rs` at the same pre-bind point:
`validate_snapshot_gates()` refuses `OPENDB_TEST_RAFT_SNAPSHOTS=on` outside
the fixture build (same `TEST_FORWARD_AUTH_ENABLED`-style build constant;
the shipping-build compile-time assertion in `main.rs` extends to it), and
refuses `OPENDB_RAFT_SNAPSHOTS=on` whenever snapshots are not thereby
permitted — in shipping builds, where the test switch can never take
effect, until ODB-RAFT-11 (same message shape as the forwarding refusal),
and in fixture builds while the test switch is off. Only a fixture build
with the test switch on accepts `OPENDB_RAFT_SNAPSHOTS=on` before
ODB-RAFT-11. This deliberately diverges from forwarding, whose
`validate_forwarding_gates()` refuses `OPENDB_FORWARD_WRITES=on`
unconditionally: forwarding has one capability, snapshots have two (§9.2),
so the test switch must be able to grant install permission alone and the
master switch alone must arm building. Two derived predicates drive the
rest of the node, mirroring `forward_test_enabled()` in shape:
`snapshots_permitted()` (fixture build and test switch on — gate allows
receiver + install + snapshot startup in this process; exactly what
`snapshot_test_mode` reports) and `snapshot_build_enabled()`. At r4 the
second was `snapshots_permitted() && OPENDB_RAFT_SNAPSHOTS == on`, and the
merged 09e code implements exactly that as
`SnapshotRuntimePolicy::snapshot_build_enabled()` over the two gate
bools. From 09f (D-9) the *name* keeps its call sites but becomes the
effective predicate
`snapshot_build_configured() && snapshot_finalized() && !snapshot_build_suppressed()`,
where `snapshot_build_configured()` is the r4 formula,
`snapshot_build_suppressed()` is the D-3 incapable-voter flag, and
`snapshot_finalized()` is exactly (r5b — r5's "reads the §9.2 latch
plus current-voter confirmation" was ambiguous and is replaced by this
formula; all terms are over the *effective* membership read at the
decision point, §9.2 rules (a)-(c)):

```
freshly_confirmed_voters = { current voters with a fresh explicit 1 }
fresh_not_capable_voters = { current voters with a fresh explicit 0 }
effective_confirmed      = (latch.confirmed_voters ∪ freshly_confirmed_voters)
                           \ fresh_not_capable_voters
snapshot_finalized()     = latch.finalized
                           && !current_voters.is_empty()
                           && current_voters ⊆ effective_confirmed
```

Read literally, this does **not** require fresh probes for all voters
after latching: a current voter in `latch.confirmed_voters` with no
fresh response at all (stale or `unknown`) satisfies its term — no
timeout, probe failure or restart clears a latch (§9.2). Fresh results
matter only at the margins: a fresh `1` admits a voter outside the
latched set (growth, or a re-added ID after its removal pruned it from
`latch.confirmed_voters`, §9.2 rule (b)), and a fresh `0` subtracts a
voter even inside the latched set for as long as that observation is
fresh (§9.2 rule (c), the r5b strengthening). With no latch file,
`latch.finalized` is `false` and `latch.confirmed_voters` is empty, so
`snapshot_finalized()` is `false` for every non-empty voter set (and
the `!current_voters.is_empty()` guard keeps the pre-initialization /
pre-genesis / join-mode empty set `false` even vacuously, r5b). It drives policy, watchdog and sending; it drives
nothing inside `purge` or `install_snapshot`, which consult none of the
three (§7.2, §9.2). The fixture build therefore rests in one of three
permitted states — test on + master off (permitted, builds off: Rule S-7's
second mode, the 09e and 09g regressions), test on + master on +
unfinalized/suppressed (permitted, armed, builds inactive), or test on +
master on + finalized (permitted, builds on) — while test off is
not-permitted whatever the master switch says (master on alone fails
startup), so the default `off`/`off` environment keeps today's
byte-for-byte behavior even under `make test-test-forward`. D-10
(2026-12-18) settles the D-6 sub-option as refused-in-shipping (OQ-2
option 1, the 09e behavior): there is no warn-and-flag predicate variant
in this spec from r5 on. When not
permitted, §9.2's gated behavior applies: no binary snapshot dispatch, the
JSON `InstallSnapshot` refusal stays byte-identical to today, and a v3 state
file with a selected snapshot still loads (refusing to *start* would brick a
node that once ran with snapshots; the gate governs new builds and peer
installs, not recovery of durable state). `/status` exposes
`snapshot_test_mode` beside `forward_test_mode`.

### 10.2 Limits (enforced before allocation, Rule S-6)

- Header JSON ≤ 1 MiB; one section ≤ 16 MiB; chunk payload = configured
  chunk size; one in-flight decode buffer per section; builder scratch =
  one row-section buffer (≤16 MiB) + one chunk buffer. Peak extra memory
  for build is therefore ~32 MiB plus the pinned state itself (already in
  memory), independent of database size. Install/decode peak = decoded
  `SemanticReplay` (the state itself, unavoidable) + one section buffer.
  The existing 64 MiB per-unit SQL execution budget is untouched; snapshot
  work is not charged to client units.
- Row/section counts from headers are cross-checked incrementally, never
  pre-allocated from. String/collection growth inside JSON payloads is
  bounded by the section length already read from a synced local file or
  counted off the wire before write (§8.2).
- One concurrent build and one concurrent incoming transfer per node.
  Outgoing transfers are per-peer replication tasks (openraft-owned); each
  holds one chunk buffer plus a file handle. With N voters the leader's
  worst extra memory is N chunk buffers.

### 10.3 Observability

- Raft metrics already exposed internally (`RaftMetrics::snapshot`,
  `purged`, `last_applied`) are surfaced on `/status` beside the existing
  recovery block (`crates/opendb-node/src/health.rs` `RecoveryStatus`):
  `snapshot: { lastLogId, generationIndex, bytes, builtDurationMs,
  lastError }`, `purgedLogId`, `retainedLogEntries`, `walSuffixBytes`,
  and per-node transfer state (`sendingTo`/`receivingFrom` with bytes
  done/total). From 09f (D-9) `/status` also carries
  `snapshotCluster: { receiveVersion, binaryVersion, finalized,
  confirmedVoters, buildActive, buildInactiveReason, peers: [{ nodeId,
  receiveVersion, binaryVersion, state, observedAgeMs }] }`. The field
  contract is exact (r5b; r5 left both questions open). Top-level
  `receiveVersion` / `binaryVersion` describe *this* node;
  `confirmedVoters` is the latched `confirmed_voters` set (§9.2,
  including its removal pruning) and is `[]` while unfinalized;
  **`peers` excludes self** — it lists every *other* effective voter
  (effective voters minus this node; learners are not listed, matching
  the §9.2 probe set), sorted by `nodeId` so the shape is stable for
  golden JSON. Per-peer `state` is `confirmed` (fresh explicit `1`) /
  `not-capable` (fresh explicit `0`) / `unknown` (no fresh response:
  never observed, or the last response is older than the freshness
  window) / `incapable-flagged` (D-3, which overrides the other three
  for display while the flag lasts). Per-peer `receiveVersion`,
  `binaryVersion` and `observedAgeMs` follow one rule in every state:
  they carry the last successful `SnapshotCapability` response from
  that peer, with `observedAgeMs` the age of that response in
  milliseconds — **all three `null` iff that peer has never been
  successfully observed** (in particular, a never-observed `unknown`
  peer is exactly `{ receiveVersion: null, binaryVersion: null,
  observedAgeMs: null }`). A peer that was observed and went stale
  therefore reads `state: "unknown"` with its last `receiveVersion` /
  `binaryVersion` retained and `observedAgeMs` past the freshness
  window: the values are history for diagnosis, never confirmation
  input — the §10.1 formula still only counts *fresh* `1`/`0`. (The
  rejected alternative, `null` whenever `state == "unknown"`, would
  blank exactly the staleness duration and last-seen version an
  operator opens `/status` to find.) `buildInactiveReason` is `null`
  when active, else one of `gate-not-permitted`, `build-switch-off`,
  `awaiting-voter-confirmation`, `membership-unconfirmed`,
  `incapable-voter-detected` (checked in that precedence, so the
  operator always sees the outermost reason builds are off), where
  `awaiting-voter-confirmation` means no latch has been written yet
  (including the empty-effective-voter-set window, r5b §9.2) and
  `membership-unconfirmed` means a latch exists but
  `snapshot_finalized()` is currently `false` for a current-voter
  reason — an empty (not yet known) current voter set, a current voter
  outside the effective confirmed set, or a current voter freshly
  advertising `0` (the per-peer `state` distinguishes these).
  `finalized` reports the durable latch, `buildActive` the §10.1
  effective predicate — the two differ exactly while a current voter
  is unconfirmed, freshly not-capable, or flagged, which is the
  field-diagnosis pair for "why did builds pause". As built
  at 09e `/status` carries none of this (`RecoveryStatus` has only
  `forwardTestMode` beside the recovery fields); the whole snapshot block
  including `snapshotTestMode` lands in 09f. `/ready` semantics do not change: a node mid-install is
  not ready until R3'/I5 publishes, because publishing is what makes its
  state readable — same rule as startup recovery today.
- Perf counters follow the `PerfCounter` pattern
  (`crates/opendb-common/src/perf_timing.rs`): `raft.snapshot.build`,
  `raft.snapshot.encode`, `raft.snapshot.install_decode`,
  `raft.snapshot.transfer_send`, `raft.snapshot.transfer_receive`,
  `raft.snapshot.purge`, `raft.snapshot.wal_rotate`. Sizes and durations
  appear in the existing perf dump; no new metrics dependency.
- Structured `tracing` events at every crash-point transition (B4/B5,
  P2, W3/W4, I2/I4, transfer start/abort/done) with generation index,
  `last_log_id`, byte counts and elapsed time. These log lines are the
  field-diagnosis surface for "which step did the crash interrupt", so
  lot acceptance includes asserting the event sequence in crash tests
  where practical.

## 11. Failure modes

| ID | Failure | Behavior | Recovery |
|---|---|---|---|
| F-1 | Build encode/IO error, ENOSPC during B2-B4 (incl. mid-encode, sync, verify, rename) | Background task deletes staging, records `snapshot_build_failures` + `lastError`, exits; **openraft is never notified** (an `Err` there would stop `RaftCore`, §2.5), apply unaffected | Next trigger (policy window or byte watchdog) retries from the then-current applied state; progress/failure visible on `/status` |
| F-2 | First snapshot over a huge history takes minutes / needs full-size scratch | Writes continue (pinned view); disk needs ~1x snapshot size free plus `MIN_FREE` guard | Operator enables during a quiet window; progress visible on `/status` |
| F-3 | Crash at any B/P/W/I point | Per-step matrices in §6.3, §7.2, §7.3, §8.3: always recovers to old or new complete state, never partial | Startup R0'-R3'; orphans reclaimed after validation |
| F-4 | Corrupt snapshot file (bit rot) detected by CRC/counts at startup or install | Startup fails before mutation if it is the selected generation (no silent fallback to purged history — it no longer exists); install refuses and live state is untouched | Restore from peer (delete data dir, rejoin as learner) or backup. Risk R-3 covers the residual undetectable case |
| F-5 | Leader purges, then crashes before any follower gets the snapshot; followers elect a node without it | Safe: snapshot covers only committed+applied entries, which a quorum already held as log entries; the new leader has them as logs or its own snapshot. Raft safety never depended on the purging node's file | Normal election; lagging nodes get logs or a snapshot from the new leader |
| F-6 | Transfer stalls, peer dies mid-chunk, cancel fires | Sender drops connection, returns `Unreachable`, openraft backs off; receiver timeout deletes staging | Retry with fresh transfer ID, possibly newer snapshot |
| F-7 | Snapshot from a divergent/forged source (wrong cluster, inconsistent `last_log_id`, corrupt sections) | Refused **in the receiver before `install_full_snapshot`** (full strict decode, bootstrap set, header/meta agreement, both panic preconditions, §8.2) before any mutation; never reaches the panicking core call or the fatal `install_snapshot` error path. I1 re-checks as defense in depth only | Fix peer/config; until ODB-RAFT-11 this remains a trusted-network assumption (R-6) |
| F-8 | Purge beyond selected snapshot requested (openraft contract violation / store bug) | P1 returns `Err` without mutating; openraft surfaces `Fatal::StorageError`, which **stops `RaftCore` and the node** (r1's "for the purge request only" was wrong). Correct outcome for a contract violation; must stay unreachable — D-3 policy never uses this path (§7.2) | Fix the trigger source; state untouched; restart recovers normally |
| F-9 | WAL rotation verify (W2) finds suffix copy mismatch | Rotation aborts, old WAL authoritative, error logged, purge state retained | Investigate as corruption; snapshot still bounds the Raft log even if WAL rotation keeps failing (degraded, alarmed on `/status`) |
| F-10 | Disk full during purge persist or rotation final persist | `persist()` fails as today: apply stops (`apply_failed` posture), node requires recovery before serving | Free space, restart; R0'-R3' resolves by durable intents |
| F-11 | Clock/timeout pathologies on transfer | Bounded by §10 timeouts; no correctness impact (timeouts only abandon staging) | Automatic retry |
| F-12 | `get_current_snapshot` asked while a build holds the only other generation | Returns the selected generation (never the staging one); opened under the lock with its loan held (§5.3), so no unlink-under-reader and no open-after-unlink `ENOENT` (which would be fatal, §2.5) | n/a |
| F-13 | Slow background build superseded by a newer leader snapshot install before B5 | B5 supersede check aborts the build silently (new file unlinked unless it is the selected path), selection never moves backwards (§6.3) | Next trigger builds from the installed state |
| F-14 | Second snapshot selects before the first one's WAL rotation ran; first generation already unlinked | `wal_base` still names the first boundary; startup validates the unrotated middle by count + tail + CRCs (§8.6 R1'(b)); next rotation jumps `wal_base` to the newest selection | Automatic; rotation retried at startup/B5/P2 |
| F-15 | Peer marked snapshot-incapable (explicit pre-lot refusal only) | Builds suppressed + watchdog paused on this node (D-3 damage limiter behind D-9 finalization, §9.2); purge never errors for policy; already-scheduled purge from the pre-flag snapshot still runs and the peer stalls until upgraded. Before finalization this state is unreachable as damage (no build has run); it matters only post-finalization | Upgrade the peer; restart clears the per-process flag (the D-9 latch itself is durable and unaffected) |
| F-16 | Cluster armed but unfinalized, latch corrupt, or current voter unconfirmed (09f, D-9) | No builds/sends; receiver/install/purge-after-install unaffected; `/status` `snapshotCluster.buildInactiveReason` names the blocker per voter. A corrupt `snapshot-cluster-version.json` (present but unreadable/invalid) fails startup before mutation — never silently treated as unfinalized | Upgrade/confirm the blocking voter (prober finalizes automatically); repair or explicitly delete a corrupt latch file and let re-finalization re-derive it |

## 12. Build plan (ODB-RAFT-09a..09g)

Conventions for every lot: one PR, target 150-400 changed lines plus tests
(tests do not count against the ceiling when they dominate, but the lot
must stay reviewable); `BRANCH.md` from `plan/BRANCH_TEMPLATE.md` with
list-form scope; gates `make lint` + `make test` (narrowed only where the
lot names a crate target such as `make test-node`, full `make test` before
merge) + `make check-no-python` + `make scope-check` before each commit +
`make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`; commits via
`make commit` with selective `git add`. No new dependency in any lot
(`crc32fast`, `serde_json`, `tokio` already in the workspace). Every lot
keeps Rule S-7 as narrowed in r3: in the not-permitted mode (and before
09f, by construction) the node behaves exactly as on `main`; once a
receiver exists (09e, D-6 test gate), builds-off still installs — and
purges after installing (§7.2) — and no lot may reintroduce a
configuration check inside `purge`.

The first lot is independently mergeable and useful on its own: it lands a
tested, deterministic snapshot codec that nothing calls yet in production
paths. Each later lot flips on exactly one new behavior behind the default
that keeps the previous lot's behavior intact.

**Status at r3 (historical):** 09a built and approved, ODS1 v1 frozen;
09b/09c built on r1 with the **Rework (r2)** lists below (extended in r3)
blocking 09d.

**Status at r5 (2026-12-18):** 09a, 09b (including the r2/r3 rework), 09c
(including the r2-r4 rework), 09d and 09e are built and merged on
`origin/main`; the 09a pre-09e decoder hardening landed as ODB-RAFT-14.
The lot texts for 09a-09e below are kept as the build record (future tense
and rework lists included); this status block plus "As-built deviations
(r5)" immediately below are the authoritative delta between that record
and the merged code in `crates/opendb-consensus/src/raft.rs`,
`raft/snapshot.rs`, `root_range.rs` and `crates/opendb-node/src/config.rs`
(read for r5; §15). Remaining work is 09f (rewritten at r5 for D-9/D-10),
09g, and the two tracked prerequisites ODB-RAFT-15 (merging in PR #123 as
r5 was written) and ODB-RAFT-16 (§12 09f). Shipping builds still rest
disabled: nothing in 09a-09e threads `NodeConfig` snapshot knobs, and the
runtime gates rest at their build-time default until 09f.

**As-built deviations (r5)** — each item names where the merged code
differs from the r4 text; "spec stands" means r5 keeps the r4 rule and
the code already satisfies it, "spec updated" means r5 amended the rule
to the as-built shape:

- DEV-1 (09b/09f boundary; spec stands, clarified in §6.1/§10.1).
  `SnapshotGates`/`SnapshotRuntimePolicy` exist with the §10.1 predicate
  *names* and r4 formulas, but only as a build-time default plus
  test/fixture setters (`set_snapshot_gates_fixture`,
  `trigger_snapshot_fixture`). No `SnapshotConfig`, no `NodeConfig`
  fields, no `validate_snapshot_gates()`, no `/status` snapshot fields.
  `root_range_raft_config()` still hard-codes `SnapshotPolicy::Never`
  with openraft defaults otherwise, and `snapshot_byte_threshold` rests
  at `0`, so the byte watchdog's arming accounting does not exist yet
  (the flag, B5 assignment, case-3 consumption and forwarder predicate
  do). All of it is 09f work, now including the D-9 effective predicate.
- DEV-2 (09e receiver; spec updated in §8.1/§8.2). The merged receiver
  serializes peer AppendEntries against the check-to-install window with
  `append_entries_install_gate` + `snapshot_install_epoch` and re-checks
  the gate under it. r4 specified neither; without them the
  precondition-2 check races `local_committed()`. The gate's hold spans
  `install_full_snapshot` (the receiver's §8.2 strict decode runs before
  acquisition; the state machine's I1 re-decode and I2-I5 persist run
  inside the hold), which is the ODB-RAFT-15 heartbeat-starvation concern.
- DEV-3 (09e state machine; spec stands, hazard pinned). The merged
  `install_snapshot` opens with `Err(snapshots_disabled_error())` when
  `snapshots_permitted()` is false. That `Err` would be `Fatal` if ever
  reached through openraft; it is unreachable by construction (binary
  dispatch unserved when unpermitted, receiver re-check under the DEV-2
  gate, startup never calls it) except for the fixture-only residual
  where a gate flip lands between the re-check and state-machine
  execution (ODB-RAFT-15 item 3; shipping builds cannot flip gates at
  runtime). r5 keeps Rule S-8 as written and forbids 09f from adding any
  finalized/capability `Err` of the same kind.
- DEV-4 (09e sender + JSON arm; spec updated in §9.2). (a) The merged
  `full_snapshot` local gate-off `Unreachable` embeds the pre-lot
  "disabled in milestone 1" substring; §9.2 now pins that only the
  receiver's JSON `Fatal` carrying it may set the D-3 flag. (b) On a
  *permitted* node the legacy JSON `InstallSnapshot` arm refuses with
  `Fatal` "require binary snapshot framing" (higher vote still surfaced
  first); r4's §8.2 fallback-mode wording assumed the D-2 fallback might
  still carry chunks. D-2 binary is the only transfer; JSON chunks are
  refused on every build, with the pre-lot string only when unpermitted.
- DEV-5 (09b fixture surface; tracked, not spec'd away).
  `RootRangePeerServer::trigger_snapshot_fixture` permanently flips the
  peer to `SnapshotGates::enabled()` despite its "temporarily" comment
  (ODB-RAFT-15 item 4). Tests that need builds-off after a trigger must
  reset gates explicitly until 09f removes the auto-enable with real
  config threading; §12 09f acceptance includes its removal.
- DEV-6 (09a/09c format pins; spec stands). The ODS1 header pins
  `raft_store_version = RAFT_STORE_VERSION (2)` while the *document*
  version moves lazily to v3 on first selection
  (`RAFT_STORE_VERSION_V3`); the codec's supported-store-version pin
  deliberately does not move with the document. §5.2/§7.1 readers should
  not conflate the two version numbers; no format change results.
- DEV-7 (09d purge persist detail; spec stands). The merged `purge()`
  returns `Err` on *both* sides of its candidate persist's rename,
  setting `apply_failed` only on the renamed (ambiguous) side — the
  pre-rename side returns the error with memory untouched for openraft
  to surface. This matches §7.2's "persist failure returns `Err`" plus
  F-10 freeze-on-ambiguity; recorded here because the two sides are easy
  to misread as B5's discardable case (they are not B5).
- DEV-8 (membership; unchanged). Still nothing calls `change_membership`
  or `add_learner`; the harness exposes only `initialize_cluster()` over
  the fixed genesis set, and `RootRange::new_raft_backed_with_commit_delay`
  still requires self ∈ peers. §8.4/09g join mode remains future work;
  D-9's effective-membership reads in 09f must therefore work over the
  genesis membership today and over changed membership after 09g without
  a second mechanism.

### 09a — Snapshot codec and projection iteration surface

- **Change.** New `crates/opendb-consensus/src/raft/snapshot.rs` (format
  §5.2: encode from `&SemanticReplay` parts to a writer; streaming decode to
  a `SemanticReplay`). Read-only iterators + from-parts constructor on
  `RowProjection` (`crates/opendb-storage/src/row_projection.rs`). Field
  classification for `Table`/`ProjectedTables` (UNVERIFIED-2) recorded in a
  code comment table. Copy-on-write pin test (UNVERIFIED-1); fix any
  in-place mutation path it exposes.
- **Files.** `crates/opendb-consensus/src/raft/snapshot.rs` (new),
  `crates/opendb-consensus/src/raft.rs` (module decl only),
  `crates/opendb-storage/src/row_projection.rs`,
  `crates/opendb-storage/src/range_catalog.rs` and
  `crates/opendb-storage/src/archive_manifest.rs` **unconditionally** —
  r1's "only if forced" was wrong: neither container derives serde traits
  nor exposes its fields (§4.3), so parts accessors plus validated
  `from_snapshot_parts` constructors are required work, and the lot declares
  both files up front. CRC-32 is a local implementation inside the codec
  (IEEE check vector pinned by test); no `Cargo.toml` change and no
  scope exception is needed for it.
- **Status at r2: built, approved, frozen.** The as-built format is the
  contract (§5.2). One additive **09a follow-up** is required *before 09e
  enables peer installs* (decoder hardening for untrusted input; local
  build/startup paths do not wait for it): replay the manifest cross-pointer
  checks (`apply_inner` duplicate/conflicting object locations, overlapping
  recovery-artifact `tx_id` coverage) inside
  `ArchiveManifest::from_snapshot_parts`; re-verify `UNIQUE` constraints,
  non-PK `NOT NULL`, and `FOREIGN KEY` parent existence (once all tables are
  loaded) for decoded rows; reject a redundant trailing empty
  `table_rows` section for a table that already had one. Each check gets a
  crafted-snapshot rejection test. This follow-up changes no bytes an
  encoder can produce, so the golden fixture must stay identical — that is
  its regression guard.
- **Acceptance (unit).** Golden-file test: fixed small state encodes to
  pinned bytes (guards format drift). Property round-trip: random
  record streams -> `rebuild` -> encode -> decode -> encode again; byte
  equality of the two encodes and `PartialEq` of projections/catalogs.
  Corruption suite: every CRC field flipped, truncated at each section
  boundary, oversized `header_len`/`section_len`/counts, duplicate
  sections, trailing bytes — all rejected before any `SemanticReplay` is
  produced, with allocation bounded by the input length (assert via the
  existing peak-allocation test helper pattern in `wal.rs` tests). Legacy
  `Value` edge cases (exact decimals, `JsonKey`) round-trip.
- **Gates.** `make lint`, `make test`, `make scope-check`.

### 09b — Local snapshot building and `get_current_snapshot` (no purge, no transfer)

- **Change (as designed in r2, forwarder tightened in r3).**
  `SnapshotData = SnapshotFile` (§5.3 wrapper) on **all three** sites —
  state machine, builder and `TcpRaftNetwork` (r1 named two; 0.10 requires
  the network type to match, and the
  `full_snapshot_returns_unreachable_not_storage_error` fixture must build
  its dummy snapshot over the new type while `full_snapshot` still returns
  `StreamingError::Unreachable` in this lot). Builds run as §6.3's
  background task with prebuilt handoff: `try_create_snapshot_builder(false)`
  implements completed-slot / running / idle-spawn; `force = true`
  implements §6.4. Store gains generation bookkeeping in memory only
  (`current_snapshot` still persisted as `null`; `purge` still reaches only
  §7.2 P1's no-selection branch in this lot — it gains no switch check)
  plus `get_current_snapshot()` returning the in-process generation, opened
  under the lock with its loan held. `SnapshotPolicy` stays `Never`;
  builds happen only via `raft.trigger().snapshot()` from tests (plus the
  retrying completion forwarder, §6.3 B6). Staging cleanup on open for
  `.odsn.tmp` orphans.
- **Files.** `raft.rs`, `raft/snapshot.rs`, `root_range.rs` (test helper to
  trigger a snapshot, mirroring `elect_fixture` gating style).
- **As built on r1** (for the rework diff): synchronous B1-B6 inside
  `build_snapshot()` over a bare `tokio::fs::File`, a `loans` counter that is
  only ever incremented, opens performed after dropping the store mutex,
  superseded generations unlinked without consulting loans, and a
  `probe_snapshot_staging_writable` deferral that treats `AlreadyExists` as
  writable and runs synchronously on the async worker. Mid-encode disk-full
  therefore still stops `RaftCore` (F-1 violated), and the one failure test
  covers only an unwritable directory caught by the probe.
- **Rework (r2, extended in r3) — all blocking for 09d:**
  1. Replace the synchronous builder with §6.3 wholesale: a non-blocking
     build flag + completed slot under the store mutex (so
     `try_create_snapshot_builder(false)` never awaits any build mutex),
     background B2-B5 task, `PrebuiltBuilder` whose `build_snapshot()` does
     no I/O, the harness forwarder that **loops while
     `has_completed_snapshot()`** (trigger, wait for `completed_drained`
     or a short backoff, re-trigger; exit on `Fatal::Stopped` or harness
     shutdown — a one-shot `Notify` trigger loses fast builds to the
     still-queued `BuildSnapshotDone(None)`, §6.3 B6; the watchdog half of
     the same predicate loop, `has_watchdog_pending()` consumed only at
     case-3 spawn/preflight or B5 stale-clear, joins in 09f when the flag
     first exists), §6.4 `force` path.
     Delete `probe_snapshot_staging_writable` (preflight is §6.3 case 3;
     nothing probes by creating files on the worker thread).
     `RootRangeRaftHarness::shutdown()` signals the forwarder and awaits
     its join handle so no task outlives the harness.
  2. `SnapshotData` becomes the §5.3 `SnapshotFile` wrapper with RAII
     `SnapshotLoan` (atomic counter, decrement on drop, unlink only under
     the mutex once retired and drained). Every lend path opens the file
     *before* dropping the mutex; open failure rolls the loan back. No path
     unlinks a generation with `loans > 0`.
  3. Hygiene from the same root cause: gate **both** test-only fields —
     `snapshot_build_gate` and `snapshot_build_parked`, with their stores
     and the harness parking helpers — behind
     `#[cfg(any(test, feature = "test-forward-auth"))]` like `apply_gate`.
     (In the built code the gate was the production build slot held across
     the encode; once item 1 lands it is purely a test parking gate the
     background task may hold in test builds, and production builds must
     not compile either field.) Route every build-path error through the
     failure counter (`fail()`), including the final lend — in the new
     design that lend cannot fail, and a test asserts it. Retain and adapt
     `build_failure_unwritable_directory_leaves_apply_green`: without the
     probe, the unwritable directory now fails the background B2 staging
     create; assert the failure is counted, apply stays green, and the
     store hears nothing through openraft.
- **Acceptance (unit + in-process cluster).** Single-node harness
  (`new_single_node`): write records, trigger snapshot, assert generation
  file decodes to the applied state, apply continues during build
  (concurrent submit while a large encode is parked on a test gate) and
  the snapshot still describes the pinned prefix. Restart ignored on
  purpose: generation file present but unselected must not affect R1-R3
  (documents 09b's deliberate non-behavior). **Failure tests (rework):**
  (a) mid-encode failure injection (a writer/size cap that fires *after*
  staging creation — e.g. `MAX_BYTES` below the encoded size, or a failing
  writer in the encode seam) leaves apply green, increments
  `snapshot_build_failures`, and the next trigger succeeds; (b) loan test:
  hold a `get_current_snapshot()` handle, build a newer snapshot, assert
  the old `.odsn` still exists, drop the handle, assert it is unlinked at
  the next selection sweep; (c) a build racing `get_current_snapshot()` in
  a loop never yields `ENOENT`; (d) double trigger while building returns
  deferral, and completion still reaches openraft via the looping
  forwarder (assert `RaftMetrics::snapshot` advances without a second
  manual trigger), including the fast-build race: many (50x) immediate
  trigger/complete cycles under `SnapshotPolicy::Never` — where a
  swallowed trigger can never re-arm — all reach metrics, and shutdown
  with a populated-but-undrained slot terminates the forwarder without
  hanging.
- **Gates.** `make lint`, `make test`, `make scope-check`.

### 09c — Durable selection and snapshot-aware startup (still no purge)

- **Change (as designed in r2, R1'(b1) and document shape pinned in r3).**
  Store format v3 (§7.1) with **lazy** v3 writing: documents stay
  byte-identical v2 until the first snapshot selection, preserving binary
  rollback (§9.2 hard requirement). B5 selection with candidate-first
  persist and the supersede check (§6.3), inside the 09b background build;
  `load`/`from_persisted` learn R1'(a) snapshot decode (header vs selection
  *and* vs configured bootstrap set), segment (b1) validation of the
  still-full WAL up to the snapshot boundary (in 09c nothing is purged or
  rotated, so only the transitional genesis-replay sub-case exists: the
  `(A, tail)` rebuild cross-check plus verifier-offset equality at `L_s`,
  with **no rejection-map lookup or counting for entries at or below
  `L_s`** because B5 pruned those keys, §8.6), and segment (c) suffix
  threading with mandatory disposition agreement;
  `validate_persisted_state_matches_wal`
  accepts a selected snapshot instead of rejecting it, still rejects purge
  markers and non-null intents. `install_recovered_projection` path reuses
  snapshot+suffix replay. Orphan reclamation after validation (R3'), with
  exact 20-digit generation filename parsing. B5 prunes rejections to
  `> L_s.index` (exact `log_id_key` removal, §7.2) in the same persist, and
  R1'(c) counts only that suffix key set.
- **Files.** `raft.rs`, `raft/retained_log.rs` (document version handling),
  `raft/snapshot.rs`, fixtures under `raft/fixtures/` (new golden v3
  document), and — one accessor, declare a `BRxx-EXn` exception in the lot's
  `BRANCH.md` — `crates/opendb-storage/src/wal.rs` for
  `RetainedWalVerifier::offset()`.
- **As built on r1** (for the rework diff): B5 mutates the in-memory
  selection before `persist()` with no rollback and no `apply_failed` on
  failure; R1'(b) swallows suffix `group_disposition` errors
  (`Err(_) => {}`) and never calls the suffix disposition at all when the
  rebuild prefix rejects an entry; `decode_selected_snapshot` never checks
  the header bootstrap set against local config and never cross-checks the
  persisted snapshot WAL length against the WAL;
  `SnapshotBase`/`PendingWalRotation` lack `deny_unknown_fields`,
  `PendingWalRotation` carries only the two lengths (no `new_wal_base`),
  and the persisted document has no `wal_base`, `wal_generation` or
  `pending_snapshot_install` field at all; orphan reclamation accepts any
  `u64`-parseable infix; every restart test snapshots at the final entry,
  so suffix threading after `L_s` has never run in a test. It also persists
  r1's file-relative `snapshot_wal_len` where r2 needs the absolute
  `wal_abs_offset` (§7.1).
- **Rework (r2, extended in r3) — all blocking for 09d:**
  1. *Suffix agreement (P0 in code review) + pruned-prefix rejections.*
     Propagate every suffix disposition disagreement as a startup error
     before mutation (§8.6 R1'(c)): applied-vs-rejected flips and differing
     rejection reasons both fail, with the index in the message. No
     swallowed arm anywhere in the threading loop, and the suffix call
     runs for every `index > L_s.index` in **both** prefix arms: the built
     loop calls `group_disposition(root_range, suffix, command)` only
     under prefix `Ok` (swallowing its `Err` there via `Err(_) => {}`),
     while the prefix `Err(reason)` arm matches the rejection map and
     never consults `suffix` — so a diverged snapshot that wrongly
     *accepts* a suffix entry the rebuild rejects, or rejects it with a
     different reason, starts cleanly today. The rework removes
     `Err(_) => {}` and adds the same suffix evaluation inside the
     `Err(reason)` arm: suffix `Err(reason)` with the identical reason
     threads as rejected (no apply; the suffix rejection is what the map
     match counts), suffix `Ok(..)` or `Err(other)` fails startup. The
     prefix-`Ok` arm keeps its `Ok(Some)`/`Ok(None)` threading for both
     prefixes, now failing on any suffix `Err`. In (b1), entries at or
     below `L_s` recompute dispositions for the rebuild oracle but skip
     `rejections.get(...)` and `matched_rejections` entirely (B5 pruned
     those keys — requiring them refuses every restart that ever rejected
     an entry in the prefix); the final equality is
     `rejections.len() == suffix_matched` over suffix keys only, which
     also rejects any stale unpruned key (§8.6).
  2. *Persist before publishing.* Restructure B5 onto the §6.3 background
     build (09b rework item 1 lands first): build the candidate persisted
     document, write it via `write_state_file_atomic` extended to report
     whether the rename already committed, swap into memory only on `Ok`,
     set `apply_failed = true` on an ambiguous post-rename failure, discard
     cleanly (memory untouched, build counted as failed) on a provably
     pre-rename one. Add the §6.3 supersede check
     (`current_snapshot.last_log_id < L_s`, `last_purged_log_id < L_s`)
     now, even though install lands in 09e — 09d tests will exercise it via
     hand-built states.
  3. *Missing startup checks.* `decode_selected_snapshot` (or its caller)
     compares `header.bootstrap_replica_node_ids` against
     `root_range.bootstrap_replica_node_ids`; R1'(b1) asserts the verifier
     `offset()` at `L_s` equals the derived boundary (§8.6). Thread the
     expected bootstrap set through the load path explicitly.
  4. *Format hygiene inside unshipped v3 (shape pinned in r3, fields
     named in r4).* Rename `snapshot_base.snapshot_wal_len` to the
     absolute `wal_abs_offset` (§7.1) — in 09c, with no rotation yet, the
     values coincide. The golden `raft-state-v3.json` fixture therefore
     changes in exactly two ways: that field rename **and** a new
     `"wal_generation": 1` key (r2's "field name only" was inconsistent
     with adding the field). Define `WalBase { log_id,
     applied_normal_count, wal_abs_offset }` and `PendingSnapshotInstall
     { meta, snapshot_base, old_wal_len }` now (§7.1), and add the fields
     that carry them — defining the types alone leaves the built document
     unable to represent, or reject, either intent. Specifically: add
     `new_wal_base: WalBase` to `PendingWalRotation` (built record:
     `from_wal_len`/`suffix_len` only; §7.3 W3 always writes the base to
     adopt, so the field is required and a hand-built intent missing it
     fails deserialization before mutation); add `wal_base` as
     `Option<WalBase>` to `PersistedRootRangeRaftStoreState` with
     `#[serde(default, skip_serializing_if = "Option::is_none")]`
     (always `None` in 09c output, hence *absent* from the fixture;
     rejected if present at load); add `pending_snapshot_install` as
     `Option<PendingSnapshotInstall>` with the same serde discipline
     (always `None`/absent in 09c output, rejected non-null at load until
     09e — without the field, this lot's own `pending_snapshot_install:
     Some` acceptance document would deserialize by silently ignoring the
     key instead of failing); and add `wal_generation` as `Option<u64>`
     with the same skip, written only when `version == 3` so v2 documents
     stay byte-identical (`persist()` projects the in-memory `u64` to
     `None` while the document is v2). Load rejects `Some(0)` in any
     version and, in 09c, any v3 value other than `Some(1)`; add a golden
     test asserting a v2 document still has no
     `wal_generation`/`wal_base`/`pending_snapshot_install` key after
     normal persists, and the v3 fixture carries `"wal_generation": 1`
     with no `wal_base` or `pending_snapshot_install` key. Add
     `#[serde(deny_unknown_fields)]` to `SnapshotBase`,
     `PendingWalRotation`, `WalBase` and `PendingSnapshotInstall`
     (non-null intent/base values refused until their lots). Strict
     20-digit orphan filename parsing. B5 rejection pruning + suffix-only
     counting as above.
- **Acceptance (unit + crash/restart).** Restart matrix: snapshot selected,
  WAL still full -> recovers, state equals pre-restart; crash between B4/B5
  (unselected generation) -> old state; v3-with-missing-`snapshot_base`
  and header/selection mismatch -> fail before mutation (assert files
  byte-identical afterwards, the `round7_*` test style). Lazy-v3 proof:
  open a v2 store with snapshots never triggered, assert the file on disk
  is still v2 after normal persists (and carries no v3-only key, item 4).
  **New (rework):** a rejected entry *inside* the snapshotted prefix
  (its key pruned at B5) restarts cleanly, while a hand-restored unpruned
  key at or below `L_s` fails the suffix count — the R1'(b1) regression
  pair; snapshot at `L_s` followed by applied *and* rejected suffix
  entries before restart, asserting `applied_semantic_snapshot()` (not a
  WAL replay) equals pre-restart state; `wal_generation` `Some(0)` and
  (09c) `Some(2)` documents fail before mutation; snapshot `(A, tail)` or
  boundary-offset mismatch vs
  the WAL at `L_s` fails before mutation; a snapshot whose suffix
  disposition diverges (crafted missing-table case) fails startup instead
  of passing, in both prefix arms — a suffix entry the rebuild applies
  but the snapshot rejects, and one the rebuild rejects but the snapshot
  accepts or rejects with a different reason (the built `Err`-arm hole,
  item 1); wrong-cluster header (bootstrap set differs from config)
  fails; v2-with-selection, `(None, Some(base))`, `pending_wal_rotation:
  Some`, `pending_snapshot_install: Some` and `last_purged_log_id: Some`
  documents all fail before mutating WAL/state/generations; pre-rename
  persist failure (injected) leaves memory and disk on the old selection
  and apply green, post-rename directory-sync failure (injected) sets
  `apply_failed`. Existing R1-R3 and `round5/6/10` migration tests stay
  green unchanged.
- **Gates.** `make lint`, `make test`, `make scope-check`.

### 09d — Purge, WAL rotation, floor semantics (single-node completeness)

- **Change.** `RaftLogStorage::purge` for real (P1-P3 as rewritten in
  §7.2: candidate-first persist, exact-key rejection pruning, **no
  configuration gate** — purge reads neither predicate and executes
  whenever a selection covers its argument — rotation attempted *after*
  P2 and never returned from `purge`) with `RetainedLog` prefix-drop; WAL
  rotation W1-W4 decoupled from the purge argument and due on
  `wal_unrotated > 0` (§7.3), with `wal_base` adoption,
  `wal_generation` increments, and W4's any-failure `apply_failed` rule;
  R1'(b2) strict-stream middle validation (§8.6: purged-but-unrotated and
  post-rotation restarts — no disposition recomputation, no verifier
  offset — plus (b1)'s two-prefix agreement degrading to persisted-map
  agreement); R0' resolution of `pending_wal_rotation`
  (`pending_snapshot_install` still refused — install is 09e);
  `PublishedPrefix` watermark/base fields and `SemanticAppendSnapshot`
  watermark; every base/watermark consumer listed in §7.3 and §8.5
  including `database.rs` session watermarks, `begin_proposal_until`
  looping, `cached_applied_projection` rekeying, start-at-offset
  `RetainedWalVerifier` plus the bounded strict-stream WAL reader for
  R1'(b2) (§7.3), the `replay()`/`wal_byte_len()` caller audit
  (UNVERIFIED-3, retired by doing it, `pgwire.rs` test helpers included)
  and the `append_guarded_sequenced` guard reorder; `wait_for_applied`
  four-branch floor semantics (§8.5); S1 redelivery behavior across the
  purge point (prove B5/P2 rejection pruning cannot lose a needed reason:
  redelivery only ever concerns entries above `last_applied`);
  `try_get_log_entries` boundary behavior. Policy still `Never`; tests
  drive `trigger().snapshot()` + `trigger().purge_log()` and the background
  completion forwarder.
- **Files.** `raft.rs`, `raft/retained_log.rs`, `raft/snapshot.rs`,
  `root_range.rs`, `crates/opendb-storage/src/wal.rs` (suffix copy/verify
  helpers, start-at-offset verifier, strict-stream reader),
  `crates/opendb-node/src/database.rs`
  (watermark pair + `append_guarded_sequenced` reorder only), plus any
  `replay()` caller fix the audit finds (declare paths in the lot's
  `BRANCH.md` before touching them).
- **Acceptance (unit + crash/restart injection).** Power-loss fault at
  every P/W step using the existing WAL fault hooks (`fail_sync_on`,
  `fail_next_tail_truncation`, `fail_next_recovery_fence` patterns) plus
  process-restart tests at each persisted intermediate: after P2, after
  W3 intent with old WAL, after W4 rename without final persist, double
  crash during recovery, **the purged-but-unrotated cell** (purge
  advanced, rotation forced to fail, restart recovers through R1'(b2)
  strict-stream with `wal_base` still absent — including a rejected entry
  whose key B5/P2 pruned and retained `KEEP_LOGS`-window entries below
  `L_s` that must not be disposition-recomputed), **and the
  successive-snapshot cell**: rotate at `L_1`, select `L_2`, unlink
  `L_1`'s file, crash before `L_2`'s rotation (recovers via R1'(b2)
  count+tail+CRCs), then rotate to `L_2`. Rotation must demonstrably
  happen with `KEEP_LOGS = 1000` while the purge point stays at
  `L_s - 1000` (regression test for r1's `log_id == L_s` bug), and a
  forced rotation failure *before* the WAL rename (W2 mismatch, fenced
  WAL) leaves `purge` returning `Ok`, apply green, alarm set (F-9), while
  an injected W4 closing-`persist()` failure on **either** side of its
  own rename sets `apply_failed`, blocks further appends, and restarts
  into exactly `suffix_len` via R0'(b). Floor tests: all four §8.5
  branches, plus a leader change that makes `last_applied > floor` in
  full-ID order while its index is still short — `wait_for_applied` must
  keep waiting, not report a hole. Watermark tests: rotate, regrow the WAL through a live
  session's pre-rotation length and prove `refresh_engine_from_wal` still
  rebuilds; `begin_proposal_until` across an injected rotation loops
  instead of erroring. Fence tests from forwarding §4 re-run with
  purge+rotation injected between prepare and enqueue. Repeated
  snapshot/purge/rotate cycles (10x) end with identical SQL state and
  bounded file sizes — the lot's headline proof.
- **Gates.** `make lint`, `make test`, `make check-no-python`,
  `make scope-check`.

### 09e — Transfer and install (multi-node)

- **Prerequisite.** The 09a follow-up decoder hardening (cross-pointer,
  UNIQUE/FK/NOT NULL, empty-trailing-section checks) lands first or in this
  lot, because the receiver is the first caller that decodes untrusted bytes.
- **Change.** `full_snapshot` sender + binary snapshot framing with
  `first_byte == b'S'` dispatch (or the D-2 fallback), receiver state
  machine in `handle_peer_rpc` with **full pre-validation before
  `install_full_snapshot`** (§8.2: strict decode, bootstrap/meta agreement,
  both panic preconditions via `with_raft_state`), `install_snapshot`
  I1-I5 with the dedicated `pending_snapshot_install` intent (§8.3: I2
  keep/overwrite rule, I3 completed-slot clear + prior-generation
  retirement committed with I4, I4 empty-WAL shortcut and any-failure
  `apply_failed`) and R0' resolution of it, `SnapshotData = SnapshotFile`
  on the network (wrapper lands with the 09b rework; this lot wires its
  `loan: None` receiver form).
  Old refusal tests updated: unknown/stale snapshots still back off
  (`install_snapshot_surfaces_vote_and_backs_off` adapted, not deleted), and
  gated-off builds keep the exact pre-lot JSON refusal (§9.2). UNVERIFIED-4
  pinned against the real core. A background build racing an install must
  lose at B5's supersede check, never regress the selection (§6.3).
- **Files.** `raft.rs` (network + handler + state machine),
  `raft/snapshot.rs`, `root_range.rs` (harness accessors for tests).
- **Acceptance (multi-node in-process).** 3-node cluster on real peer
  listeners (existing harness pattern): partition a follower past the
  purge point, heal, assert it catches up by snapshot (transfer bytes
  observed, final SQL state equal, suffix replication resumes). Kill the
  receiver mid-transfer and mid-install (crash points I2, I4 steps 1 and 2
  separately — intent persisted with old WAL intact, and rename committed
  without final persist), restart, assert old-or-new state and eventual
  catch-up. **Builds-off install regression (the r3 purge fix):** the
  receiving follower runs with local building disabled
  (`OPENDB_TEST_RAFT_SNAPSHOTS=on` + `OPENDB_RAFT_SNAPSHOTS=off`: `Never`
  policy / `snapshot_build_enabled() == false`,
  `snapshots_permitted() == true`, §10.1); after install,
  openraft's queued `purge(L_s)` must succeed and the node must stay alive
  and keep applying — any build-switch check in `purge` fails this test by
  stopping `RaftCore`. Install-local state regressions: a populated
  completed slot from a local build is cleared by the install (the
  forwarder drains, no stale meta is ever handed out afterwards), the
  prior generation is retired but stays readable through a held loan
  until dropped, a same-index different-term residue file is overwritten
  by the verified staging file while the selected/lent same-ID file is
  kept, an install onto an empty/absent `commit.wal` takes the I4
  shortcut with no intent ever persisted, and an injected I4.3
  closing-persist failure on either side of its rename sets
  `apply_failed` and restarts old-or-new with no appended bytes in
  between. Hostile-input suite against the receiver: wrong-cluster header,
  header/meta disagreement, each `install_full_snapshot` panic precondition
  crafted, corrupt section passing outer CRC framing but failing decode —
  all refused with the node alive, apply green, and `RaftCore` never
  stopped (the Rule S-8 proof for the peer path). A build parked before B5
  while an install at a higher `L_s` completes must abort at the supersede
  check. Cancel a transfer
  (leadership change mid-send) and assert no stale ack is taken as proof
  for the next snapshot. Follower-forwarding scenario 8.5(a) with the
  `test-forward-auth` fixture build: `make test-test-forward` plus
  `make test-release-forward-gates` stay green (release binary still
  refuses fixture flags).
- **Gates.** `make lint`, `make test`, `make test-test-forward`,
  `make scope-check`.

### 09f — Enablement: policy, watchdog, config, observability, finalized cluster (D-9/D-10)

- **Prerequisites (all green before the policy flips on).**
  (a) ODB-RAFT-15 merged (09e install-gate P2s: bounded gate hold/wait so
  heartbeats cannot starve past the election timeout, fixture gate-flip
  residual closed or proven fixture-only, `trigger_snapshot_fixture`
  auto-enable addressed — DEV-5). 09f's first commit re-verifies each
  item against the merged PR #123 code and records any remainder as a
  lot task; it does not assume them. (b) **ODB-RAFT-16 — install-gate test
  hardening**, landed as this lot's first test-only step (or its own
  stacked lot merged first): the election pause in the gate tests starts
  at gate *acquisition* (not before it, so the measured starvation window
  is the real hold); the P2-2 phase-A overflow test distinguishes
  timeout-driven connection drops from true task-accumulation overflow
  (counting only the latter); the P2-1 test arms its install pauses
  *before* `restart_node` spawns the peer server (arming after spawn
  races the first transfer); and the one-shot fixture permit used by the
  build-gate fixtures is not consumed by §6.3 case-3 preflight refusals
  (a refused spawn must leave the permit for the build the test meant to
  park). Each item lands with the test that fails without it.
- **Change.** `SnapshotConfig` (including `binary_version`, §10.1) +
  `NodeConfig` env knobs (§10.1, including the chunk-size startup bound)
  threaded through `RootRange::new_raft_backed_with_commit_delay` into
  `root_range_raft_config()` and `SnapshotRuntimePolicy`, replacing
  `SnapshotGates::default_for_build()` as the production source (fixture
  setters stay test-only; DEV-5 auto-enable removed), the D-6/D-10 gate
  (`validate_snapshot_gates()` + `OPENDB_TEST_RAFT_SNAPSHOTS` + `/status`
  `snapshot_test_mode`, §10.1, refused-in-shipping with no warn variant —
  nothing snapshot-related reaches a shipping binary before this lands),
  `SnapshotPolicy::LogsSinceLast` wiring, byte watchdog as specified in
  §6.1 (retained-log + WAL-suffix byte accounting that arms
  `snapshot_byte_threshold` from config; store-side coalesced flag drained
  by the harness forwarder's predicate loop, never a single-shot trigger —
  the forwarder never clears the flag; case-3 spawn/preflight and the B5
  stale-clear consume it, §6.3 — `apply()` never holds a `Raft` handle —
  edge-triggered with the build-failure re-arm one threshold past the
  failure point), the **D-9 finalized-cluster mechanism** (§9.2:
  `SnapshotCapability` JSON peer-RPC advertisement answered in every
  build; harness prober task with per-voter freshness over the effective
  membership; monotonic `snapshot-cluster-version.json` latch loaded and
  validated at the top of `open_with_policy`, before
  `RootRangeRaftStoreState::load` (r5b); §10.1 effective
  `snapshot_build_enabled()` = configured && finalized && !suppressed at
  its three existing call sites), D-3 incapable-peer **build suppression**
  as the post-finalization damage limiter (§9.2: flag only on the
  receiver's explicit JSON `Fatal` refusal — never on probe non-response,
  explicit capability `0`, EOF, or the sender's local `Unreachable`;
  `try_create_snapshot_builder` deferral + watchdog pause;
  UNVERIFIED-5 stays retired), background-build observability
  (`snapshot_build_failures`, `lastError`, build/rotation state),
  `/status` snapshot + `snapshotCluster` blocks + perf counters + tracing
  events (§10.3, including finalize/suppress/resume transitions), upgrade
  runbook section in this spec's companion note or `docs/roadmap/`
  (declare the path in the lot scope) covering phase 1/2, finalization
  observation on `/status`, the no-force rule for unreachable voters, and
  latch-file backup/reset handling.
- **Files.** `crates/opendb-node/src/config.rs`,
  `crates/opendb-node/src/main.rs` / `database.rs` (threading + pre-bind
  gate call only), `crates/opendb-node/src/health.rs`,
  `crates/opendb-consensus/src/lib.rs` (build-constant/assertion surface
  only, if the gate needs it — declare before touching), `raft.rs`
  (capability RPC, prober, latch, predicates, policy/watchdog),
  `root_range.rs` (config threading + status/fixture accessors).
- **Acceptance (unit + behavior).** Config parse/validation table tests
  (existing style in `config.rs`); **gate matrix** over both switches
  (§10.1, D-10 — no warn-variant cell exists): shipping build refuses
  `OPENDB_RAFT_SNAPSHOTS=on` and `OPENDB_TEST_RAFT_SNAPSHOTS=on` (each
  alone and together) before binding, fixture build refuses
  `OPENDB_RAFT_SNAPSHOTS=on` while the test switch is off, accepts the
  test switch and reports `snapshot_test_mode: true`, gated receiver
  keeps the byte-identical pre-lot JSON refusal and serves no binary
  dispatch (but *does* answer `SnapshotCapability` with `0`); with the
  test switch `off` (not-permitted), byte-for-byte pre-lot behavior
  across the 09b-09e suites, and with test `on` + master `off`
  (permitted, builds off), no local builds or sends while the 09e
  builds-off install+purge regression stays green — the matrix must not
  assert "purge refused" in any permitted cell, finalized or not;
  with test `on` + master `on` and threshold 10, a single-node run
  self-finalizes (self-confirmation only, latch file written) and
  produces periodic snapshots and bounded files without manual triggers;
  watchdog fires once on one 15 MiB entry when the byte threshold is
  below it (proves count-only policy was insufficient), does not refire
  on every following apply while the build runs, and after an injected
  build failure refires only after another threshold of growth; a
  watchdog crossing that lands while a completed slot is draining
  (building flag still set, or a `BuildSnapshotDone(None)` still queued)
  still spawns the next build without another threshold of growth or a
  manual trigger (the r4 single-shot-drain regression), a crossing
  already covered by an in-flight build's B5 selection spawns no
  redundant immediate rebuild, and a full threshold accrued during that
  encode does. **D-9 acceptance:** capability frame round-trip (permitted
  `1`, unpermitted `0`, unknown fields rejected, oversized frames refused
  before allocation); prober treats old-binary decode-close, EOF and
  timeout as `unknown` (never confirmed, never D-3-flagged) with backoff;
  latch persists atomically, is loaded at the top of
  `open_with_policy` before `RootRangeRaftStoreState::load`, and a corrupt
  latch fails startup with WAL, `raft-state.json`, snapshot files and
  orphans byte-identical to before the attempt (r5b), and no path rewrites `true` to
  `false` (restart, probe loss and latch-repersist tests); predicate unit
  matrix over configured × latch × current-voter confirmation × D-3 flag
  at all three call sites (case-3 `None`, `full_snapshot` `Unreachable`,
  watchdog non-actionable) plus a grep-proven negative space (no
  finalized/capability read inside `purge()` or `install_snapshot`, §9.2);
  3-node mixed cluster on real peer listeners: two voters capable + armed,
  one voter answering capability `0` (gated-off fixture) — no snapshot is
  ever selected, purge never advances, apply/replication stay green and
  `/status` reports `awaiting-voter-confirmation` naming the blocker;
  flip the last voter capable at runtime (gate setters) and, separately,
  by rolling restart with the switch on — every voter latches, builds
  start without further operator action, files bound; kill the leader
  after latching and assert the new leader builds from its own latch,
  and a voter restarted *without* its latch file (deleted while stopped)
  re-derives finalization by probing before its first build and never
  builds in between; an unconfirmed-voter predicate test over a
  hand-built effective membership larger than `confirmed_voters` pauses
  builds with `membership-unconfirmed` and resumes (with latch
  re-persist) once confirmed (full join/promotion flow is 09g, DEV-8).
  **r5b acceptance:** an uninitialized node (empty effective voter set,
  before `initialize_cluster()` or a join snapshot) with both switches on
  never finalizes and never writes a latch, and a latch decoding with an
  empty `confirmed_voters` is refused at startup; a voter removed from the
  effective membership is pruned from `confirmed_voters` (latch
  re-persisted, `finalized` stays `true`), and re-adding that node ID
  pauses builds with `membership-unconfirmed` until it re-confirms; a
  fresh capability `0` from a latched voter pauses builds while a stale or
  unknown probe does not; thresholds crossed while builds were inactive
  (pre-finalization `LogsSinceLast` attempts that advanced openraft's
  `snapshot_tried_at`, and predicate-only case-3 refusals) do not strand
  the first post-finalization build — finalization (or resumption) nudges
  one build without another threshold of growth or a manual trigger;
  `/status` `snapshotCluster` edge cases (uninitialized, single-node
  self-confirmed, removed voter) match the golden JSON.
  **Suppression acceptance:** an incapable-flagged voter (explicit JSON
  refusal injected post-finalization) stops new snapshot selections and
  purge progress *without* any purge error and with the leader alive,
  while an EOF-flapping peer, a capability-`0` peer, a probe-unknown peer
  and the sender's own local `Unreachable` never set the flag (four
  separate negative tests, §9.2/DEV-4). `trigger_snapshot_fixture` no
  longer flips gates (builds-off stays builds-off unless the test sets
  gates). `/status` golden JSON includes the snapshot and
  `snapshotCluster` blocks (including `finalized: true` with
  `buildActive: false` + reason while a voter is unconfirmed); startup
  refusal on invalid knob values (including out-of-bound chunk sizes)
  happens before any bind.
- **Gates.** `make lint`, `make test`, `make test-node`,
  `make check-no-python`, `make scope-check`.

### 09g — Learner join and cluster validation (k3s lab)

- **Change.** `add_learner` / `change_membership` harness wrappers (§8.4),
  **join mode** separating cluster discovery/bootstrap peers from genesis
  `initial_peers` (self not required in the set;
  `bootstrap_replica_node_ids` = the existing cluster's set;
  `initialize_cluster()` skipped in join mode), empty-node join by
  snapshot, wrong-cluster refusal. D-9 interplay (§9.2): promotion
  requires a fresh `SnapshotCapability` confirmation for the candidate
  before `change_membership`; the leader never sends a snapshot to a
  learner that has not advertised `1`; a newly promoted voter outside
  `confirmed_voters` pauses builds (`membership-unconfirmed`) until
  confirmed and the latch re-persists. No operator change; the k3s manifests
  stay as-is unless a verification-only assertion needs a knob (declare
  any `deploy/**` path explicitly — default scope for this lot excludes
  manifests).
- **Files.** `raft.rs`, `root_range.rs`,
  `crates/opendb-node/src/config.rs` and `crates/opendb-node/src/main.rs`
  (join-mode validation and startup only — declare both in the lot's
  `BRANCH.md`),
  `tests/cluster/restart-recovery.test.ts` or a new
  `tests/cluster/snapshot-join.test.ts` (TypeScript, existing harness),
  recovery drill additions in `tests/recovery-lab/` if the drill shape
  fits.
- **Acceptance (in-process + k3s lab).** In-process: 3 voters with purge
  history + empty 4th node, started with
  `OPENDB_TEST_RAFT_SNAPSHOTS=on` and the default
  `OPENDB_RAFT_SNAPSHOTS=off` (gate permitted, builds off, §10.1), joins
  as learner via
  snapshot through the I4 empty-WAL shortcut, survives openraft's queued
  post-install `purge(L_s)` (the r3 regression at its sharpest: before the
  fix this exact default crashed the new learner), promotes to voter
  (promotion refused/blocked until the learner advertises capability `1`;
  a capability-`0` learner fixture is never sent a snapshot and never
  promoted, voters unaffected), serves linearizable reads after promotion
  only, and — with the cluster armed — builds pause with
  `membership-unconfirmed` from promotion until the new voter's
  confirmation lands in every voter's latch; wrong
  `--initial-peers` learner rejected at install. Rolling upgrade drill:
  pre-lot binary cluster -> phase 1 -> arm -> finalize (assert no build or
  purge before the last voter's advertisement, D-9) -> purge -> old-binary
  node cannot start on the new data dir (asserted failure, documented door).
  k3s lab via the **Kiri fleet rule** (one heavy Docker job at a time,
  `kiri_job make smoke-k3s` with the sentbase Rust lock inside, per
  `build-common.md`): 3-node StatefulSet, write past several snapshot
  cycles, delete one pod's PVC data (or scale a fresh replica) and assert
  snapshot catch-up plus bounded PVC usage growth. `make smoke-k3s`
  non-destructive default stays the outer gate.
- **Gates.** `make lint`, `make test`, `make check` (full pipeline for the
  closing lot), k3s smoke under the fleet lock.

Dependency order is strict: 09a -> 09b -> 09c -> 09d -> 09e -> 09f -> 09g,
with the 09a follow-up (ODB-RAFT-14, merged) due before 09e, the 09b/09c
rework items (merged) due before 09d, and ODB-RAFT-15 + ODB-RAFT-16 due
before 09f enables the automatic policy (§12 09f prerequisites). At r5
09a-09e are merged, so the remaining chain is
ODB-RAFT-15/16 -> 09f -> 09g. 09d is the riskiest lot (watermark-aware `W`, floors); if it
outgrows 400 lines it splits into 09d1 (purge + floors + watermark,
rotation off) and 09d2 (rotation), keeping purge-only as a mergeable
intermediate — the Raft log is bounded after 09d1, the WAL after 09d2. The
owner sees that split request as a `BRANCH.md` feedback-loop entry, not a
silent scope change.

Explicitly deferred (resolved by deferral, with the reason on record):

- **Multi-section continuations** for catalog/manifest/schema payloads and
  splitting a single oversized row entry: deferred to ODS format v2 (§5.2).
  v1 fails the *build* cleanly and non-fatally (Rule S-8); state keeps
  growing logs until then only in the pathological >16 MiB single-payload
  case, which `/status` alarming must surface.
- **Receiver-to-install decode sharing** (avoiding §8.2/I1 double decode):
  deferred until field data shows install CPU matters; correctness first.
- **Per-peer match-index-aware purge** (former UNVERIFIED-5): not deferred
  but *dropped* — D-3 no longer needs it (§9.2).
- **Load-shedding tuning** of background builds beyond the single build
  slot (former R-8 future knob): deferred; v1 always completes a started
  build, coalesces triggers (§6.1), and relies on thresholds.
- **Force-finalize override and send/build predicate split** (r5, D-9):
  deferred by design; v1 has no override past an unconfirmed voter and
  gates sending on the same effective predicate as building (§9.2).
  Revisit only with field data (a permanently dead voter blocking
  compaction is handled by membership removal, not an override).

## 13. Risks

- **R-1 (projection codec completeness).** `RowProjection` internals are
  the least-specified surface (UNVERIFIED-1/2). A missed field silently
  loses state across snapshots. Mitigation: 09a's field classification +
  encode-twice byte equality + rebuild-oracle property tests; a snapshot
  is never the only copy until 09d, by which point the codec has two lots
  of test history.
- **R-2 (watermark-aware `W` fallout).** `wal_len` equality keys the applied
  cache and several readers, including the SQL layer's per-session replay
  watermark, which lives *outside* the Raft store (§8.5): a missed consumer serves stale or
  wrong state after rotation regrows the WAL through an old length.
  Mitigation: the `(wal_generation, wal_len)` watermark is the single key
  everywhere, §7.3/§8.5 name the audit as lot work with grep targets and a
  rotate-and-regrow acceptance test, plus `PublishedPrefix` carries
  explicit base fields so misuse is visible in review; recovery-lab drill
  as external check.
- **R-3 (undetectable snapshot corruption).** After purge, startup can
  verify snapshot integrity (CRCs, strict decode, internal consistency)
  but not fidelity to the log, because the log is gone. CRC-32 detects
  random bit rot with high probability, not crafted corruption.
  Mitigations available: keep `max_in_snapshot_log_to_keep` > 0 (default
  1000) so recent history stays cross-checkable; optional audit mode
  (decision D-4) that rebuild-compares a fresh snapshot before selecting
  it, at full replay cost — sensible as a periodic job, not per build.
  Residual risk accepted explicitly: this is the standard snapshot trade
  in every Raft system.
- **R-4 (persist-cost cliff remains between purges).** `persist()` still
  rewrites the whole retained document per operation; snapshots bound its
  size but the O(retained) factor stays. With defaults (5,000 entries /
  256 MiB) that is a bounded tax, already paid today at unbounded size.
  A segmented log store is a separate future lot; this design does not
  smuggle it in.
- **R-5 (openraft panic on inconsistent snapshot input).**
  `install_full_snapshot` panics on forged ordering (§2.5). A bug in the
  receiver pre-checks turns a bad peer into a process crash — availability
  loss, not corruption (restart recovers old state). Mitigation: pre-check
  every documented panic precondition before the call, fuzz the pre-check
  with the corruption suite, and treat any core panic here as a P0 in
  review.
- **R-6 (unauthenticated peer RPC).** Snapshot install is state
  replacement over an unauthenticated channel (inherited, not widened).
  Until ODB-RAFT-11, clusters must run peer ports on a trusted network —
  already true today. Snapshot enablement must not be marketed as
  production-safe before ODB-RAFT-11 lands; decisions D-6/D-10 (D-10
  keeps the receiver unserved in shipping builds, so R-6 stays a gated
  exposure, not a live one; the §9.2 capability RPC discloses only version
  numbers and mutates nothing, so answering it in shipping builds does
  not widen this risk).
- **R-7 (first-snapshot shock).** Enabling on a long-lived cluster
  snapshots the entire live state once: CPU minutes and ~1x state size in
  scratch disk (F-2). Mitigation: runbook scheduling, `MIN_FREE` guard,
  progress on `/status`. Subsequent snapshots are the same size class
  (full state each time — no incremental snapshots in v1; that is a known
  limitation, see D-7).
- **R-8 (transfer storms).** Aggressive thresholds on a write-heavy
  cluster could rebuild/resend snapshots continuously, crowding
  replication bandwidth. Mitigations: one build at a time, trigger
  coalescing (§6.1), `KEEP_LOGS` so ordinary lag uses logs, and the
  background build's deferral path (§6.3) absorbs redundant triggers
  without queueing encodes; further load-shedding tuning is deferred (§12)
  to keep v1 behavior predictable.
- **R-9 (openraft error surface as a standing hazard).** The 0.10.2
  contract turns *any* new `Err` on the snapshot storage paths into a node
  stop (§2.5), so every future change to build/install/purge code must be
  reviewed against Rule S-8, not just its happy path. Mitigation: the
  §6.3/§8.2 shapes leave no fallible call on those paths to add an error to
  by accident (prebuilt handles, receiver pre-validation, purge that only
  persists), and lots carry fault-injection acceptance tests proving apply
  stays green. A future openraft upgrade that changes this contract must
  re-verify §2.5 before any of it is relaxed.

## Revision r2 — review disposition (with parts r3, r4 and r5)

r2 responds to the cross-family design review of r1 (VERDICT: CHANGES, 7 P0 /
5 P1 / 4 P2), the code review of built lots 09a (APPROVE) / 09b (CHANGES) /
09c (CHANGES), and the conductor's F-1 note. Part r3 at the end of this
section responds to the round-2 review of r2 (VERDICT: CHANGES: round-1
P0-1, P0-3, P0-7, P1-1 only partial, plus new 2 P0 / 3 P1 / 2 P2, cited
there as R2-P0-1 etc. to keep the reused numbers unambiguous). Part r4
after it responds to the round-3 review of r3 (VERDICT: CHANGES with no P0
left: all 16 round-1 and all 7 round-2 findings closed, plus new 1 P1 /
2 P2, cited there as R3-P1-1 etc.). Every
finding was re-verified against `openraft 0.10.2` sources and this repo
before it changed the text. "Accepted" means the finding is correct and
the revision adopts its fix (with the noted modifications where the
mechanism differs); nothing was accepted on the review's word alone, and
two conductor alternatives are rejected below with reasons.

### Design review (r1 spec)

| ID | Verdict | Where r2 addresses it |
|---|---|---|
| P0-1 build `Err` is `Fatal` | Accepted, fix strengthened | §2.5, Rule S-8, §6.3 (background build; `PrebuiltBuilder` carries a handle opened under the lock, so `build_snapshot()` does no I/O at all — stronger than opening inside it), §6.4, F-1. The review's `raft.trigger()` nudge is implemented as a store `Notify` + harness forwarder (the store cannot hold the `Raft` handle) |
| P0-2 rotation never fires with `KEEP_LOGS > 0` | Accepted | §2.5 (`calc_purge_upto`), §7.2 P3, §7.3 (due on `wal_unrotated > 0`), 09d regression test |
| P0-3 multi-snapshot crash + B5 races | Accepted, one modification | §7.1 (`wal_base` vs `snapshot_base`, absolute offsets), §6.2 (`wal_abs_s` at B1), §6.3 B5 supersede check, §8.6 R1'(b). Modification: `wal_unrotated` is *derived* from the two absolute offsets, not stored separately — one source of truth, same information |
| P0-4 install reusing rotation intent is unsafe | Accepted | §7.1 (`pending_snapshot_install`), §8.3 I4, §8.6 R0'(a) |
| P0-5 `wal_len` watermark aliasing | Accepted | §7.1 (`wal_generation`), §7.3 consumers, §8.5 watermark contract (database sessions, `OpenerSnapshot`, `cached_applied_projection`, `begin_proposal_until` looping) |
| P0-6 `legacy_json_keys` omitted | Accepted against r1 text; **no code/format change** | §4.1, §4.3 (two-branch decode rule), §5.2, §9.3. Verified the built, frozen 09a already stores the flag as a required field and implements the normalization rule; r2 documents the as-built format instead of requesting an additive format change |
| P0-7 install/purge errors are `Fatal`; D-3 via purge impossible | Accepted | §2.5, Rule S-8, §8.2 (full receiver pre-validation incl. `with_raft_state`), §7.2 (purge has no policy refusal), §9.2 (D-3 by build suppression; detection-is-late stated), F-7/F-8 |
| P1-1 rejections vs `L_s`; `log_id_key` unprunable | Accepted, mechanism tightened | §6.3 B5 pruning, §7.2 P2 exact-key removal via retained IDs (never string parsing/ranges), §8.6 R1'(c) suffix-only counting + contiguity from `last_purged.next_index()` |
| P1-2 learner join conflicts | Accepted | §8.4 join mode; 09g declares `config.rs`/`main.rs` |
| P1-3 network `SnapshotData` in 09b | Accepted as spec-text fix only | §5.3, §12 09b (all three sites + test fixture). Verified the built code already changed all three sites; the r2 change there is the wrapper type, tracked as 09b rework |
| P1-4 no serde derives; `crc32fast` not a consensus dep | Accepted against r1 text; resolved as built | §4.1/§4.3 corrections, §5.2 (local CRC-32, no new dep, no exception needed), §12 09a (both storage files unconditional) |
| P1-5 D-6 vs enabled-by-default receiver | Accepted | §9.2, §10.1 `validate_snapshot_gates()` + `OPENDB_TEST_RAFT_SNAPSHOTS` + `snapshot_test_mode`; 09e gated refusal, 09f gate matrix. Chosen sub-option is D-6's first (refused in shipping builds, forwarding-style); see OQ-2 |
| P2-1 floor validation across `KEEP_LOGS` | Accepted | §8.5 four-branch floor algorithm (exact ID in KEEP window, full ID at boundary, leader-order inside prefix, hole fails) |
| P2-2 prologue byte `0x01`; EOF ambiguity | Accepted | §8.1 (`first_byte == b'S'`), §9.2 (incapable flag only on explicit JSON refusal) |
| P2-3 chunk bound; 16 MiB single-section cases | Accepted; multi-section explicitly deferred | §10.1 startup bound, §5.2 clean-failure statement, §12 deferred list |
| P2-4 `append_guarded_sequenced` order; §7.1 contradiction; WAL fence | Accepted (drive-by scoped to 09d audit, not a standalone fix) | §7.3 audit item, §7.1 (non-null *iff*), §7.3 W1 + §8.3 I3 fence checks |

### Code review (built lots)

| ID | Verdict | Where r2 addresses it |
|---|---|---|
| 09a P2: cross-item manifest + UNIQUE/FK/NOT NULL checks skipped | Accepted as pre-09e follow-up | §4.3, §12 09a follow-up (golden bytes must not change), 09e prerequisite |
| 09a P2: redundant trailing empty `table_rows` accepted | Accepted | Same follow-up (reject empty section after the first) |
| 09b P1: dead `loans`, unlock-before-open `ENOENT` race | Accepted | §5.3 wrapper + open-under-lock + RAII loan (atomic counter; unlink under mutex only — `Drop` never unlinks or awaits), §12 09b rework item 2 + loan/race tests |
| 09b P1: mid-encode failures still `Fatal`; probe unsound | Accepted (= design P0-1 in code form) | §6.3, §12 09b rework item 1 (delete probe), mid-encode fault-injection acceptance |
| 09b P2: unconditional `snapshot_build_parked`; loan leaks on error paths | Accepted | §12 09b rework item 3 |
| 09c P0: R1'(b) swallows suffix disposition errors | Accepted | §8.6 R1'(c) mandatory agreement incl. identical rejection reasons (disposition `Err` means *rejected*, so agreement is checked, not just propagation), §12 09c rework item 1 + suffix/divergence tests |
| 09c P1: B5 mutates memory before persist | Accepted | §6.3 B5 persist-before-publishing + rename-side reporting + `apply_failed` on ambiguity, §12 09c rework item 2 + injected-failure tests |
| 09c P1: no cluster/`W_s` checks; no suffix startup tests | Accepted | §8.6 R1'(a)/(b) (bootstrap vs config; verifier `offset()` equality), §12 09c rework items 3-4 + named test list |
| 09c P2: missing `deny_unknown_fields`; loose orphan filename parse | Accepted | §7.1, §8.6 R3' (exactly 20 ASCII digits), §12 09c rework item 4 |
| Conductor (a): free-space precheck sized to the snapshot | Rejected as the safety mechanism; kept as preflight | §6.3: an estimate cannot close the race with concurrent WAL/metadata growth, and any residual mid-build `ENOSPC` would still be `Fatal`; preflight only avoids obviously doomed builds |
| Conductor (b): on build failure, return the current selected generation | Rejected | §6.3: no previous generation may exist (first snapshot); it reports success for a build that did not happen, hiding F-1 from metrics and purge scheduling; on the startup `force` path it could return a snapshot that does not cover purged logs. Background build + `None` deferral gives honest retry semantics instead |

### Part r3 — round-2 review of r2

Verification posture for this part: each claim below was re-checked in
the vendored `openraft-0.10.2` sources (`core/raft_core.rs` loop order,
`trigger_snapshot` and `snapshot_tried_at`; `core/sm/worker.rs`;
`engine/handler/following_handler/mod.rs` install-then-purge;
`engine/handler/log_handler/mod.rs`; `engine/handler/snapshot_handler/`;
`log_id/mod.rs` field order) and in this repo plus the built lots
(`tmp/raft09c` `raft.rs` threading loop, persisted-state serde shape and
`raft-state-v3.json`, `snapshot_build_gate`; built 09a
`row_projection.rs` generation check). No round-2 finding was found wrong;
two fixes are adopted in a strengthened or refined form, noted inline.
Round-1 findings the round-2 review already marked closed were spot-checked
and are listed so every ID has an r3 status.

| ID (round-1 closure re-check) | Round-2 status | r3 verdict / where addressed |
|---|---|---|
| P0-1 build `Err` is `Fatal` | partial (forwarder race) | Now closed: §6.3 B6 looping forwarder (see R2-P1-1). The prebuilt handoff itself was already sound |
| P0-2 rotation vs `KEEP_LOGS` | closed | Confirmed, no r3 change (§7.2 P3, §7.3) |
| P0-3 multi-snapshot crash + B5 races | partial (R1'(b), install slot) | Now closed: §8.6 R1'(b1)/(b2) (R2-P0-2) and §8.3 I3 slot clear/retire (R2-P1-3) |
| P0-4 dedicated install intent | closed | Confirmed; its `old_wal_len == 0` edge is pinned in §8.3 I4 / §8.6 R0'(a) (R2-P2-2) |
| P0-5 `wal_len` watermark aliasing | closed | Confirmed; only the persisted shape needed pinning (R2-P2-1) |
| P0-6 `legacy_json_keys` | closed | Confirmed, no format change; the §4.3 generation wording beside it is corrected (R2-P2-2) |
| P0-7 install/purge `Fatal`; D-3 | partial (purge still switch-gated) | Now closed: purge carries no configuration gate at all (R2-P0-1) |
| P1-1 rejections vs `L_s` | partial (B5 pruning vs R1'(b)) | Now closed: (b1) skips map lookup/count at or below `L_s`, suffix-count equality rejects stale keys (R2-P0-2) |
| P1-2 learner join conflicts | closed | Confirmed, no r3 change (§8.4, 09g) |
| P1-3 network `SnapshotData` | closed | Confirmed, no r3 change |
| P1-4 serde/CRC facts | closed | Confirmed, no r3 change |
| P1-5 D-6 gate reconciliation | closed | Confirmed; r3 only removes purge from what the switches gate (R2-P0-1) |
| P2-1 floor validation | closed (precision note) | Precision fixed: index re-check instead of full-ID order, §8.5 (R2-P2-2) |
| P2-2 prologue byte; EOF probe | closed | Confirmed, no r3 change |
| P2-3 chunk bound; section cap | closed | Confirmed, no r3 change |
| P2-4 guard order; iff; fence | closed | Confirmed, no r3 change |

| ID (round-2 new findings) | Verdict | Where r3 addresses it |
|---|---|---|
| R2-P0-1 purge refused while builds off crashes install-capable nodes | Accepted, fix strengthened | §2.5 (install queues `purge(L_s)` unconditionally: following handler sets `purge_upto` and calls `purge_log`, whose `Err` is `Fatal` in `run_purge_log`), Rule S-7 narrowed, Rule S-8, §7.2 (purge reads **neither** predicate — stronger than gating on `snapshots_permitted()`: a gated process never installs so the call never arises, and any process that did install already persisted the covering selection in I4, so P1 alone is the admission test and no permitted mode can fatal), §9.2 (capability renamed build-and-send; purge acceptance follows the selection), §10.1 table + predicates, 09e/09f/09g regressions |
| R2-P0-2 R1'(b) breaks on pruned rejections / unlinked `wal_base` | Accepted, split key refined | §8.6 R1'(b) rewritten as (b1)/(b2) + (c) agreement per sub-case; §7.3 strict-stream reader. Refinement: the split is keyed on *genesis-replay availability* (`wal_base` absent **and** `last_purged_log_id` absent), not `wal_base` alone, because 09d can purge before it rotates (rotation failure F-9), leaving `wal_base` absent with the span's early entries already gone — that state needs (b2) too. Verified against today's `rejections.get(...) == Some(reason)` + whole-map count and B5's pruning |
| R2-P1-1 B6 one-shot `Notify` loses fast builds | Accepted | §6.3 B6 (loop on `has_completed_snapshot()`, `completed_drained` fired at case-1 take and install clear, backoff re-trigger, `Fatal::Stopped`/shutdown exit), §6.3 case 1, 09b rework item 1 + race acceptance. Verified in `raft_core.rs`: runtime loop drains `RaftMsg` (`ExternalCommand::Snapshot`) before notifications, `trigger_snapshot` drops while the building flag is set, `snapshot_tried_at` only advances on a queued build |
| R2-P1-2 W4/I4.3 must set `apply_failed` on any closing-persist failure | Accepted | §7.3 W4 and §8.3 I4.3 (either side of the persist's own rename; contrasted with B5's discardable pre-rename case), Rule S-8 wording, 09d/09e injected-failure acceptance. Verified: after the WAL rename the intent + new length are only resolvable at exactly `suffix_len`/`0`, so any further append makes R0' fail permanently |
| R2-P1-3 install omits slot clear/retire; I2 may keep mismatched residue | Accepted | §8.3 I2 (keep only selected or lent with full-ID header match, else overwrite), I3/I4.3 (clear + retire committed with the closing persist, no-op when the kept file *is* the new selection), §8.6 R0'(a) adoption includes both, 09e regressions |
| R2-P2-1 `wal_generation`/fixture shape; `snapshot_build_gate` gating; forwarder shutdown | Accepted | §7.1 (`Option<u64>`, v3-only key, load rejects `Some(0)`; v3-only `Option` fields absent when `None`), §12 09c item 4 (fixture gains `"wal_generation": 1`, no `wal_base` key; 09c rejects `!= Some(1)`), §12 09b item 3 (gate **both** fields + adapted unwritable-directory test) and item 1 (`shutdown()` joins the forwarder). Verified against the built `PersistedRootRangeRaftStoreState` skip-if-none discipline and `raft-state-v3.json` |
| R2-P2-2 generation wording; floor `LogId` order; `old_wal_len == 0`; watchdog signaling | Accepted (all four) | §4.3 ("below any", matching built 09a `next < max` with last-assigned semantics); §8.5 (`last_applied.index >= floor.index` gate — `LogId` derives `(leader_id, index)` order, verified); §8.3 I4 empty-WAL shortcut + §8.6 R0'(a) test-`old_wal_len`-first rule; §6.1 (watchdog signals only through the harness forwarder, edge-triggered, failure re-arm) + §6.3 failure handling + 09f acceptance |
| OQ-1/OQ-2 safety assessment (no data loss under any option once purge is fixed; OQ-1 option 3 needs historical views; OQ-2 option 2 flips 09e/09f gates) | Accepted | Folded into "Open questions" r3 safety paragraphs below, each claim re-verified (single latest `SemanticAppendSnapshot` in `root_range.rs` cache for the option-3 cost) |

Rejected round-2 findings: none. The two strengthened/refined fixes above
(R2-P0-1, R2-P0-2) keep D-3 and D-6 exactly as decided — R2-P0-1 moves no
purge *progress* past an incapable voter (§7.2 states why an install-driven
purge creates none), and R2-P0-2 only chooses which sound check runs per
restart state — so no new owner question arises from r3; OQ-1/OQ-2 remain
the only open confirmations.

### Part r4 — round-3 review of r3

Verification posture for this part: the round-3 review marked every
round-1 (16) and round-2 (7) finding closed and confirmed the OQ-1/OQ-2
safety paragraphs unchanged; r4 spot-checked those closures (gate-free
`purge`, R1'(b1)/(b2) split, looping forwarder, W4/I4 any-failure
`apply_failed`, install slot clear/retire, `wal_generation` document
shape) and re-verified each new finding against the vendored
`openraft-0.10.2` sources, `crates/opendb-node/src/config.rs`,
`crates/opendb-consensus` on this branch, and built lot 09c in
`tmp/raft09c` before it changed the text. No round-3 finding was found
wrong; two fixes refine the review's concrete fix where the literal form
would still lose a case, noted inline.

| ID | Verdict | Where r4 addresses it |
|---|---|---|
| All round-1 (16) and round-2 (7) findings | Confirmed closed; no r4 text change | Accepted as verified by the round-3 disposition check after the spot-checks above. The r4 edits below touch only the three new findings; D-1..D-8 unchanged and the ODS1 format stays frozen (no 09a follow-up beyond the pre-09e hardening already listed) |
| R3-P1-1 §10.1 predicates make "permitted + builds off" unreachable | Accepted | §9.2 (gate sentence), §10.1 (both table rows + `validate_snapshot_gates()`/predicate paragraph: test switch on in a fixture build grants permission alone, `OPENDB_RAFT_SNAPSHOTS=on` refused in shipping builds and whenever the test switch is off, `snapshot_build_enabled() == snapshots_permitted() && OPENDB_RAFT_SNAPSHOTS == on`), §12 09e/09f/09g (regression cells now name the `TEST=on` + `RAFT_SNAPSHOTS=off/on` combinations). Verified against `config.rs`: `validate_forwarding_gates()` refuses `OPENDB_FORWARD_WRITES=on` unconditionally (one forwarding capability), `forward_test_enabled()` is test-switch-plus-`TEST_FORWARD_AUTH_ENABLED`; r3's "master *or* test switch" forced `snapshots_permitted() ⇒ snapshot_build_enabled()`, contradicting Rule S-7's second mode and the 09e/09f/09g cells. OQ-2 is not decided by this fix: §10.1 states option 2's predicate default and the spec still proceeds with recommended option 1 |
| R3-P2-1 single-shot `watchdog_pending` drain can drop a trigger | Accepted; both review alternatives combined | §6.1 (forwarder never clears the flag), §6.3 cases 1-3 (flag survives handoff/deferral; cleared at case-3 spawn, consumed with failure re-arm at preflight), §6.3 B5 step 3 (conditional stale-clear *iff* below the new armed level), §6.3 B6 (loop on `has_completed_snapshot() \|\| has_watchdog_pending()`, actionable-pending definition), §12 09b item 1 + 09f change/acceptance (drain-window regression + both B5 races). Verified in `core/sm/worker.rs` (`try_create_snapshot_builder(false)` awaited, builder spawned, `BuildSnapshotDone(Some)` sent only after `build_snapshot()` returns), `engine/engine_impl.rs` (`on_building_snapshot_done` clears the flag), `engine/handler/snapshot_handler/mod.rs` (`trigger_snapshot` returns `false` while building) and `core/raft_core.rs` (`RaftMsg` drained before notifications). Neither alternative alone suffices — consume-on-spawn without the predicate retry still drops the single shot, retry without a store-side consume point spins — and the review's unconditional B5 clear would lose a full threshold accrued during the encode, hence the conditional form |
| R3-P2-2(1) 09c rework omits `PendingWalRotation.new_wal_base` and `pending_snapshot_install` fields | Accepted | §12 09c "As built" + rework item 4 (defines `WalBase`/`PendingSnapshotInstall` *and* adds `new_wal_base: WalBase`, `wal_base: Option<WalBase>`, `pending_snapshot_install: Option<PendingSnapshotInstall>` with `#[serde(default, skip_serializing_if = "Option::is_none")]`, non-null rejected until 09d/09e; golden-test key sets updated). Verified in `tmp/raft09c` `raft.rs`: `PendingWalRotation` holds only `from_wal_len`/`suffix_len` and `PersistedRootRangeRaftStoreState` holds neither `wal_base`/`wal_generation` nor `pending_snapshot_install` — without the field the item's own `Some` acceptance document would deserialize by ignoring the key |
| R3-P2-2(2) 09c rework omits the suffix check in the prefix `Err` arm | Accepted | §12 09c rework item 1 (suffix `group_disposition(root_range, suffix, command)` for every `index > L_s.index` in both arms; `Err(_) => {}` removed; identical-reason threading) + acceptance (both-arms divergence). Verified in the built threading loop: the suffix call sits only under prefix `Ok`, the `Err(reason)` arm matches the rejection map and never consults `suffix`; `group_disposition` returns `Result<Option<SemanticReplay>, String>`, so agreement is an `Ok`/`Err(reason)` equality check per §8.6 R1'(c) |
| R3-P2-2(3) R0' persists before R1' validates (vs R3' intent cleanup) | Accepted; precision tightened | §7.3 (rotation recovery), §8.3 I4 (install recovery), §8.6 R0' (in-memory candidate tuple; persists/truncates/unlinks nothing) + R3' (single durable persist). Verified: r3's three texts contradicted §8.6's own fail-before-persist header, so bit-rot found by R1' would still have rewritten `raft-state.json`. Tightenings beyond the review's one-liner: `wal_generation` bumps only on the renamed-WAL adoption arms (never-replaced arms keep the watermark), the rotation `.tmp` is left for R3' reclaim instead of discarded in R0', and the startup slot-clear/retire wording now matches a fresh process (empty slot; unlink at R3'). Idempotence holds because R2' leaves exactly the WAL length R0' tests |
| OQ-1/OQ-2 safety check (no option introduces data loss or a `Fatal` crash once `purge` is gate-free) | Accepted; no change to the questions | Safety paragraphs under "Open questions" stand as written; r4 only advances "at r3" to "at r4" there and states OQ-2 option 2's predicate consequence in §10.1 so the still-open choice stays implementable either way. Recommended options retained |

Rejected round-3 findings: none. R3-P1-1 restores a mode D-6/Rule S-7
already decided (it does not pick an OQ-2 option), and the two P2s change
no safety trade — one is trigger liveness, the other rework/startup
precision — so no new owner question arises from r4; OQ-1/OQ-2 remain the
only open confirmations.

### Part r5 — owner decisions of 2026-12-18 and as-built reconciliation

r5 is not a review round: it records the owner's answers to OQ-1/OQ-2
(asked with the etcd/CockroachDB/TiKV/PostgreSQL comparison kept in the
closed-questions section below) and reconciles the text with the merged
09a-09e code. Verification posture: merged `raft.rs` / `raft/snapshot.rs`
/ `root_range.rs` / `config.rs` / `health.rs` and the vendored
`openraft-0.10.2` purge/trigger sources were re-read for this revision
(§15); no cargo build was run in this docs lane.

| Item | Disposition | Where r5 addresses it |
|---|---|---|
| OQ-1 → option 2 (operator-asserted all-voters-current) | Decided as D-9 "cluster version finalized", implemented as operator arm **and** automatic advertisement/confirmation (stronger than assertion alone: the switch arms, positive per-voter advertisements finalize) | §9.2 finalized-cluster mechanism, §10.1 effective predicate, §10.3 `snapshotCluster`, F-16, §12 09f Change/Acceptance + 09g interplay, §14 D-9. Build suppression on detection kept as damage limiter (F-15). Purge-`Fatal` claim re-verified; no new `Fatal` path (§9.2) |
| OQ-2 → option 1 (refused in shipping builds) | Decided as D-10; current 09e behavior retained | §10.1 (option-2 predicate parenthetical removed), §9.2 gated mode unchanged, R-6, §12 09f gate matrix (no warn cell), §14 D-10 |
| As-built 09a-09e vs r4 text | Eight deviations marked explicitly; no ODS1 or v3 format change results | §12 "As-built deviations (r5)" DEV-1..DEV-8; text updates in §8.1/§8.2 (install gate), §6.1/§10.1 (09f boundary), §9.2 (DEV-4) |
| ODB-RAFT-15 (PR #123 merging at r5) + ODB-RAFT-16 (new) | Both made 09f prerequisites; 09f re-verifies PR #123 instead of assuming it | §8.1, §12 09f Prerequisites (ODB-RAFT-16's four test-hardening items spelled out), dependency order |
| Open questions section | Closed; questions, options and safety paragraphs kept as the decision record | Section retitled below; §14 D-9/D-10 are the operative decisions |

Rejected r5 alternatives: a replicated Raft-log finalization record (no
control-record type exists; would need new WAL/`A` semantics for a
re-derivable fact — §9.2/D-9) and a force-finalize override (reopens the
first-purge window by operator assertion error; dead voters are removed
via membership instead — §12 deferred list). No new owner question arises
from r5.


### Part r5b — cross-family review of r5 (Hydrogen)

Hydrogen reviewed r5 (commit 586d7c0) against the merged code and the
vendored `openraft-0.10.2` sources and returned CHANGES with three P1 and
two P2 findings; it confirmed the as-built deviations DEV-1..DEV-8, D-10
consistency across §9.2/§10.1/§12/§14 and compatibility with D-1..D-8.
All five findings are accepted. Docs-only; no cargo build was run.

| Finding | Disposition | Where r5b addresses it |
|---|---|---|
| R5-P1-1 Empty effective voter set before `initialize_cluster()` / join snapshot allows vacuous finalization | Accepted | §9.2 finalization requires a non-empty effective voter set; latch with empty `confirmed_voters` refused at startup; §12 09f r5b acceptance |
| R5-P1-2 Latch load "before `Raft::new`" still permits WAL/state/orphan mutation before corrupt-latch rejection | Accepted | §9.2 latch loaded and validated at the top of `open_with_policy`, before `RootRangeRaftStoreState::load` (R2'/R3', orphan reclaim, WAL rotation all follow); §12 09f Change and Acceptance (byte-identical files after a refused start) |
| R5-P1-3 Pre-finalization `LogsSinceLast` advances `snapshot_tried_at` and Case 3 clears `watchdog_pending`, stalling builds after finalization | Accepted | §6.3 case 3 keeps `watchdog_pending` on a predicate-only refusal; §9.2 finalization/resumption nudge; §12 09f r5b acceptance |
| R5-P2-1 `confirmed_voters` not pruned on removal; ambiguous §10.1 predicate phrasing | Accepted | §9.2 rules (a)-(c): current-voter subset, removal prunes, fresh `0` subtracts while stale/unknown does not; §10.1 predicate restated; §12 09f r5b acceptance |
| R5-P2-2 `RootRange::new_raft_backed` default boundary and `/status` `snapshotCluster` edge cases | Accepted | §10.1 exact default boundary; §10.3 `snapshotCluster` edge cases; §12 09f golden JSON cases |

No new owner question arises from r5b: every fix narrows behavior inside
D-9 as decided and adds no `Fatal` path (purge and install still never
read the latch or capability state).

## Open questions for the owner (r2) — closed in r5 (2026-12-18)

D-1..D-8 (§14) stand as decided. Two r2 mechanisms implement a decided
intent differently from the text the owner approved, because the approved
mechanism proved unimplementable or incomplete on openraft 0.10.2. The spec
above already proceeds with the recommended option in each case (lots before
09f do not depend on the answers); these questions asked the owner to confirm
or override before 09f/09e bake them in. **Closed 2026-12-18: OQ-1 is decided
as option 2 (D-9, cluster version finalized, §9.2/§14) and OQ-2 as option 1
(D-10, refused in shipping builds, §10.1/§14).** The questions, options,
safety paragraphs and system comparisons below are kept verbatim as the
record the owner decided from; where they say "recommended" or "still
open", read them as of r4. (Round-2 review safety assessment, re-verified
in r3 after the purge-gating fix, confirmed unchanged by the round-3 review
and the r4 §10.1 predicate fix, and re-verified for the chosen mechanisms
in r5 §9.2: no option
below introduces data loss or a `Fatal` path).

- **OQ-1 (D-3 mechanism) — build suppression leaves a first-purge window.
  DECIDED 2026-12-18: option 2, as D-9 (§14); §9.2 is the operative
  mechanism (operator arm + automatic confirmation).**
  Decided intent: "block all purge while an incapable voter exists."
  openraft 0.10.2 makes that literal reading unimplementable: failing
  `purge()` stops the leader, and acking without purging desyncs the
  engine (§2.5). r2 therefore blocks purge *progress* by suppressing
  snapshot builds once a peer is flagged (§9.2). Consequence the owner
  should accept explicitly: detection happens on the first snapshot *send*,
  which is itself caused by a purge that already deleted logs that peer
  needs — so one purge can escape before suppression engages, and that peer
  stalls (no data loss) until upgraded. Options:
  1. **Accept suppression + phase discipline (r2, recommended).** The
     rolling-upgrade rule (flip `SNAPSHOTS=on` only after every voter runs
     the new binary) is the real guard; suppression is the damage limiter.
  2. **Additionally require an operator-set "all voters current" switch**
     before the first build after upgrade. Closes the window by assertion
     rather than detection; adds a runbook step every upgrade must perform
     correctly.
  3. **Revisit D-3's alternative** (purge only to the minimum incapable
     match index). Still unimplementable as a purge-time guard for the same
     `Fatal` reason; it would have to become a *build-target* cap (never
     select a snapshot past the slowest voter), which couples snapshot
     progress to the slowest peer permanently, not just during upgrades.
     It also cannot be implemented on the current pin path: B1 pins only
     the latest published view (`RootRange` caches a single
     `SemanticAppendSnapshot`), so building at an older slowest-voter index
     would require retaining historical views or a rebuild-from-WAL encode
     path — extra lot work the spec does not currently contain.
  *Safety under every option (r3).* Option 1: breaking the phase-1 rule
  only stalls the one un-upgraded lagging voter; quorum, durability and
  the never-fatal purge (§7.2, now gate-free) are unaffected. Option 2
  changes only when suppression lifts (operator assertion instead of
  detection), so every mechanism above stands unchanged. Option 3 is
  durability-safe but not yet buildable on the pin path; until historical
  views exist, its only safe implementation is to suppress builds
  entirely while the slowest voter lags — which degenerates to option 1
  (compaction stalls, nothing unsafe happens). Choosing option 3 later
  therefore cannot strand the lots built for option 1.
  How the references handle the analogous gap: etcd avoids it by version
  negotiation — members advertise capabilities and a leader will not compact
  past what an old member can consume because snapshot *sending* to such a
  member is how it catches up (snapshots are always receivable there);
  CockroachDB gates new replica behaviors behind cluster-version settings
  that only advance once every node reports the new binary (closest to
  option 2); TiKV relies on rolling-upgrade ordering plus its ability to
  always receive region snapshots (closest to option 1); PostgreSQL has no
  in-core analogue (physical replication slots show the inverse hazard:
  retention pinned by the slowest consumer, unbounded disk — what
  `max_slot_wal_keep_size` caps at the cost of invalidating the slot, i.e.
  option 3's trade in another form).
- **OQ-2 (D-6 sub-option) — refused-in-shipping vs warn-and-flag.
  DECIDED 2026-12-18: option 1, as D-10 (§14); §10.1 carries no
  warn-and-flag variant from r5 on.** D-6 as
  decided allows either "refused in release builds until ODB-RAFT-11" or
  "at minimum a loud startup warning + `forward_test_mode`-style flag".
  r2 implements the first, byte-mirroring the forwarding gate (§10.1),
  including refusing to serve the snapshot receiver in shipping builds.
  Confirm, or switch to:
  1. Refused in shipping builds + test-fixture switch (r2, recommended —
     identical posture to forwarding, one mental model, no
     unauthenticated state-replacement endpoint in production binaries).
  2. Warn + `/status` flag, builds allowed on trusted networks now.
     Operators get bounded logs before ODB-RAFT-11; the runbook must state
     the trusted-network assumption, and R-6 becomes a live production
     exposure rather than a gated one.
  *Safety under every option (r3).* Neither option changes consensus or
  crash safety: receiver full pre-validation (§8.2) is mandatory under
  both, and `purge` reads neither predicate (§7.2), so the gate can never
  become a `Fatal` path either way. What option 2 changes is exposure —
  unauthenticated state replacement on `internal_addr` (R-6) in shipping
  builds — plus paperwork: `validate_snapshot_gates()` warns instead of
  refusing, §9.2's gated mode serves the receiver, and 09e's "gated builds
  keep the pre-lot refusal" acceptance and 09f's gate matrix flip
  accordingly. Lots 09a-09e as specified serve either answer; only 09f's
  gate function and tests depend on it.
  Reference points: etcd and CockroachDB both authenticate peer traffic by
  default (mTLS) and treat running without it as an explicit insecure mode
  — closer to option 2 with a warning, but their "insecure" toggles are
  hard to miss; TiKV similarly assumes TLS configuration is the operator's
  explicit choice; PostgreSQL's `trust` HBA mode is the cautionary tale for
  warn-only defaults. Forwarding in this repo chose option 1; consistency
  argues for the same here.

## 14. Owner decisions (D-1..D-8 decided 2026-12-16; D-9/D-10 decided 2026-12-18)

**Decided by the owner on 2026-12-16: every recommended option below is retained**
(D-1 materialized state, D-2 binary snapshot connections, D-3 block all purge while an
incapable voter exists, D-4 on-demand audit, D-5 learner plumbing in 09g without operator UX,
D-6 production gate until ODB-RAFT-11, D-7 full snapshots in v1, D-8 5,000 logs / 256 MiB /
keep 1,000 as starting defaults, adjusted with 09f bench data). The options were presented
against etcd, CockroachDB, TiKV and PostgreSQL mechanisms.

**Decided by the owner on 2026-12-18 (r5): OQ-1 -> D-9 and OQ-2 -> D-10**
at the end of this section, asked with the same
etcd/CockroachDB/TiKV/PostgreSQL comparison (kept in the closed-questions
section). D-9 refines D-3's mechanism without changing its intent; D-10
narrows D-6's sub-option without changing D-6.

Each decision names the recommended option first. Build lots do not start
on a decision's surface before the owner answers.

- **D-1 Snapshot payload: materialized state (recommended) vs WAL-prefix
  copy first.** Recommendation: materialized as specified (§4.2); allow
  09b to produce identical bytes from a rebuild as a sequencing step.
  Alternative ships log-compaction sooner but never bounds restart time
  or WAL disk, and would need a second format later.
- **D-2 Transfer framing: binary snapshot connections (recommended) vs
  base64-in-JSON.** Recommendation: binary (§8.1 option 1) — ~4x smaller
  wire, no per-byte JSON pass, contained listener change. Alternative
  keeps one frame kind at permanent transfer cost.
- **D-3 Purge guard with an incapable voter: block all purge
  (recommended) vs purge to the minimum incapable match index.**
  Recommendation: block (simpler, safe, only bites during the phase-1
  upgrade window). Alternative needs per-peer match-index plumbing
  (UNVERIFIED-5) for a transient state.
- **D-4 Snapshot fidelity audit mode: off by default, available as an
  operator-triggered verify (recommended) vs verify every build before
  selection.** Recommendation: on-demand `trigger`-style audit that
  rebuild-compares without selecting; every-build verification reintroduces
  O(history) cost per snapshot until the first purge, defeating F-2
  budgeting. (09b/09c tests already prove codec fidelity offline.)
- **D-5 Learner join in ODB-RAFT-09 scope: minimal harness plumbing in
  09g (recommended) vs defer membership changes to a separate Track lot.**
  Recommendation: include the consensus wrappers and tests, exclude
  operator/admin UX. Deferring leaves "new node catch-up" unproven
  end-to-end, which is half the task statement.
- **D-6 Production gate: snapshots may be enabled in production only
  after ODB-RAFT-11 peer authentication (recommended) vs enable on
  trusted networks immediately.** Recommendation: gate like forwarding
  (`OPENDB_RAFT_SNAPSHOTS=on` refused in release builds until ODB-RAFT-11,
  or at minimum a loud startup warning + `forward_test_mode`-style flag
  on `/status`). Alternative accepts R-6 as-is for private-network
  deployments; if chosen, the runbook must state the network assumption.
- **D-7 Incremental/differential snapshots: out of scope for v1
  (recommended).** Full-state snapshots each cycle are O(live state) to
  build and send (R-7/R-8). Recommendation: accept for ODB-RAFT-09;
  revisit only with field data showing snapshot cost dominating. The
  section framing (§5.2) leaves room for a v2 delta section kind.
- **D-8 Default thresholds: 5,000 logs / 256 MiB / keep 1,000 logs
  (recommended starting point).** These are guesses within an order of
  magnitude, pending bench data from 09f (build duration vs state size on
  the sentropic POC seed). Recommendation: ship these defaults, require
  09f to publish the measured build/transfer rates in its PR, and adjust
  before 09g enables anything in the lab.
- **D-9 First-purge window (OQ-1): cluster version finalized — decided
  2026-12-18, option 2.** Snapshot builds activate only once every voter
  is confirmed on a snapshot-capable binary. As specified in §9.2/§10.1:
  flipping `OPENDB_RAFT_SNAPSHOTS=on` on every voter is the operator arm
  (CockroachDB: the operator finalizes the cluster version only after all
  nodes run the new binary), each voter advertises
  `snapshot_receive_version` over the peer RPC and the cluster counts as
  finalized only at the minimum over voters (etcd: members advertise
  their version and the cluster version moves only when all members are
  upgraded), finalization latches durably per node
  (`snapshot-cluster-version.json`, monotonic, re-derivable by probing,
  never silently reverted), and the D-3 build suppression stays as the
  damage limiter behind it. Rejected: r4's recommended option 1
  (suppression + phase discipline alone — TiKV's ordering posture — leaves
  the first purge to operator correctness) and option 3 (purge/build to
  the slowest voter — PostgreSQL's slot-retention trade — still
  unimplementable as a purge guard on openraft 0.10.2 and, as a build
  cap, still needs historical pinned views the store does not keep).
  Also rejected for 09f: a replicated log record for the latch (no
  control-record type; §9.2) and any force-finalize override. No part of
  D-9 gates `purge` or `install_snapshot`; §9.2 re-verifies that refusing
  purge is `Fatal` in 0.10.2 and that this mechanism adds no `Fatal`
  path. Build surface: lot 09f (mechanism + tests), lot 09g (learner/
  promotion interplay).
- **D-10 D-6 sub-option (OQ-2): refused in shipping builds — decided
  2026-12-18, option 1.** Until ODB-RAFT-11, shipping builds refuse
  `OPENDB_RAFT_SNAPSHOTS=on` and serve no snapshot receiver (binary
  dispatch unserved, JSON refusal byte-identical to pre-lot); the
  fixture build grants permission only through
  `OPENDB_TEST_RAFT_SNAPSHOTS` with `snapshot_test_mode` on `/status`.
  This is the merged 09e behavior and the forwarding gate's posture (one
  mental model, no unauthenticated state-replacement endpoint in
  production binaries). Rejected: option 2 (warn + `/status` flag with
  builds allowed on trusted networks now — the etcd/CockroachDB/TiKV
  "explicit insecure mode" shape — because this repo already chose
  refusal for forwarding and PostgreSQL's `trust` mode is the cautionary
  tale for warn-only defaults). §10.1 therefore specifies no
  warn-and-flag predicate variant from r5 on; 09f's gate function is the
  only surface this decision still has to land.

## 15. Verification index

What this design verified by reading code (all on `origin/main` at
`e13d4f1`, plus the vendored `openraft-0.10.2` / `openraft-legacy-0.10.2`
sources matching `Cargo.lock`):

- Disabled-snapshot surface: policy, `SnapshotData = ()` sites, refusal
  strings, peer-RPC vote-observation behavior and tests (`raft.rs`).
- Store/state shapes: `PersistedRootRangeRaftStoreState` v2 fields,
  `RetainedLog` span-copy persistence, atomic replace + directory sync,
  S1-S5 apply and R1-R3 recovery including both startup rejections.
- Applied view: `SemanticReplay`/`SemanticAppendSnapshot` fields,
  `PublishedPrefix`, `pin_semantic_snapshot` /
  `cached_applied_projection`, rebuild-from-records entry points.
- WAL: `ODW1` v1/v2 framing, 16 MiB caps, `truncate_and_sync`,
  `RetainedWalVerifier`, test fault hooks; `CommitRecord::VERSION = 2`.
- Consumers: `Session::min_applied` + `wait_for_min_applied`
  (`database.rs`), harness `wait_for_applied` retained-ID check,
  `ReadPolicy::ReadIndex` sites, forward ingress separation and caps
  (`forward.rs`), `WriteUnit`/`ForwardOutcome` shapes (`write_unit.rs`),
  commit-worker coalescing staying on the local path (`commit_worker.rs`).
- openraft 0.10.2: `SnapshotPolicy`, `Config` snapshot fields and
  defaults, `RaftStateMachine`/`RaftSnapshotBuilder` contracts,
  `Snapshot`/`SnapshotMeta` shapes, `purge` contract,
  `full_snapshot`/`install_full_snapshot` obligations including panic
  preconditions, `trigger().snapshot()/purge_log()`, legacy chunk message
  layout and receiver contract, `RaftMetrics::{snapshot, purged}`.
- Specs/notes: forwarding v2 §3.4 (the retention rule this design amends),
  Sprint 2 snapshot boundary, Sprint 4/5 non-goals, WAL framing and
  commit-delay roadmaps.

Marked unverified inline, with the lot that must pin each one:
UNVERIFIED-1 (RowProjection copy-on-write completeness, 09a),
UNVERIFIED-2 (per-table field classification, 09a),
UNVERIFIED-3 (every `replay()`/length-keyed cache caller — r2 completed the
watermark-relevant part, §8.5; the full caller audit completes in 09d),
UNVERIFIED-4 (core behavior for already-covered snapshots, 09e),
UNVERIFIED-5 **retired in r2** (D-3 no longer needs per-peer match-index,
§9.2), UNVERIFIED-6 (free-space check without a new dependency, 09f — now
preflight-only, §6.3, so a conservative answer cannot break safety).
No cargo build or test was run for this design lane, per brief; every
mechanism claim above is a source reading, not an execution result.

Additional r2 verification (same posture — source readings, this lane):

- openraft 0.10.2 fatal semantics: `core/sm/worker.rs`
  (`try_create_snapshot_builder(false)`, `sto_write_snapshot` /
  `sto_read_snapshot` propagation to the worker loop),
  `core/raft_core.rs` (`handle_state_machine_result`, `run_purge_log`),
  `engine/engine_impl.rs` (`on_building_snapshot_done` + `update_snapshot`
  non-regression), `engine/handler/log_handler/mod.rs` (`calc_purge_upto`,
  `accept_purge` before the storage call),
  `engine/handler/following_handler/mod.rs` (both `install_full_snapshot`
  panic asserts, purge-through-`L_s` on install),
  `engine/handler/snapshot_handler/mod.rs`, `storage/helper.rs` (sole
  `force = true` caller + `unwrap`), `storage/v2/raft_state_machine.rs`
  (`force` contract), `raft/trigger.rs` (manual trigger is `force = false`;
  manual purge ignores `max_in_snapshot_log_to_keep`),
  `replication/snapshot_transmitter.rs` (replication reads
  `get_current_snapshot`, never force-builds), `config/config.rs`
  (`LogsSinceLast(5000)`, chunk/keep defaults), `raft/mod.rs`
  (`with_raft_state`), `log_id/mod.rs` (derived full-ID order).
- This repo: `database.rs` (`last_replayed_wal_len`,
  `refresh_engine_from_wal`, `execute_reserved`,
  `invalidate_replay_watermark`, `OpenerSnapshot`,
  `append_guarded_sequenced` order), `root_range.rs`
  (`begin_proposal_until` two-lock fence, `PublishedPrefix` /
  `SemanticAppendSnapshot` shapes, `bootstrap_replica_node_ids` derivation,
  self-in-peers requirement), `raft.rs` on `main` (`log_id_key`, rejection
  count equality, frame-length constants and BE framing, all three
  `SnapshotData = ()` sites), `row_projection.rs` (`legacy_json_keys` set
  site + `has_primary_key_conflict`), `range_catalog.rs` /
  `archive_manifest.rs` (no serde derives, private fields), consensus
  `Cargo.toml` (no `crc32fast`), `config.rs` / `main.rs`
  (`validate_forwarding_gates`, unconditional `initialize_cluster`),
  `wal.rs` (`RetainedWalVerifier` private offset, recovery fence),
  `pgwire.rs` (test-only `wal_byte_len` monotonicity assumptions).
- Built lots (worktree `tmp/raft09c` at its review commits): 09a
  `TableSchemaPayload.legacy_json_keys` + golden fixture containing the
  field + local CRC-32; 09b all-three `SnapshotData` sites changed, loans
  increment-only, probe `AlreadyExists` behavior; 09c swallowed suffix
  disposition, B5 mutate-before-persist, header-vs-base-only decode check,
  missing `deny_unknown_fields`, loose orphan parsing.

Additional r3 verification (same posture — source readings, this lane):

- openraft 0.10.2: `engine/handler/following_handler/mod.rs`
  (`install_full_snapshot` sets `purge_upto` and queues `purge_log`
  unconditionally after queueing the install), `core/raft_core.rs`
  (`run_purge_log` propagates `purge` `Err` as fatal; runtime loop drains
  `RaftMsg` before notifications; `ExternalCommand::Snapshot` reaches
  `trigger_snapshot`; policy path sets `snapshot_tried_at` only when a
  build was queued), `engine/handler/snapshot_handler/mod.rs`
  (`trigger_snapshot` returns `false` while building),
  `config/config.rs` (`should_snapshot` window past `snapshot_tried_at`),
  `log_id/mod.rs` (`LogId` field order `leader_id` then `index`).
- Built lots re-read for the r3 shape questions: `tmp/raft09c` `raft.rs`
  (`PersistedRootRangeRaftStoreState` skip-if-none discipline, v2/v3
  version choice in `persist()`, the R1'(b) threading loop including the
  swallowed arm and the suffix-matched rejection count,
  `snapshot_build_gate` as a production field) and
  `raft/fixtures/raft-state-v3.json` (key set: `snapshot_base` present,
  no `pending_wal_rotation`/`wal_base`/`wal_generation`); built 09a
  `row_projection.rs` (`next_table_generation` rejected only below the
  maximum restored generation, with last-assigned semantics); this repo
  `root_range.rs` single-entry `semantic_append_cache` (latest view only,
  for the OQ-1 option-3 cost).

Additional r4 verification (same posture — source readings, this lane):

- This repo: `crates/opendb-node/src/config.rs`
  (`validate_forwarding_gates()` refuses `OPENDB_FORWARD_WRITES=on`
  unconditionally, including in fixture builds; `forward_test_enabled()`
  is test-switch plus the build constant;
  `TEST_FORWARD_AUTH_ENABLED = cfg!(feature = "test-forward-auth")` in
  `crates/opendb-consensus/src/lib.rs`) against every
  `snapshots_permitted()`/`snapshot_build_enabled()` consumer in this
  spec (Rule S-7, §7.2, §9.2, §10.1, 09e/09f/09g).
- openraft 0.10.2: `core/sm/worker.rs` (`build_snapshot` awaits
  `try_create_snapshot_builder(false)`, sends `BuildSnapshotDone(None)`
  on deferral, otherwise spawns `builder.build_snapshot()` and sends
  `BuildSnapshotDone(Some(meta))` from the spawned task),
  `engine/engine_impl.rs` (`on_building_snapshot_done` clears
  `building_snapshot`), `engine/handler/snapshot_handler/mod.rs`
  (`trigger_snapshot` returns `false` while building),
  `raft/trigger.rs` (manual snapshot queues `ExternalCommand::Snapshot`),
  `core/raft_core.rs` (loop drains `RaftMsg` before notifications;
  `handle_state_machine_result` applies `BuildSnapshotDone`).
- Built lot 09c re-read for the r4 precision questions: `tmp/raft09c`
  `raft.rs` (`SnapshotBase`/`PendingWalRotation` shapes —
  `new_wal_base` absent; `PersistedRootRangeRaftStoreState` field set —
  no `wal_base`/`wal_generation`/`pending_snapshot_install`; the
  R1'(b) threading loop — suffix `group_disposition` only under prefix
  `Ok` with `Err(_) => {}`, prefix `Err(reason)` arm map-only;
  `group_disposition` signature and `Ok(Some)`/`Ok(None)`/`Err(reason)`
  meanings; startup rejects a present `pending_wal_rotation` but has no
  install-intent field to reject).

Additional r5 verification (same posture — source readings, this lane; no
cargo build or test run, per brief):

- Merged lots on `origin/main` (`41cfd3c`): `raft.rs`
  (`SnapshotGates`/`SnapshotRuntimePolicy` with `default_for_build()`;
  `root_range_raft_config()` still `SnapshotPolicy::Never`;
  `handle_peer_rpc` binary-`S` dispatch + gated JSON refusal strings
  including the permitted-node "require binary snapshot framing" arm;
  binary receiver with `append_entries_install_gate` +
  `snapshot_install_epoch` and the under-gate gate re-check;
  `try_create_snapshot_builder` cases 1-3 with the r4 predicate formula;
  `install_snapshot` opening gate `Err`; gate-free `purge()` P1-P3 with
  candidate persist and decoupled rotation; `full_snapshot` local
  `Unreachable` embedding the pre-lot substring; v3 persisted fields
  `snapshot_base`/`wal_base`/`wal_generation`/`pending_wal_rotation`/
  `pending_snapshot_install` with lazy-v3 writing; `snapshot_byte_threshold`
  resting at `0`; no `SnapshotCapability`, no incapable-voter flag, no
  `change_membership`/`add_learner` anywhere),
  `raft/snapshot.rs` (ODS1 v1, `SNAPSHOT_FORMAT_VERSION = 1`, header
  pinning `RAFT_STORE_VERSION (2)`, `legacy_json_keys` required field),
  `root_range.rs` (`new_raft_backed_with_commit_delay` self-in-peers
  requirement, fixture gate/trigger surface including the permanent
  `trigger_snapshot_fixture` enable), `config.rs` (no snapshot knobs, no
  `validate_snapshot_gates()`; forwarding gate as the template),
  `health.rs` (`/status` = `walHealthy` + `RecoveryStatus` with
  `forwardTestMode` only), and `.track/events.jsonl` (ODB-RAFT-15 body:
  gate hold/wait bounds, fixture gate-flip residual,
  `trigger_snapshot_fixture`).
- openraft 0.10.2 re-verification for D-9: `engine/handler/log_handler/mod.rs`
  (`purge_log` accepts the purge in engine state before queueing
  `Command::PurgeLog`; `calc_purge_upto` bounds), `core/raft_core.rs`
  (`run_purge_log` → `purge().sto_write_logs()?` inside `run_command`
  returning `Fatal`; `handle_state_machine_result` propagating
  state-machine `Err` the same way),
  `engine/handler/snapshot_handler/mod.rs` (`trigger_snapshot` drops
  while building). Conclusion restated in §9.2: refusing purge remains
  `Fatal`, and the D-9 surfaces (capability RPC, prober, latch file,
  effective predicate) add no `Err` to `build_snapshot()` /
  `install_snapshot()` / `get_current_snapshot()` / `purge()`.






