# Not-leader write forwarding, v2 (ODB-RAFT-08)

Design revision 3, 2026-12-11. Supersedes `raft-not-leader-forwarding-2026-12-10.md`.
Inputs are the ChatGPT reviews in `.h2a/REVIEW-raft08-design-chatgpt.md` and `.h2a/REVIEW-raft08-design-chatgpt-r2.md`,
the 2026-12-11 owner decisions and v1 reference `feat/raft-forward-not-leader` at `94c39d0`. Production depends on ODB-RAFT-11.

## 1. Design invariants

- **Rule P — proposals.** Prepare on the leader against an immutable applied snapshot at full log ID `B`.
  OpenRaft admits the command only if the leader is still `(T,L)` and its last log ID is still `B`.
- **Rule N — state-dependent unit answers without a proposal.** After execution, obtain a fresh ReadIndex barrier
  for the same leader and the same durably applied snapshot. This includes SQL errors, dry runs, 40001 and zero-record writes.
- **Rule D — apply.** Sync the WAL group, sync the applied metadata, publish the applied prefix, then answer.

## 2. Transport choice

Forward the SQL for one atomic unit by peer RPC. This resolves leadership per unit and prepares against the leader's
state. The v1 record-shipping path evaluates expressions such as `SET n = n + 1` on the follower and applies one
entry in multiple WAL appends. Adding a base precondition to shipped records makes progress depend on the follower
keeping up with the leader. Proxying pgwire pins pooled sessions to a leader across elections.

## 3. Protocol

```text
pgwire/follower               leader task                       OpenRaft / store
      |-- authenticate, Hello ---|                                     |
      |-- SQL unit, budgets ---->| reserve, capture B, execute         |
      |                          |-- no proposal: ReadIndex --------->| confirm quorum, barrier at B
      |                          |-- proposal: expect (T,L) and B --->| commit, WAL sync, metadata sync
      |                          |<-----------------------------------| publish prefix, answer
      |<-- result or outcome ---|                                     |
      | wait for local apply if committed, then answer                |
```

### 3.1 Leader preparation

`SharedDatabase::leader_execute(unit,S,D)` uses `RootRange::begin_proposal(S)` and `Proposal::commit`.
Local and forwarded writes, transaction statements and local admin/bootstrap mutations share one submission lane.
Admin mutations use a closure and run locally. The static local-follower mode immediately returns `NotLeader`.

1. Reserve the lane by `S` and capture the committed leader ID `(T,L)` from `raft.as_leader()`.
2. Register for log, publication and leadership changes, then sample the last log ID and `(E,A,W)` together
   under the store mutex. On mismatch, release that mutex before waiting. On wake, recheck leadership and
   resample both under the mutex by `S`, including the current leader's blank entry. On full log ID equality,
   set `B = E`, pin the immutable `WAL[0,W)` prefix, then release the store mutex before execution or any wait.
3. Execute on a private checkpoint on a bounded query worker. Check the execution deadline during projection
   refresh, parsing, planning, scans, joins, sorts, mutations and serialization at bounded work intervals. Discard
   tentative state on cancellation. The node-owned coordinator rechecks `S` before it can submit.
4. Use Rule N for a state-dependent result with no records to propose. Parse errors and transport gate failures
   can answer directly. For writes, cap serialization, stamp the IDs and use Rule P. Retry a stale base within `S`.
5. Once queued, the node coordinator owns the response stream and the reservation under §3.8. Client disconnect
   leaves that proposal under observation and triggers no retry.

### 3.2 Raft fences and outcomes

Rule P sends one command via OpenRaft 0.10.2 `client_write_many([cmd], WriteOption::expect_leader((T,L))
.with_last_log_id(B))`. RaftCore checks both preconditions at append. Log index alone is insufficient.

For Rule N, call `get_read_linearizer(ReadPolicy::ReadIndex)` after execution. By `S`, check the barrier leader ID
from `noop_log_id()`, full `read_log_id().log_id() == B`, and readiness via `try_await_ready`. A newer barrier requires
a fresh snapshot and execution. Leadership mismatch or loss of quorum yields 57P03, including for duplicate-key errors,
dry runs and zero-row counts on an isolated former leader.

| Evidence | Outcome |
|---|---|
| Expiry before handoff, closed queue on send, or cancellation proven before enqueue | Definite, return 57P03 |
| RaftCore returns `ForwardToLeader` or the last-log-ID precondition fails | Definite pre-append rejection. Re-resolve leadership within `R` or reprepare the stale base within `S` |
| Apply returns `Applied` | Committed, durable and published on the leader |
| Apply returns `Rejected` | Committed no-op. Return `XX000` and log the invariant failure |
| Possible enqueue with no definitive result, including timeout, discarded log entry, fatal stream error or missing reply | 08007, outcome unknown. Suppress automatic retry |

### 3.3 IDs and command format

Only `Proposal::commit` allocates IDs from the pinned tail at `B`. For `n > 0` records, check `n` fits both ID
types and check each upper endpoint (`tail.tx_id + n` and `max(tail.ts, tail.tx_id) + n`) before stamping.
Use checked conversions and additions for `tx_id = tail.tx_id + 1 + i` and `ts = max(tail.ts, tail.tx_id) + 1 + i`.
Overflow discards tentative state and returns 22003 through Rule N without enqueue. `Applied` returns the ID range.
New `RootRangeCommand` entries carry `base_records: Some(A)`. Legacy entries decode an absent field as `None`.

### 3.4 Durable application and restart

`A` counts applied WAL records and `W` is their byte boundary. Use one v2 WAL frame per accepted command,
with length, record count, record array and checksum. Keep v1 frame decoding. The serialized Raft store owns
WAL writes and replacement of `raft-state.json`, which adds `applied_wal_len` and a rejection map keyed by full log ID.
Raft persists each entry before applying it. State format v2 requires both fields; only format v1 uses migration.

Keep `SnapshotPolicy::Never` and reject prefix purge and snapshot installation in storage. Require the unpurged log
from the initial index through the exact `last_applied`. A purge marker, gap or incompatible installed snapshot fails
startup before truncation, migration or publication. Raft may still truncate an uncommitted suffix during reconciliation.

| Apply of committed entry `E` | Action |
|---|---|
| S1 — Already applied | Verify the redelivery matches the retained entry, then rebuild the response from that entry and its persisted disposition. Return the original `Applied` IDs, `Rejected` reason or non-normal `Noop` |
| S2 — Disposition | Pure versioned validation against the prefix at `A`. A new command with wrong `base_records` or invalid records deterministically returns `Rejected{reason}`. Legacy normal entries retain their historical disposition as applied. Blank and membership entries emit no WAL |
| S3 — WAL | For an accepted group, append at `W` and sync the entire frame before advancing. Make new WAL and directory entries durable if created. Rejected and non-normal entries keep `A,W` |
| S4 — Metadata | Persist `last_applied = E`, the new `A,W`, and any rejection in one replacement. Write and fsync the temporary file, rename it, then fsync its parent directory |
| S5 — Publication | Publish the complete tuple atomically, then release the apply response |

On an I/O failure in S3 or S4, stop apply and recover before serving. `RootRange::replay*`, `wal_byte_len`,
projection refresh and apply waiters use the published tuple. Readers pin a prefix by byte boundary and wait for
recovery to publish the first tuple, with 57P03 at their deadline.

| Startup, with readers and apply gated | Action |
|---|---|
| R1 — Validate the retained prefix | Stream retained Raft entries through the exact `last_applied` in order. Recompute versioned dispositions against the accumulated prefix and match the persisted rejection map. Strictly decode and match accepted groups and count `A` within `W`. In v1, derive `W` while validating exactly the first `A` records at complete frame boundaries. Any mismatch, or a missing state file with a nonempty WAL, fails startup before mutation |
| R2 — Discard the suffix | Truncate exactly to the verified `W` and sync the WAL, including the retained prefix during v1 migration. Read no suffix frames, including a full-length CRC-invalid frame or a complete frame still in the OS cache |
| R3 — Publish and resume | Make the selected metadata file and its directory durable before publishing, including after a process restart following rename. Persist migrated metadata as v2. Apply entries after `last_applied` when Raft confirms them committed. Read them from the durable Raft log or replicate them from the leader |

In R1, validate each fixed WAL header first. Check integer conversions, offset/length sums, count arithmetic and
size products before allocating. Reject any frame beyond the physical file or `W` when present, and any count
beyond remaining `A` or the expected retained group. Cap full v2 WAL frames at 16 MiB. For v1, stream the
single-record payload against the expected retained record, bounding value lengths and collection growth by its
historical encoding. Bound every read to the verified range, and stream checksum validation and typed decoding
with bounded scratch space and nesting. Reserve no memory from unvalidated lengths or counts, including in
retained-log decoding. Corruption fails R1 without mutation.

A crash before S4 can leave a complete or torn suffix. Restart discards it and reapplies the committed entry through
S2–S5, including a fresh WAL sync. A crash during metadata replacement can recover either prefix. Both name synced
WAL bytes. After S4 is durable, replay of that entry takes S1. The same checks apply after a second crash in recovery.

### 3.5 Size limits

| Limit | Enforcement before proposal |
|---|---|
| 15 MiB serialized Raft command | Check every producer, including bootstrap, and verify the encoded single-entry `AppendEntries` and the v2 WAL frame each fit 16 MiB. Keep existing multi-entry prefix splitting. Apply validates the WAL frame cap in S2 |
| 3 MiB serialized result for forwarded and transaction statements | Stop materialization/encoding at the cap, including dry-run comparison evidence. Check the whole forward response against 4 MiB, reserving maximum encoded widths for IDs and other envelope fields. Bound error details to fit too |
| 3 MiB cumulative transaction prefix, 128 statements | Bound serialized statements plus expected results as the buffer grows, including the prospective new pair before releasing its dry-run result. Check on sender and receiver. Enforce the 4 MiB cap on the complete request |
| 64 MiB execution memory per unit | Charge all request-owned allocations before allocation or growth, including parsing, planning, private projection state, scans, joins, sorts, mutations and result/comparison data. Charge live capacity across the entire replay prefix; release charges when memory is freed. Shared immutable pages stay shared |

Require budget accounting and cancellation for every admitted operator. On any limit, stop, discard the checkpoint and
return 54000, through Rule N if state-dependent. Explicit COMMIT returns a command tag and the applied ID range if it wrote.

### 3.6 SQL units and transaction lifecycle

`WriteUnit { clock_micros, statements, expect, mode: DryRun | Commit }`. Capture the clock at `BEGIN` or on
autocommit receipt. Use it for `now()`, `CURRENT_TIMESTAMP` and `DEFAULT now()` throughout execution and replay.
`parse_at` and `prepare_at` receive that same clock. Autocommit writes and `DO` blocks use one Commit unit.

- Explicit transaction replay allows only `SELECT`, `INSERT`, `UPDATE` and `DELETE` on the private RootRange
  checkpoint, including `RETURNING`, with supported deterministic expressions or the captured clock. Check the
  plan and reachable functions, defaults and triggers before any evaluation, including planner-time evaluation.
  Reject unsupported operations such as `DO`, DDL, sequences/identity allocation and external or session effects.
  Return 0A000 for a new statement or 40001 for an earlier successful statement. Autocommit units may re-execute
  on a stale base, so all their operations, including `DO`, must also confine effects to the checkpoint.
- For statement `k` inside `BEGIN`, replay `S1..Sk` against the leader snapshot and compare earlier results
  to `R1..R(k-1)`. The final result passes Rule N. This forwards transaction reads and exposes prior tentative writes.
- COMMIT replays the full prefix and compares every result before Rule P. A changed result or SQL evaluation error
  on an earlier successful statement returns 40001 through Rule N. New statement errors and execution limits keep
  their SQLSTATE. A read-only or zero-record COMMIT passes Rule N.
- Compare command tags, affected counts, column descriptors and typed values. Compare unordered rows as multisets
  with multiplicity. For top-level `ORDER BY`, compare sort-key groups in sequence and tied rows as multisets.
  Use the executor's typed sort keys and ordering equivalence to identify ties. A DryRun returns the comparison
  evidence, including hidden sort keys, for the session's `expect`. Pgwire emits only the visible result.
  Changed rows selected by `LIMIT` still count as a changed result.

| Session state | Event and transition |
|---|---|
| Idle (`I`) | BEGIN captures the clock and creates an empty buffer, state `T` |
| In transaction (`T`) | A successful statement adds its SQL and result. A statement error drops the buffer and enters `E` |
| Failed (`E`) | Further statements get 25P02. ROLLBACK or COMMIT returns `ROLLBACK` and enters `I` |
| In transaction (`T`) | COMMIT detaches the buffer before sending or submitting and returns to `I` on any definite outcome |
| In transaction (`T`) | ROLLBACK or disconnect drops the buffer. ROLLBACK enters `I` |

`ReadyForQuery` reports the actual state. A repeated COMMIT after a definite outcome warns 25P01 and proposes
nothing. For 08007, send a fatal error and close the session before processing pipelined statements. Clients retry
40001 from BEGIN and reconcile 08007 before retrying. Prefix replay executes up to `n(n+1)/2` statements before COMMIT.
Autocommit reads on a follower continue to return 57P03.

### 3.7 Forward RPC

Use a dedicated forward ingress with its own connection budget (3.10). Resolve its address by leader ID from the
test fixture or ODB-RAFT-11 peer configuration. The 57P03 hint continues to identify the Raft leader. Consensus
owns framing and the node handler executes locally. Authenticate the transport first and get each end's
`PeerIdentity`. Only a current member gets a slot and `Hello{node_id}`. The leader records `t_h` immediately
before sending Hello.

The follower verifies that the authenticated peer and Hello identify the intended leader before sending SQL.
Send a fixed header with version, body length and budgets, then one JSON body with request ID, origin ID and unit.
Check header length and budgets before allocating the body. Read and decode within `S'` as well as the stage
limits. Verify `origin_node_id` against the authenticated peer before dispatch. Accept the response only on that
authenticated connection with the matching version and request ID.

Hello and HelloAck negotiate SQL unit protocol version 2 before a unit can be sent. The frame header
stays at version 1 so the origin can read a legacy HelloAck. A missing unit version identifies a
legacy peer. A version mismatch is definite before dispatch. A v2 origin reports `0A000`, and a v2
leader answers an authenticated legacy Hello with `incompatible_version` and closes the connection.
Upgrade both forwarding peers to use implicit pipeline replay or COPY forwarding.

`Committed` carries the applied log ID, tx IDs and result. `Completed` carries a fenced result without a log entry.
`Rejected` carries a definite outcome, including 57P03 with a leader hint when known, 40001, 54000, SQL errors or
`XX000` for a committed no-op. `Unknown` maps to 08007. Once a Commit request write starts, a transport failure
defaults to 08007 unless the sender can prove the peer could not have received the complete request. A DryRun
transport failure is definite. Definite `NotLeader` and `Busy` can re-enter leader resolution within `R`.
Request IDs correlate traces.

### 3.8 Deadline and cancellation

The originating node sets monotonic deadlines at statement receipt `t0`.

- `D = t0 + OPENDB_WRITE_DEADLINE_MS` (default 10000) ends the wait for a client outcome.
- `S = D - min(2 s, OPENDB_WRITE_DEADLINE_MS / 4)` caps preparation and submission, including reservation, catch-up,
  execution, encoding, barrier and enqueue. It also bounds connection setup, Hello and request write on the follower.
- `R = min(S, t0 + OPENDB_NOT_LEADER_RETRY_MS)` bounds leader discovery/retry. Zero allows the initial attempt
  with a known leader and immediately returns 57P03 when no leader is known.

The follower sends its remaining `S,D` budgets after Hello, rounded down. The leader anchors both at `t_h` and
clamps them to its own configured maximum, with `S' <= D'`. Convert durations using a conservative lower bound
on the leader-to-follower monotonic clock rate (1 on the shared test clock). Because `t_h` precedes the follower's
measurement, the derived cutoffs cannot extend the originating deadlines on supported clocks, including on slow
transit. Production transport must establish the clock-rate bound before enabling this protocol. Expired budgets
stop work before execution. The originating node independently enforces `D`.

The lane has one active reservation and at most 16 FIFO waiters across producers. Excess requests receive Busy
(57P03). A pre-enqueue reservation or waiter expires at `S`. Only the current coordinator can enqueue and a
late worker result cannot reacquire a reservation. A cancelled worker still counts against the worker bound until it exits.

The enqueue adapter uses a deadline-first poll and checks time before polling the send. With the pinned Tokio
runtime a pending send can be cancelled before enqueue, and a successful send returns its response stream without
yielding again. The deadline is cooperative at this poll boundary. RaftCore can admit a queued entry after `S`
or `D`. A missing admission receipt gives no proof of non-admission. At `D`, return 08007 for any unresolved
possible enqueue while the node task observes the eventual result. Worker loops stop at their budget checks and
the coordinator discards a late worker result before handoff.

After enqueue, the reservation expires at enqueue time plus the receiving node's configured write deadline.
If still unresolved then, or if the response stream ends inconclusively, atomically mark the lane degraded before releasing
the reservation and fail existing waiters and new reservations with Busy (57P03). Keep at most one observer of
the original stream. Replication, apply and reads outside the lane continue. Reopen on a definitive pre-append
rejection or durable apply result, or after stopping and joining the old Raft core and recovering through §3.4.
An inconclusive stream requires core recovery. The next reservation uses the normal leader/base fence. Reconcile
the original outcome without re-enqueue. Its client deadline and 08007 handling stay as specified above.

### 3.9 Follower lag and leader promotion

After receiving authenticated `Committed` by `D`, wait for local publication through its log ID until `D`.
If still behind, return the leader's success and raise the session's `min_applied` to that committed ID. Later
operations that read local state wait for publication through that floor (57P03 at expiry). A local leader read takes its
ReadIndex barrier, waits for the later of the barrier and the session floor, then pins and refreshes the projection.
Writes likewise prepare only once their base includes the floor. Promotion cannot expose a stale local projection.

### 3.10 Production gate and resource bounds

Until ODB-RAFT-11, `OPENDB_FORWARD_WRITES=on` fails startup. Compile the fixture authenticator and ingress wiring
behind default-off `test-forward-auth`, enabled only in a separate test build. Block shipment if the feature is in the
resolved release build. Reject `OPENDB_TEST_FORWARD_WRITES=on` at startup in the release binary. In the fixture build that flag
opens the ingress with configured peer identities. Report test mode at startup and in health. With forwarding off,
open no forward socket. Retry unknown leadership until `R`, then return 57P03 with the latest leader hint.

| Stage | Separate bound |
|---|---|
| Accept and authenticate | 32 pending forward handshakes, 2 s each before closing. Replication uses its own ingress and budget |
| Framing and decode | 16 forward slots before Hello, then a maximum of 5 s for the header and frame read, 4 MiB cap before allocation, bounded JSON nesting and collections, and a separate bounded decode worker queue |
| SQL execution | One submission lane per node (§3.8), a bounded query worker and cancellation checkpoints. Apply the §3.5 memory budget to forward and replay execution, including dry runs |
| Response | Bounded encoding and deadline-bound write. Release socket/slot on failure. The node task still owns an unresolved proposal |

## 4. Deterministic build acceptance

Use manual elections, a controllable network, enqueue/apply/publication gates, a storage fault layer that loses
unsynced bytes, and a paused monotonic clock. Assert outcomes, publication and log/WAL contents.

| Area | Checks |
|---|---|
| Fences | Step down and regain leadership between prepare and enqueue. Append a foreign entry at the same gate. Partition the old leader, delete a key on its successor, then verify old-leader duplicate-key, zero-row and dry-run answers all yield 57P03 |
| Queue and clock | Fill the API queue, expire a pending send at `S` and prove the log stays unchanged. Pause RaftCore admission after enqueue, advance past `D` with the client connected, observe 08007, then release RaftCore and observe one effect. Separately disconnect after enqueue and verify one effect. Assert `S' <= S` and `D' <= D` across 500 ms transit and skewed virtual clocks. Exercise discarded entries, exhausted budgets, cooperative scan cutoff and zero leader-retry budget |
| Durability | Power-loss fault at every WAL/metadata/publication step, including after rename and before directory sync. Repeat during restart/reapply. Try truncated, full-length CRC-invalid and complete unsynced suffixes. Corruption within `W`, missing v2 fields or missing metadata with a nonempty WAL all fail without mutation. Readers see only published state and wait during recovery |
| Dispositions | Apply a bad base between valid groups, restart every replica and redeliver the rejected entry. Check identical WALs, recovered `Rejected`, and legacy v1 frames and metadata without `W` |
| Limits and IDs | Concurrent local/forwarded increments and gapless IDs. Test encoded single-entry frame at cap, cap plus one, oversized RETURNING/transaction/frame, and subsequent successful replication |
| Transactions | Follower BEGIN/UPDATE/SELECT/COMMIT, fixed transaction time, reordered unordered rows and sort ties, a real conflict and disjoint writes. Exercise failed-session state and second COMMIT after errors, including 08007 closure. Record 40001 rate and replay cost under contention |
| Promotion | Hold follower apply until its forward succeeds with leader RETURNING data and local WAL still behind. Elect that follower and issue its next read and write. Release apply and verify both observe the commit |
| Gate and isolation | Default opens no forward socket. Test hint on 57P03, production startup refusal, stalled handshakes, rejection of non-members, origin mismatch and wrong response peer. Saturate forward ingress, decode and query workers while replication proceeds |
| Replay isolation | Accept fixed-clock defaults and transactional read-your-writes. Submit `DO`, DDL and an insert with a sequence default or an effectful trigger. Expect 0A000, zero side effects and no proposal. Change a previously accepted default to an unsupported one before COMMIT and expect fenced 40001 |
| Feature and execution memory | Run the actual feature-off release binary with each enable flag and assert startup failure before socket bind. Verify fixture authentication in the separate feature-on build. Drive join and sort to cross the memory cap while the result fits 3 MiB, including during replay. Assert pre-allocation failure, fenced 54000, no proposal and continued replication |
| Store mutex and lane | Delay the new leader's blank apply until preparation enters its wait, then prove apply takes the store mutex and preparation resamples the published tuple. Fill the waiter cap, expire a waiter at `S` and discard a late worker result. Hold a queued proposal across `D` and its reservation expiry. Assert 08007, released reservations, Busy and continued apply/replication. Recover once by late apply and once by lost stream/core restart. Assert a fresh write can proceed and the original was never resubmitted |
| Retention and bounded decoding | Force snapshot and purge paths and verify the retained log is unchanged. Restart with a purge marker, a prefix gap or wrong full `last_applied` ID and assert failure before mutation. Inject overflowing or oversized frame lengths, counts and nested values within `W`, and oversized legacy lengths. Assert rejection before allocation from the bad field and no suffix read or mutation |
| ID overflow | Seed tails at the representable limits. Accept the last fitting range, then fail TX-ID overflow and timestamp-only overflow separately with fenced 22003 and unchanged log/WAL |

## 5. Build branch and compatibility

Build `feat/raft-forward-v2` from `main`, without force-pushing. Keep `feat/raft-forward-not-leader` as a
reference until v2 merges, then delete it. Carry the retry policy, one-entry command/legacy decoding and
bounded peer-frame helpers with their tests. Replace v1 record shipping, renumbering and per-record apply.
Declare the note and the consensus, WAL, SQL, common error and node paths in scope. Keep existing tools and dependencies.
This is a coordinated format upgrade. Keep all disposition history on every replica under §3.4. Mixed-version
clusters, snapshots and membership changes are outside scope, as are standalone writes and exactly-once retries across 08007.

## 6. Owner decisions

The production gate and bounded 57P03 retry are in §3.10. Follower transactions replay at COMMIT and return
40001 on conflict (§3.6). The new build branch and v1 branch retirement are in §5.

## 7. Review resolution

### Round 1

| Finding | Section | Resolution |
|---|---|---|
| P0 metadata ahead of WAL on restart | §3.4 S3–S5, R2–R3 | Discard and sync the suffix boundary, reapply with a new WAL sync, fsync metadata before rename and its directory before publication |
| P0 torn full-length frame | §3.4 R1–R2 | Truncate beyond verified `W` without decoding; preserve and fail on damage within it |
| P0 rejected entries invalidate restart | §3.4 S1–S2, R1 | Persist dispositions atomically, reconstruct from retained entries and use the stored disposition on redelivery |
| P0 stale negative SQL outcomes | §3.1–§3.2 | Pin the applied snapshot and confirm it with a fresh same-leader ReadIndex |
| P0 ambiguous admission timeout | §3.2, §3.8 | After possible enqueue, 08007 unless non-admission or the final result is proven |
| P1 visibility before durability | §3.4 S5, R3 | Publish one durable prefix and gate readers during recovery |
| P1 transaction lifecycle | §3.6 | Detach COMMIT buffer, report pgwire state and close on 08007 |
| P1 transaction compatibility | §3.6, §4 | Transaction-scoped clock, typed row comparison and contention measurements |
| P1 transaction reads | §3.6 | Forward transactional reads as dry runs including earlier tentative writes |
| P1 deadline propagation | §3.8 | Anchor and clamp remote budgets, stop execution cooperatively and distinguish enqueue from Raft admission |
| P1 response and prefix caps | §3.5 | Limit result, full envelopes and accumulated transaction input before submission |
| P1 authentication contract | §3.7 | Authenticate transport and intended leader, then bind the decoded origin and reply to that connection |
| P1 resource isolation | §3.10 | Bound handshakes, framing, decode, query workers and answer writes independently |
| P1 deterministic coverage | §4 | Specify queued admission, double crash, torn tail, rejected restart, partition, promotion and virtual-clock checks |
| P2 accepted points | §3.2, §3.5, §3.10 | Preserve atomic admission, frame cap, conservative 08007 and the ODB-RAFT-11 gate |

### Round 2

| Finding | Section | Resolution |
|---|---|---|
| P1 transaction compatibility | §3.6, §4 | Allow only isolated, supported operations and check their reachable effects before every replay |
| P1 authentication | §3.10, §4 | Compile fixture authentication only in the feature-enabled test build and test the shipped binary's startup gates |
| P1 resource isolation | §3.5, §3.10, §4 | Charge memory before allocation across each execution unit, including intermediate results |
| P1 deterministic coverage | §4 | Exercise each round-2 guard with controlled faults, inputs or clocks |
| P1 lock inversion | §3.1, §4 | Release the store mutex before waiting and resample log and publication together on wake |
| P1 log retention | §3.4, §5, §4 | Disable snapshot-driven purging, reject prefix purges and require unpurged history at startup |
| P1 indefinite lane occupation | §3.8, §4 | Bound reservations and waiter count, then degrade safely until completion or core recovery |
| P1 decoder allocation | §3.4 R1, §4 | Check lengths, counts and arithmetic before allocation and stream within validated bounds |
| P2 checked IDs | §3.3, §4 | Reject overflow with fenced 22003 before enqueue |
| P2 owner decisions | §5–§6 | Preserve the three accepted decisions |

## 8. ODB-RAFT-11i status (2026-12-21)

Lot 11i moves the forwarding transport into all builds over mutually
authenticated TLS 1.3 with ALPN `opendb-forward/1` (`PeerChannel::Forward`),
leaving only the plaintext claim-trusting fixture authenticator (`ForwardServer`,
`forward_unit`, `forward_unit_until`) behind `test-forward-auth`:

- **Transport & auth**: `TlsForwardServer` accepts TLS only, enforces Rule T-4
  (`Hello.node_id` and `origin_node_id` equal the verified leaf identity),
  releases the slot and closes silently on foreign origin in shipping builds
  (keeping `57P03` in fixture builds), checks `peer_fleet_enforced()`,
  leadership, effective membership, per-stream expiry/generation (§12.1), and
  monotonic clock suspend both at `Hello` and again immediately before
  dispatch.
- **Clock contract**: `MonotonicClock`, `ClockRateBound::FORWARD_RATE_BOUND`
  (`r = 0.999`, OQ-11 owner decision 2026-12-21, scaled once after `HelloAck`
  rounding down, zero rejected), `SuspendGuard` backed on Linux by
  `CLOCK_BOOTTIME - CLOCK_MONOTONIC` via `libc::clock_gettime` (10 ms
  tolerance, fail closed on clock-read error), `ForwardBudgetsAnchor`
  (anchored at `t_h` before `HelloAck`), and `ForwardSubmissionGuard` checked
  through the final poll of `submit_expect` before enqueue. Non-Linux targets
  refuse production forwarding (fail closed).
- **Failure semantics**: pre-write failures map to `NotSent`; version mismatch
  maps to `0A000`; any failure or timeout during unit write including `flush()`
  maps to `AfterSend` (`08007` on `Commit`, no replay; definite on `DryRun`).
- **Startup gate**: `OPENDB_FORWARD_WRITES=on` remains refused in shipping
  builds until lot 11k, which owns empirical Kubernetes lab evidence for the
  OQ-11 clock contract (`UNVERIFIED-8`) and the §4 SQL/pgwire matrix over the
  production TLS path (review P1-5).
