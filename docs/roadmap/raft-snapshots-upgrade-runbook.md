# Raft Snapshots — Upgrade Runbook

Companion to `docs/specs/2026-12-16-raft-snapshots-design.md` (r5c),
§9 "Compatibility and upgrade" and §12 lot 09f. Covers the two-phase
enablement procedure, status checks, the no-force rule for unreachable
voters, and latch backup/reset.

## 1. Before you start

- **Back up every voter's data directory** before enabling snapshots.
  Downgrade is a one-way door once a node selects its first snapshot
  (and, strictly, once it rewrites `raft-state.json` as v3): a v2 binary
  rejects the v3 state file at startup. On binaries that store hard
  state in the `raft-hard-state.json` sidecar, the first `save_vote` or
  `save_committed` after v3 marks `raft-state.json` as v4, so a
  v3-capable binary without sidecar support also rejects v4 at startup,
  closing downgrade to the previous binary too. Rolling back the binary
  after enablement requires restoring the backup or a full re-sync from
  a still-unpurged peer (§9.1).
- Confirm every voter runs the new binary before flipping any switch.
  A pre-09f binary does not know the `SnapshotCapability` RPC method;
  its frame decode fails and the connection closes with no response.
  The prober treats any non-response as "unknown" — never as confirmed
  capable — so finalization simply cannot complete while an old binary
  is still a voter (§9.2, Advertisement).
- Ensure free disk space on the data-dir volume stays above
  `OPENDB_RAFT_SNAPSHOT_MIN_FREE_BYTES` (default 1 GiB) on every voter.
  Both the Case 3 build preflight and the binary snapshot receiver
  measure available free space on the data-dir filesystem (`statvfs`)
  and refuse non-fatally when available free space is below the floor
  (on receive, also accounting for the incoming snapshot's declared
  size). Refusals leave Raft apply healthy and are recorded in
  `snapshot.lastError` (and increment `snapshot.buildFailures` on build)
  (§6.3, §10.1, §12 09f-2).
- Optional threshold tuning knobs (validated before bind, §10.1):
  `OPENDB_RAFT_SNAPSHOT_LOG_THRESHOLD` (default `5000`, `LogsSinceLast`),
  `OPENDB_RAFT_SNAPSHOT_BYTE_THRESHOLD` (default `256MiB`, `0` disables
  byte watchdog requests only), `OPENDB_RAFT_SNAPSHOT_MAX_BYTES`
  (default `0` unlimited), `OPENDB_RAFT_SNAPSHOT_KEEP_LOGS` (default
  `1000`), `OPENDB_RAFT_SNAPSHOT_CHUNK_BYTES` (default `1MiB`), and
  `OPENDB_RAFT_SNAPSHOT_TRANSFER_TIMEOUT_SECS` (default `300`).

## 2. Phase 1 — binary upgrade (build switch off)

1. Upgrade every voter to the new binary with `OPENDB_RAFT_SNAPSHOTS=off`
   (and `OPENDB_TEST_RAFT_SNAPSHOTS=off`). The cluster runs exactly as
   before: the receiver answers the JSON `InstallSnapshot` arm with
   today's vote-observation-plus-`Fatal` refusal verbatim, and no binary
   snapshot dispatch is served.
2. The merged 09c writes v3 lazily (only when a snapshot is first
   selected), so a binary rollback during phase 1 still works.
3. Verify each node's `/status` reports `snapshotCluster.finalized:
   false` and `snapshotCluster.buildActive: false`.

## 3. Phase 2 — operator arm and finalization

1. Flip `OPENDB_TEST_RAFT_SNAPSHOTS=on` on all voters (rolling restart).
   In a fixture build this grants permission (receiver + install +
   startup) without enabling local builds. In a shipping build this
   switch is refused at startup until ODB-RAFT-11 (§10.1,
   `validate_snapshot_gates()`).
2. Flip `OPENDB_RAFT_SNAPSHOTS=on` on all voters (rolling restart). This
   is the *operator arm* for D-9 — it configures `LogsSinceLast(N)` and
   the §6.1 byte watchdog, but no voter builds or sends until the
   cluster is *finalized*.
3. The D-9 prober on each voter probes every other voter's
   `SnapshotCapability` advertisement. Finalization requires a fresh
   explicit `1` (`snapshot_receive_version == 1`) from **every** voter
   in the same non-empty effective membership. Self confirms locally via
   `snapshots_permitted()`.
4. Once every voter is confirmed, each node persists
   `snapshot-cluster-version.json` beside `raft-state.json` (via
   `.tmp`, `sync_all`, rename, directory sync) recording
   `{finalized: true, receive_version: 1, membership_log_id,
   confirmed_voters, revoked_voters}`.
5. Verify on every node's `/status`:
   - `snapshotCluster.finalized: true`
   - `snapshotCluster.confirmedVoters` lists every voter
   - `snapshotCluster.buildActive: true`
   - `snapshotCluster.buildInactiveReason: null`
   - `snapshotCluster.latchError: null`

## 4. Status checks (ongoing)

Watch these `/status` fields on every voter:

| Field | Meaning | Action when wrong |
|---|---|---|
| `snapshotCluster.finalized` | D-9 latch persisted | `false` after phase 2: check every voter advertises `1`; check `latchError` |
| `snapshotCluster.buildActive` | §10.1 effective predicate | `false`: read `buildInactiveReason` |
| `snapshotCluster.buildInactiveReason` | Why builds are paused | `gate-not-permitted` / `build-switch-off`: flip the switch; `awaiting-voter-confirmation` / `membership-unconfirmed`: a voter is not confirmed; `incapable-voter-detected`: a peer sent the explicit pre-lot JSON refusal (D-3) — upgrade that peer |
| `snapshotCluster.latchError` | Latch write fault (distinct from `snapshot.lastError`) | Non-null: disk fault on the latch path; the prober backs off exponentially; fix the disk, the next successful write clears it |
| `snapshotCluster.peers[].state` | Per-peer probe state | `not-capable`: peer advertises `0`; `unknown`: no fresh reply; `incapable-flagged`: D-3 flag set |
| `snapshot.lastLogId` / `snapshot.purgedLogId` | Selected snapshot and purge point formatted as `"<term>:<node>:<index>"` (or `null`) | Verify both advance across snapshot cycles |
| `snapshot.builtDurationMs` | Duration of the last locally built snapshot in milliseconds (or `null`) | Spikes indicate slow encode or disk contention |
| `snapshot.sendingTo` / `snapshot.receivingFrom` | Active outgoing transfers (`[{ peerId, bytesDone, bytesTotal }]`) and incoming transfer (`{ peerId, bytesDone, bytesTotal }` or `null`) | Non-empty/non-null while transfers are in flight |
| `snapshot.lastError` | Last build/receive/rotation failure | Non-null: see `snapshot.buildFailures` / `snapshot.rotationFailures` counters |
| `snapshot.buildFailures` | Cumulative build failure count | Growing: check `snapshot.lastError`; the watchdog re-arms one threshold past each failure point (§6.1) |
| `snapshot.walSuffixBytes` | WAL bytes since the selected snapshot | Growing without bound: builds are not keeping up; check `buildActive` |

Perf counters (`raft.snapshot.*`) and tracing events (`raft.snapshot
cluster build eligible`, `raft.snapshot cluster finalized: latch
persisted`, `raft.snapshot cluster latch write failed`) provide the
field-diagnosis surface for "why did builds stop/start" (§10.3).

## 5. The no-force rule for unreachable voters

**Never force a snapshot build or purge to work around an unreachable or
unconfirmed voter.** The §10.1 effective predicate has no override:

- A voter that does not answer `SnapshotCapability` (old binary,
  partitioned, restarting) is "unknown" — finalization cannot complete
  and builds stay inactive on every node. This is fail-closed by design:
  absence of evidence is never evidence of capability (§9.2).
- A voter that explicitly advertises `0` blocks finalization; a `0` from
  an already-confirmed voter revokes it and pauses builds immediately.
- The only escape is to restore the voter's capability (upgrade it,
  unpartition it, restart it) — never to bypass the gate.

Forcing a build while a pre-lot follower still needs entries is the
availability trap §9.2 warns about: the leader purges entries the
follower cannot install (it refuses with `Fatal`), replication to it
stalls, and it can only recover by upgrading. No data loss, but the
cluster loses a voter until then.

## 6. Latch backup and reset

- **Backup.** `snapshot-cluster-version.json` is small and lives beside
  `raft-state.json` in the data directory. Include it in the phase-0
  backup (§1). It is validated at the very top of `open_with_policy`,
  before WAL truncation or state writes: an unreadable or invalid latch
  aborts startup. Only *absence* means unfinalized (§9.3).
- **Reset (deliberate re-finalization).** To force a cluster to
  re-derive finalization (for example after a membership change that
  left stale confirmations):
  1. Stop the node.
  2. Delete `snapshot-cluster-version.json` from its data directory.
     (Do not leave a `snapshot-cluster-version.json.tmp` behind; the
     prober unlinks a stray temp file once after startup validation, but
     removing both is cleaner.)
  3. Restart. The node starts unfinalized (`buildActive: false`); the
     prober re-probes every voter and writes a fresh latch before the
     node's first build. Builds stay inactive until the fresh latch
     lands (§9.2, Activation).
- **Never hand-edit the latch.** Strict decoding
  (`#[serde(deny_unknown_fields)]`), `finalized == true`,
  `receive_version == 1`, a valid membership log ID, non-empty
  `confirmed_voters` and `revoked_voters ⊆ confirmed_voters` are all
  enforced at startup; a hand-edited file that violates any rule aborts
  startup.

## 7. Rolling restart and leader change

- A restarted node loads its own latch at startup; a leader change uses
  the successor's own latch. Neither depends on the previous leader's
  state (§9.2, Finalization latch).
- If a node restarts without its latch (deleted or lost), it re-derives
  finalization through the prober before its first build — builds stay
  inactive until the fresh latch is persisted.
- Learners do not count toward the finalization gate. Require a fresh
  `1` before sending them snapshots or promoting them to voters (§8.4,
  §9.2).

## 8. Peer-mTLS production path (ODB-RAFT-11h, 2026-12-19)

Lot 11h adds the §11.1 production path of
`docs/specs/2026-12-19-raft-peer-mtls-design.md`. The fixture path
(`OPENDB_TEST_RAFT_SNAPSHOTS=on` in a `test-forward-auth` build) is
unchanged; this section covers only the production path, which stays
closed in shipping binaries until lot 11k.

- **Arm vs permission.** `OPENDB_RAFT_SNAPSHOTS=on` arms the build
  (`build_armed`) independently of permission. An armed node runs with
  `LogsSinceLast(N)` and its byte threshold whether or not it is permitted
  yet; permission comes at runtime from `peer_auth_enforced()` once the
  peer-mTLS cutover completes (§10.5). The shipping binary still refuses
  the switch before bind.
- **Builds require the fleet.** New builds and sends need production
  permission, D-9 finalization, and `peer_fleet_enforced()`. A fleet
  suspension pauses new builds; resumption reconstructs pending log and
  byte work and wakes the forwarder. The status surface reports
  `fleet-not-confirmed` as the inactive reason while the fleet term is the
  blocker.
- **Evidence binding.** `snapshot-cluster-version.json` records
  `confirmation_provenance: {kind: "peer-mtls", enforcement_epoch}` when
  written under peer-mTLS enforcement. At startup the record counts only if
  its epoch equals the current enforcement epoch; a legacy record, a
  fixture record, or one that survived a stopped reset takes the initial
  path — every remote voter must answer `1` on an authorized TLS stream in
  the current membership before the latch finalizes again. Revocations from
  a non-counting record are preserved apart until fresh positives clear
  them. Unknown provenance kinds are refused at decode.
- **Paired restore (OQ-12).** A full backup restores both the peer-TLS
  latch and the snapshot latch with matching epochs, so the epoch check
  does not detect a paired restore. Before readmitting an ambiguously
  restored directory, invalidate both records and requalify the node.
- **Receive path.** Snapshot receive and capability `1` require an
  authorized TLS stream under production permission; a permitted node
  answers capability `0` on a stream that could not carry a snapshot to it.
  Plaintext binary snapshot dispatch is fixture-only.
