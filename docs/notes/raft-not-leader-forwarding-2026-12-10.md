# Forward or retry on NotLeader (ODB-RAFT-08)

## Context

A client write that reached a follower failed immediately with
`OpenDbError::NotLeader`, mapped to SQLSTATE 57P03 at the pgwire layer. The
client had to discover the leader and reconnect, even when the follower
already knew the leader address, and even when a leader was about to be
elected a few milliseconds later.

Updated after review round 1 (ChatGPT). The round changed the security
posture, the atomicity unit, and the bounds; the sections below describe the
current state.

## Design

Forwarding and retry live at the consensus boundary, in `RootRange::submit`,
so every write path that goes through consensus (SQL autocommit and
transaction COMMIT via the commit worker, metadata commands via
`submit_renumbered`, and direct `RootRange::submit` callers) gets the same
behavior. The node layer only supplies configuration and drops its upfront
write-side leadership gate; reads keep that gate unchanged.

### Forwarding is off by default (security gate)

The peer transport carries no authentication yet (ODB-RAFT-11), while a
forwarded write asks the leader to apply a durable client mutation. So
forwarding is off unless the operator sets `OPENDB_FORWARD_WRITES=on` *and*
attests with `OPENDB_PEER_NETWORK_AUTHENTICATED=on` that the peer network
authenticates nodes. The node refuses to start when forwarding is on without
that attestation, with an error naming both settings. The leader-side handler
also rejects forwarded writes while disabled, independently of what a peer
claims. With forwarding off, a follower behaves as in the unknown-leader case
below: bounded retry until the deadline, then `NotLeader` (57P03) with the
leader hint.

### Leader known and forwarding enabled: forward the whole transaction once

When the local `client_write` answers with a leader hint, the whole
transaction — every record, in one request — is forwarded once to the leader
over the existing peer RPC connection (same length-framed JSON protocol,
`ClientWrite` request/response variants). Prepared records are never trusted
as-is: the leader prepares the batch against its own state before proposing
anything.

On the leader, in order:

1. The admission bound is checked (see Bounds).
2. Leadership is checked before any validation: a former leader answers
   `NotLeader` with the current hint, never a stale semantic error.
3. The shared `openraft_submit_lock` is taken with a bounded wait. It is the
   same lock local writes take, so forwarded and local writes serialize
   identically.
4. Under the lock, leadership is fenced again, transaction ids are allocated
   from the leader WAL tail (a lagging follower's ids may already be
   consumed there), and the whole batch is validated against the leader's
   committed snapshot, record by record on one candidate snapshot.
5. Leadership is fenced once more, unchanged since admission, and only then
   is the batch proposed as one atomic log entry (`RootRangeCommand`
   carries the whole transaction; the historical single-record encoding
   still decodes).

Any failure before the proposal means no record of the transaction is
durable. The follower returns the leader's definite outcome to its client:
the new WAL byte length, or a `NotLeader` / `InvalidInput` / `Storage`
error. Admission rejection and forwarding-disabled are definite
not-applied outcomes and map back to `NotLeader` with the hint (57P03), so
the client may retry.

The same whole-transaction rule applies to local leader writes, because
`RootRange::submit_batch`/`submit_records` propose one batch command, and
the commit worker submits each request (one transaction) as one batch. A
transaction therefore never reports an error after a partial commit: either
its single entry commits with every record, or it fails as a whole before
any record is durable. The one remaining ambiguity is the pre-existing
unknown-outcome case (see No double forward), where the whole entry may
still commit after an error was reported; it can never commit partially.

### Fence admission on the local submit path

Leadership is captured as a fence (leader id + term) before semantic
validation and re-checked under `openraft_submit_lock` before proposing. If
leadership moved in between, the batch is validated again under the new
fence. A record that failed validation while the node was a follower is
therefore never proposed as leader on the stale result.

### Leader unknown or forwarding off: bounded retry

The local attempt is retried with exponential backoff (10 ms base, doubling,
capped at 250 ms) until the deadline configured by
`OPENDB_NOT_LEADER_RETRY_MS` (milliseconds, default 2000, 0 disables the
wait). The deadline starts at submit entry, so submit-lock acquisition,
validation, revalidation after a fence change, and each non-leader
`client_write` attempt all count toward it, not only the sleeps. A
non-leader attempt that overruns the remaining time is reported as an
unknown outcome and is not retried. A leader proposal already admitted
under a valid fence is not cut off by the deadline; it is no longer retry
waiting. After the deadline the write fails with `NotLeader` and the last
known hint, which pgwire maps to 57P03.

### Bounds

- Every forward stage is time-bounded: connect, request write, and response
  wait each have a timeout, so a stalled leader connection cannot block the
  forwarding node's write sequencer forever. The peer handler likewise
  bounds its request read and response write.
- Forwarded writes in flight on the leader are bounded (64 concurrent by
  default). Beyond the bound, a forward is rejected at once with the
  definite not-applied outcome above instead of queueing. Peer RPC handler
  tasks are also bounded (256 connections); connections beyond that are
  dropped and raft replication retries on its own schedule. On the
  follower, forwards already serialize on the submit lock, so at most one
  is in flight per node.

### No double forward

A forwarded write is never sent twice:

- `SingleForwardGuard` allows one forward per write at the submit layer.
- The leader never re-forwards. If the target is no longer the leader, it
  returns its definite `NotLeader` outcome and the forwarding follower
  returns it instead of forwarding again.
- If the forward fails after connecting (write error, lost response,
  timeout, unexpected frame), the outcome is unknown — the leader may have
  applied the write. The follower returns a `Storage` error stating the
  outcome is unknown and does not retry. The client must reconcile (for
  example by reading back) before resubmitting.
- A connect failure is different: nothing was sent, so the outcome is
  definite (not applied) and the follower returns `NotLeader` with its
  hint.

### Validation authority

On the leader, the whole batch is re-validated against its own committed
snapshot under the submit lock, and that result decides. On a follower, a
local validation failure does not block the attempt, because the follower
stream may lag the leader. At the node layer, a table missing from the
follower projection (`NotFound` during preparation) is reported as
`NotLeader` with the hint, not as an authoritative error. On a node that
becomes leader mid-retry, the fence forces re-validation, so validation is
authoritative exactly when the proposal happens.

### Commit worker routing

The commit worker keeps its coalesced direct-WAL path for the local
standalone/leader modes. For OpenRaft-backed and local-follower ranges it
submits each request through `RootRange::submit_records` as one atomic
batch, so the forwarding, fence, and retry rules above apply to SQL writes
as one unit per transaction.

## Configuration

- `OPENDB_NOT_LEADER_RETRY_MS`: deadline in milliseconds for the not-leader
  retry loop. Default 2000.
- `OPENDB_FORWARD_WRITES` (`on`/`off`, default off): enable forwarding
  follower writes to the leader. Requires an authenticated peer network.
- `OPENDB_PEER_NETWORK_AUTHENTICATED` (`on`/`off`, default off): operator
  attestation that the peer network authenticates nodes. Startup fails
  when forwarding is on and this is off.

## Known limits

- SQL statement preparation still runs on the follower projection to
  produce the transaction's mutations; only the records cross the peer RPC,
  because the parsed `Statement` is not serializable and the peer server
  lives below the SQL layer. State-dependent preparation on a lagging
  follower can therefore still fail or materialize from stale rows before
  forwarding. The mitigations in this round: a missing table reports
  `NotLeader` instead of a stale `NotFound`, and the leader re-validates
  the whole batch against its own state and allocates ids. Forwarding the
  SQL text itself and preparing it on the leader remains future work.
- Peer authentication itself (ODB-RAFT-11) is not implemented. Until it
  lands, forwarding depends on the operator attestation above and should
  stay off outside authenticated peer networks.
- Exactly-once delivery is not claimed: the unknown-outcome case still
  requires client reconciliation.
- The `ClientWrite` peer frame now carries a record list instead of one
  command, so forwarding between mixed old/new binaries in one cluster
  does not decode; deploy this change to every node together (raft log
  entries themselves stay backward compatible).
- Bootstrap (`ensure_bootstrapped`) is unchanged: it still submits locally
  and relies on the existing retry loop in the node binary.
- Reads are unchanged: they still require local leadership and fail with
  `NotLeader` on followers.

## Tests

- Unit tests for the retry policy, the single-forward guard, on/off gate
  parsing, the forward admission bound, and the leadership fence decision
  (`not_leader_retry`).
- Fake-leader tests for the forward function: unknown outcome after a sent
  request is an error with exactly one connection; connect failure returns
  the `NotLeader` hint; a definite `NotLeader` from the target is returned
  without a second forward; a stalled leader is bounded by the response
  timeout (`raft.rs`).
- Handler tests without an election: forwarding disabled is rejected, a
  full admission bound is rejected, and leadership is checked before
  validation (`raft.rs`).
- In-process two-node tests on retained listeners, waiting on observable
  state with generous bounds (`root_range.rs`): follower submit forwards
  exactly once and reads back from the leader; forwarding disabled retries
  to the deadline then returns the hint; the submit-lock wait counts
  toward the deadline; a forwarded batch with an invalid second record
  lands nothing while a valid batch with stale ids lands with
  leader-allocated ids; concurrent forwarded writers land exactly once.
- Unknown-leader deadline test at the `RootRange` boundary, a
  legacy single-record command decoding test, and a commit-worker test
  that a follower batch fails as one unit.
- Node layer: SQL `INSERT` through a follower database reads back from the
  leader; an insert into a table unknown on the follower returns the
  `NotLeader` hint (`database.rs`); forward-gate config parsing and the
  startup refusal without peer authentication are pinned (`config.rs`).
