# Forward or retry on NotLeader (ODB-RAFT-08)

## Context

A client write that reached a follower failed immediately with
`OpenDbError::NotLeader`, mapped to SQLSTATE 57P03 at the pgwire layer. The
client had to discover the leader and reconnect, even when the follower
already knew the leader address, and even when a leader was about to be
elected a few milliseconds later.

## Design

Forwarding and retry live at the consensus boundary, in `RootRange::submit`,
so every write path that goes through consensus (SQL autocommit and
transaction COMMIT via the commit worker, metadata commands via
`submit_renumbered`, and direct `RootRange::submit` callers) gets the same
behavior. The node layer only supplies configuration and drops its upfront
write-side leadership gate; reads keep that gate unchanged.

### Leader known: forward once

When the local `client_write` answers with a leader hint, the write is
forwarded once to the leader over the existing peer RPC connection (same
length-framed JSON protocol, new `ClientWrite` request/response variants).
The leader validates the record against its own committed stream, proposes
it through its local `client_write`, and replies with the definite outcome:
the new WAL byte length, or a `NotLeader` / `InvalidInput` / `Storage`
error. The follower returns that result to its client.

### Leader unknown: bounded retry

When no leader is known (an election is in progress), the local attempt is
retried with exponential backoff (10 ms base, doubling, capped at 250 ms)
until the deadline configured by `OPENDB_NOT_LEADER_RETRY_MS` (milliseconds,
default 2000, 0 disables the wait). Nothing was proposed anywhere during
these attempts, so retrying is safe. After the deadline the write fails
with `NotLeader` and the last known hint (usually none), which pgwire still
maps to 57P03.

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

On the leader, semantic validation runs before proposal as before. On a
follower, a local validation failure does not block forwarding, because the
follower stream may lag the leader; the leader validates again and its
result decides. On a node that becomes leader mid-retry, validation becomes
authoritative again.

### Commit worker routing

The commit worker keeps its coalesced direct-WAL path for the local
standalone/leader modes. For OpenRaft-backed and local-follower ranges it
now submits each record through `RootRange::submit`, record by record, so
the forwarding and retry rules above apply to SQL writes. A failure
mid-batch leaves earlier records applied; there is no cross-node batch
atomicity (same as `submit_batch` on the OpenRaft path before this change).

## Configuration

`OPENDB_NOT_LEADER_RETRY_MS` (node config and consensus default): deadline
in milliseconds for the unknown-leader retry loop. Default 2000.

## Known limits

- A forwarded record carries the transaction id assigned by the forwarding
  node from its WAL tail. If the follower lags the leader, the leader's
  strictly-increasing check rejects the record with `InvalidInput` instead
  of applying it out of order.
- Statement preparation still runs on the follower projection. If the table
  or row state the statement needs has not replicated to the follower yet,
  preparation fails locally before any forwarding happens.
- Bootstrap (`ensure_bootstrapped`) is unchanged: it still submits locally
  and relies on the existing retry loop in the node binary.
- Reads are unchanged: they still require local leadership and fail with
  `NotLeader` on followers.

## Tests

- Unit tests for the retry policy (backoff growth, cap, deadline) and the
  single-forward guard (`not_leader_retry`).
- Fake-leader tests for the forward function: unknown outcome after a sent
  request is an error with exactly one connection; connect failure returns
  the `NotLeader` hint; a definite `NotLeader` from the target is returned
  without a second forward (`raft.rs`).
- In-process two-node tests: a `RootRange::submit` through the follower
  lands exactly once on the leader and reads back from the leader replay
  (`root_range.rs`), and a SQL `INSERT` through a follower database reads
  back from the leader database (`database.rs`).
- Unknown-leader deadline test: a follower with no leader hint waits out
  the configured deadline, then returns `NotLeader` (`root_range.rs`), plus
  config parsing tests for `OPENDB_NOT_LEADER_RETRY_MS` (`config.rs`).
