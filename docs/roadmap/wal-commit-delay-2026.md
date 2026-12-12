# WAL commit delay (ODB-WAL-14)

`OPENDB_WAL_COMMIT_DELAY_MICROS` accepts an integer from 0 to 1000 µs.
The default is **0 µs**, which skips the wait. OpenRaft nodes require
zero and reject a nonzero setting at startup.

The standalone WAL writer can wait one configured window after receiving
the first append. It then takes up to 64 requests from the queued backlog
in FIFO order and syncs them together. A caller's pre-batched append stays
intact. Arrivals during the drain cannot extend that round. Timer
granularity and task scheduling can extend elapsed time beyond the
configured window.

An error writing or synchronizing a batch fences the WAL. Pending and later
append requests fail, replay can see only the last durable prefix, and
`/ready` returns 503 with `walHealthy: false` reported by `/status`. The
writer attempts to truncate and synchronize the failed tail. If cleanup
fails, it attempts to persist a `.recovery-required` fence beside the WAL
with the last durable byte offset. Reopening a fenced WAL requires
offline recovery. If the filesystem also cannot persist the fence, use
the logged failure to identify a WAL that needs inspection before restart.

## When the delay can help

The benefit requires separate batches to reach the WAL writer concurrently.
Standalone SQL serializes submissions, including transaction-ID allocation,
so enabling this delay there adds latency without grouping batches from
different clients. The follow-up work is ODB-TXN-05 (parse and prepare
outside the lock) and ODB-RAFT-10 (group commit with Raft fsync).

A future benchmark can sweep 0, 25, 50, 100, 250, 500 and 1000 µs at client
concurrency 4, 8, 16 and 32 once the corresponding path can send concurrent
batches. Measure batch size, fsync count, throughput and latency relative
to zero delay.
