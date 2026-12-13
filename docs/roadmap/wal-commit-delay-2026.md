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
`/ready` returns 503 with `walHealthy: false` reported by `/status`. Every
append reads the `.recovery-required` fence before it modifies the WAL, so a
fenced WAL never grows, whether the fence came from this process or a
previous one. The writer then truncates and synchronizes the failed tail.
When that cleanup fails, it persists the fence with the last durable byte
offset, and reopening the WAL requires offline recovery. When the fence
write fails as well, a restart could replay complete frames for records the
caller was told had failed, so the writer stops the process instead of
returning that error: the caller observes a dropped connection, which a
restart cannot contradict. A recovery-intent record written before every
append would avoid that stop, but it adds one durable write to every commit,
the cost this branch reduces, and it still needs the same last resort when
the intent write itself fails.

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
