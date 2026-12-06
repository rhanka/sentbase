# Lot 1.0 — step 0 assumptions

Design `DESIGN-LOT-1.0.r2.md` §13 lists assumptions the builder confirms before building on them. Each
row records what was observed, where, and what remains unverified. A failed assumption goes back to the
design author; nothing here is worked around silently.

Method: the pinned `postgres:16-alpine` digest from `tools/cnpg-lab/versions.json`
(`sha256:9d9e487c1bd6413c52ccb3c02f46c8e37fa1e1d1a32a84519eb4e68d0ad1da30`) run as a disposable local
container with a throwaway volume, one data directory, and the spool as a sibling of `PGDATA`. No cluster
was contacted; no command in this file touches a real target.

| # | Assumption | Result | Evidence |
|---|---|---|---|
| A1 | Which of `su-exec` / `gosu` the pinned image ships | Both, at `/usr/local/bin/su-exec` and `/usr/local/bin/gosu` | `command -v su-exec gosu` in the container |
| A2 | The image's default exec uid | `0` (`root`); `docker exec -u postgres` reports `70` | `id -u` with and without `-u postgres` |
| A3 | busybox has `cmp` and accepts `sync FILE` | BusyBox v1.37.0; `sync [-df] [FILE]...` accepted, `cmp -s` works | `busybox`, `sync --help`, then the archive_command sequences below |
| A4 | `mv` inside the spool is atomic | Same filesystem (both paths under the mounted volume); `mv` of a dot-prefixed temporary to its final name leaves no intermediate state | archive_command probe, cases 1–3 |
| A5 | `archive_command` is idempotent and refuses a same-name different-content file | First run copies and exits 0; rerun with identical content exits 0; same name with different content exits 1 and leaves the spooled bytes untouched; a missing spool directory exits 1 | Three `sh` sequences rendering the design's `archive_command` verbatim |
| A6 | `pg_basebackup -D - -Ft -X none --manifest-checksums=SHA256` through `docker exec` without a TTY | Exit 0; stdout is one tar (24 204 800 bytes for the empty cluster); `backup_label` is the first entry, `backup_manifest` the last; NOTICE `all required WAL segments have been archived` | `pg_basebackup … > base.tar`, then `tar -tf` |
| A7 | `backup_manifest` `WAL-Ranges[0]` gives the start and end LSN | `{ "Timeline": 1, "Start-LSN": "0/3000028", "End-LSN": "0/3000100" }` | `tar -xOf base.tar backup_manifest` |
| A8 | `backup_label` carries no stop position | It holds `START WAL LOCATION`, `CHECKPOINT LOCATION`, `BACKUP METHOD`, `BACKUP FROM`, `START TIME`, `LABEL`, `START TIMELINE` — no stop LSN, no stop time | `cat restored/backup_label` |
| A9 | The command returns only after the last segment reached the spool, and a `.backup` file is spooled | Three segments (`…0001`, `…0002`, `…0003`) and `000000010000000000000003.00000028.backup` (334 bytes) in the spool at exit | `ls -l` on the spool after `pg_basebackup` |
| A10 | `pg_verifybackup -n` accepts the extracted directory | `backup successfully verified`, exit 0 | `tar -xf` into an empty directory, then `pg_verifybackup -n` |
| A11 | `system_identifier` and `timeline_id` sources for the fence | `pg_control_system()` returns `system_identifier`; `pg_control_checkpoint()` returns `timeline_id`. `pg_control_checkpoint()` has **no** `system_identifier` column — the fence reads both functions | `psql` on both functions |
| A12 | Default `wal_segment_size` | `16MB`, so 256 segments per 4 GiB log file and 4 segments per log file per timeline directory | `SHOW wal_segment_size` |
| A13 | `pg_basebackup -U <role>` needs a `REPLICATION` role, not the owner role | A dedicated `CREATE ROLE … LOGIN REPLICATION` works; the archive role is not reused | role creation before the backup |

## Still unverified

These were not exercised here; the design keeps them as explicit unknowns and the builder does not assume
an answer.

| # | Item | Why it is open | Where it lands |
|---|---|---|---|
| U1 | Recovery behaviour: pause at target, `pg_wal_replay_resume()` promotes, "recovery ended before configured recovery target" is restartable, and the source of the last replayed commit for `latest` | Requires a full restore cycle, which is lot 6 / scenario S1 and S11; the lab must produce it | `restore` (§7), scenarios S1, S3, S11 |
| U2 | `s5cmd pipe`, `cat`, `ls --json`, `rm` against VersityGW v1.11.0, including session-token credentials | Requires the lab's S3 endpoints, which are lot 7 | `replicate`, `archive`, `verify --deep`; scenarios S5, S15 |
| U3 | VersityGW separate accounts with put/list, get/list and delete rights; versioning or object lock | Lab-only pin; the design already flags versioning and object lock as a lot 0.2 provider probe | S13, R4 |
| U4 | A long-lived `psql` session through `exec -i` holds an advisory lock and reports its own end | Requires the session lock path of `archive run`, which is lot 4 | `archive run`, S13 |
| U5 | Whether `pg_last_xact_replay_timestamp()` keeps its value after promotion | Observable only after a real `latest` restore | `restore` step 5, with the server-log fallback |
| U6 | Whether an API server or load-balancer stream limit interrupts a large `kubectl exec` transfer | Owner question 1(a); needs a real cluster, which this branch never touches | R3 at stage B |
| U7 | Runner image inventory: which tenant image already carries Node ≥ 22.15.0, `s5cmd` and `kubectl` | An input from lot 0.2's inventory | `doctor` requirement, runbook |
| U8 | The volume layout of poc-ca tenants (`PGDATA` a subdirectory of the mount, or the mount itself) | Tenant inventory, lot 0.2 | Runbook, both spool layouts of §3.2 |

## Notes for the design author

- A11 is the only place where the design's wording is incomplete rather than wrong: §3.6 says `init`
  reads `pg_control_system()` **and** `pg_control_checkpoint()`, which is exactly what the functions
  offered; no change is requested.
- A9 confirms the design's decision to handle `.backup` files: they are produced by every base backup and
  would otherwise accumulate in the spool.
