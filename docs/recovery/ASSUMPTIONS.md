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

## Verified by the stage-B lab (lot 6)

Disposable Docker lab: `postgres:16-alpine` and VersityGW at the digests in each receipt's
`imageDigests` — lab-only images. All 14 functional scenarios pass (S1–S9, S11–S15; `R1-summary.json`,
`passed` lists all 14, `failed` empty) and the timed drill S10 passes (`R2-drill.json`, `verdict: pass`).
Receipt copies are read-only in `.h2a/evidence/` (`S1.json`…`S15.json`, `R1-summary.json`, `R2-drill.json`).

| # | Assumption | Result | Evidence |
|---|---|---|---|
| U1 | Recovery behaviour: pause at target, `pg_wal_replay_resume()` promotes, "recovery ended before configured recovery target" is restartable, and the source of the last replayed commit for `latest` | Verified. Instant PITR pauses and resumes to promote; a WAL gap refuses with the last contiguous segment and its upload time (an upper bound on the replayable content, not the instant of a replayed commit) unless `--allow-earlier` is passed; an archiver outage is recovered by widen-and-retry; `latest` replays to the end; an idle-period target lands on the end-of-WAL path with heartbeat proof | S1 (`targetReached: "instant"`, `replayTimestamp`), S2 (`refusedExit: 3`, `allowEarlierMarkers.m1: "1"`), S3 (`widenedRetry: true`, `simulatedClock: true`), S4 (`targetReached: "latest"`, `replayTimestamp`, `labParameters`), S11 (`targetReached: "end-of-wal"`, `endOfWalEvidence.heartbeat`, `simulatedClock: true`). S3 and S11 advance or stamp the clock instead of waiting out the RPO: their receipts carry `simulatedClock: true` with the advanced legs named, so the freshness and idle levels are computed results, not measured ones. S14 keeps the clock advance design §10 sanctions |
| U2 | `s5cmd pipe`, `cat`, `ls --json`, `rm` against VersityGW, including session-token credentials | Verified except session tokens. Encrypted pipe upload plus keyless writer, decrypting `cat` on restore, deep-`cat` corruption detection, and list/replicate round-trip all pass; no scenario sets a session token (see remaining item below) | S5 (`writerEnvHasKey: false`, `restoreExitCode: 0`, `checkResults`), S7 (`walBitFlip.deep: 3`, `partBitFlip.deep: 3`), S15 (`replicatedObjects: 3`, `verifyExitAfterReplicate: 0`) |
| U3 | VersityGW separate accounts with put/list, get/list and delete rights; versioning or object lock | Verified for account separation: writer-only `doctor` and `init` pass while VersityGW denies `GetObject`/`DeleteObject` to the writer; a conflicting pre-existing object is preserved. Versioning and object lock stay unverified (see below) | S13 (`writerOnlyDoctorExit: 0`, `sizeConflictExit: 1`, `preservedExistingObject: true`) |
| U4 | A long-lived `psql` session through `exec -i` holds an advisory lock and reports its own end | Verified: a second `archive once` exits 1 while the first `archive run` holds the session lock | S13 (`secondRunnerExit: 1`) |
| U5 | Whether `pg_last_xact_replay_timestamp()` keeps its value after promotion | Verified on the pinned image. The instant path reads it while recovery is paused, before `pg_wal_replay_resume()`; the `latest` and end-of-WAL paths read it after `waitUntilPromoted()`, and the value survives promotion there. The server-log line is the fallback when the function returns an empty value | S1 (`replayTimestamp` read at the pause), S4 (`targetReached: "latest"`, `replayTimestamp` read after promotion), S11 (receipt carries `targetReached: "end-of-wal"` with the heartbeat as extent proof) |

Lab facts learned while fixing the lab, recorded where they belong:

- `s5cmd` has no `--region` flag; the region reaches it through `AWS_REGION`/`AWS_DEFAULT_REGION`.
  `ls --raw` was dropped (`ls` runs as `--json ls`, `--raw` only on single-object `cat`/`rm`). Without
  `--raw`, `ls` on an exact key is a prefix listing, so `head` and every per-key listing filter for the
  exact key. (U2)
- PostgreSQL rejects a trailing `Z` in `recovery_target_time` at postmaster startup, so UTC is written
  as `+00:00`. (U1, `restore`)
- With a WAL gap, recovery stops with "recovery ended before configured recovery target was reached"
  after `pg_ctl start` already returned; `restore` routes that outcome to the end-of-WAL path (S2). (U1)
- `pg_switch_wal()` is a no-op on an empty segment; the lab writes before switching and otherwise
  relies on `archive_timeout`. (S10 drill, S4)

## Still unverified

Provider behaviour stays unverified because the lab runs lab-only images (VersityGW, not OVH/Scaleway):
versioning and object-lock semantics need the lot 0.2 probe on the real providers (receipt R4).

| # | Item | Why it is open | Where it lands |
|---|---|---|---|
| U2-remainder | Session-token credentials through `s5cmd` (`AWS_SESSION_TOKEN`) | No lab scenario sets a session token; the code forwards it but the lab never exercises it | `replicate`, `archive`, `verify --deep` on a real provider |
| U2-region | Whether `s5cmd` 2.2.2 signs with the `AWS_REGION`/`AWS_DEFAULT_REGION` scope the client sets | Unproven on a region-strict provider: the lab's VersityGW accepts `us-east-1` regardless, so a signature that ignored the configured region would still pass | The lot 0.2 provider probe (R4), against OVH or Scaleway |
| U3-remainder | Versioning or object lock protecting earlier versions from the writer key | Lab-only VersityGW pin; the design flags this as a lot 0.2 provider probe | R4 |
| U6 | Whether an API server or load-balancer stream limit interrupts a large `kubectl exec` transfer | Owner question 1(a); needs a real cluster, which this branch never touches | R3 at stage B |
| U7 | Runner image inventory: which tenant image already carries Node ≥ 22.15.0, `s5cmd` and `kubectl` | An input from lot 0.2's inventory | `doctor` requirement, runbook |
| U8 | The volume layout of poc-ca tenants (`PGDATA` a subdirectory of the mount, or the mount itself) | Tenant inventory, lot 0.2 | Runbook, both spool layouts of §3.2 |
| U9 | An archive's SHA-256 is not the executable's: the release pins carry two digests, and only the executable one binds | Verified by construction, not on a tenant. `tools/admission/binaries.json` pins the `s5cmd` release archive (`v2.3.0`) and the executable inside it, which differ; `tools/recovery-lab/versions.json` pins only that same archive, and the lab derives the executable digest from the admission register at run time. The runner hashes the file it spawns, so an archive digest written into `config.binaries.s5cmd.sha256` refuses every run with `no pin for platform …` or a digest mismatch. The pin now comes from the image (§ U10), and a config pin is a `lab`-mode input only | `pinFor` and `bindingFor` (unit and lab tests), `docs/recovery/RUNBOOK.md` §2 |
| U10 | TOCTOU: what makes the hash of a binary still describe the bytes that are executed | Hashing a pathname and spawning it later does not bind the bytes. Image mode therefore refuses to execute any binary it cannot prove immutable: a non-root uid, the binary and every parent directory owned by uid 0 and writable by no one, on a mount `/proc/self/mountinfo` reports read-only. Where that holds, the running user cannot change the file between the hash and the exec, so the guarantee is real; where it does not hold — a lab checkout, a writable mount — the binding refuses in image mode and the `lab` mode says in its report that the guarantee does not apply. The `docker` client baseline of a lab run is the digest of the binary found on `PATH`, which is a local baseline, not an admission provenance | `assertImmutable`, `mountOf` (unit) and the image test (`make runner-image-test`) |
| U11 | Admission of the image itself | The image is built and tested offline but not published, so no register row can name it and no verdict exists. Publication from CI, the OS-base treatment of the gate for its Debian stage, and the `admission-scan` verdict are the owner follow-up recorded in `BRANCH.md` Lot 5 | Owner follow-up, `BRANCH.md` |

## Notes for the design author

- A11 is the only place where the design's wording is incomplete rather than wrong: §3.6 says `init`
  reads `pg_control_system()` **and** `pg_control_checkpoint()`, which is exactly what the functions
  offered; no change is requested.
- A9 confirms the design's decision to handle `.backup` files: they are produced by every base backup and
  would otherwise accumulate in the spool.
