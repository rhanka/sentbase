# sentbase-recovery runbook

Plain PostgreSQL backup and recovery, operated by the tenant. This runbook is what lets a tenant produce
receipt R3 without help from sentbase. Design: `DESIGN-LOT-1.0` §3–§11; measured assumptions:
`docs/recovery/ASSUMPTIONS.md`.

Nothing here is run by sentbase, and the tool never touches a cluster on its own: every command below is run
by the tenant on its own host, against its own primary and its own buckets.

## 1. What you are given

| Item | Where it comes from |
|---|---|
| `sentbase-recovery` CLI | this repo; `pip`-free, no runtime npm dependency, Node ≥ 22.15.0 |
| `s5cmd` | your runner image; version and SHA-256 recorded in `tools/recovery-lab/versions.json` |
| Configuration file | you write it, §2; it holds environment variable **names**, never values |
| Private recovery key | you generate it with `keygen`, §3; sentbase never holds it |

## 2. Configuration

One JSON file per tenant and cluster. `tenant`, `cluster`, `profile`, `source`, `targets`, `encryption`,
`schedule`, `retention`, `checks`.

- `profile`: `standard` (RPO 15 min, RTO 2 h) or `geo` (RPO 1 h, RTO 4 h).
- `source.pgdata` and `source.spool`: absolute paths inside the database container. The spool MUST be
  outside `pgdata`; `doctor` refuses otherwise.
- `targets[]`: one dedicated bucket per target per tenant. Each target declares a `failureDomain`, and at
  least one **required** target must differ from `source.failureDomain`; `doctor` refuses otherwise.
- `targets[].credentialsEnv`: the names of the three credential variables per target (`writer`, `reader`,
  `pruner`). A session token, when used, is read from `<secretKey>_SESSION_TOKEN`.
- `checks[]`: your own SQL queries, one row each; `restore` runs them after the write probe.

Validate before anything else: `sentbase-recovery config render --config config.json`. It prints the
settings and objects and applies nothing.

## 3. Keys

```
sentbase-recovery keygen --out recovery-key-<kid>.txt
```

It prints the public key and the `kid` and writes the private key with mode 0600, refusing to overwrite.
Put the public key in `encryption.publicKey`, store the private key in your `.env` as
`SENTBASE_RECOVERY_KEY_<KID>` **outside the cluster**, and keep one escrow copy. Record both in
`docs/recovery/REGISTER.template.md`. A lost private key means the archive is unreadable: there is no
recovery from the recovery tool.

Rotation: new pair, new public key in configuration, immediate base backup. Keep the old private keys until
every object they protect has expired; `restore` accepts several keys through repeated `--key-env`.

## 4. Activation (once)

1. Render the settings (`config render`) and apply `wal_level = replica`, `archive_mode = on`,
   `archive_timeout = 300` and the `archive_command` it prints. One restart.
2. Choose the spool layout of design §3.2:
   - `PGDATA` is a subdirectory of the mount → the spool is a sibling directory on the same volume;
   - the mount point is `PGDATA` itself → add a small dedicated PVC mounted at the spool path. A `subPath`
     of the same volume stays visible under `PGDATA` and would enter every base backup.
3. Create the credentials (writer: put+list; reader: get+list; pruner: list+delete) and export them.
4. `sentbase-recovery doctor --config config.json`. Fix everything it reports before continuing; it also
   prints the spool free space as a number of segments.
5. `sentbase-recovery init --config config.json`, once, to write the prefix fence.
6. Take the first base backup immediately: `sentbase-recovery backup run --config config.json`.
7. Start exactly one archiver, `sentbase-recovery archive run`, or install the rendered `CronJob`/`Deployment`.

## 5. Daily operation

| Command | Frequency | Exit 0 / 2 / 3 |
|---|---|---|
| `verify` | every 15 min (scheduled) | clean / warning / not recoverable |
| `verify --deep --key-env NAME ...` | weekly, operator host only | clean / — / any authentication failure |
| `backup run` | daily | success / — / refused |
| `prune` then `prune --apply` | weekly | plan / conflict / — |
| `replicate --from offsite --to second` | when a target is behind | copied / conflict |
| `restore` (drill) | quarterly, and before every release of this tool | receipt / — / refused |

Read `verify` in this order: `fence`, `contiguity`, `base-age`, `freshness`. A level 3 on `contiguity` names
the segment: the gap starts there, and every instant after it is gone.

`verify` without a key proves names, sizes and continuity only. Only the restore drill proves the archive
replays.

## 6. Restore

Prepare a **new** running container or pod from the same pinned image with a dormant entrypoint
(`sleep infinity`) and an empty data volume. Write `target.json`:

```json
{
  "transport": "docker",
  "container": "pg-restore",
  "pgdata": "/var/lib/postgresql/data/pgdata",
  "stagingDir": "/var/lib/postgresql/staging",
  "postgresOptions": ["-o -F"]
}
```

`restore` refuses a target that is the source, a staging directory inside `pgdata`, and a `pgdata` that
holds anything but `lost+found`. It uses the `reader` credential only.

```
sentbase-recovery restore --config config.json --into-config target.json \
  --target-time 2026-12-05T10:00:00Z --key-env SENTBASE_RECOVERY_KEY_<KID>
```

What happens, in order: the base is chosen and authenticated, the disk pre-flight is printed (exit 3 if the
target volume cannot hold it), parts are extracted, `pg_verifybackup -n` runs, the WAL window is staged, the
managed block is appended to `postgresql.auto.conf`, and replay starts.

- An instant `T` pauses at the target; the tool records the replay timestamp and resumes, which promotes.
- `latest` replays to the end of the archive and promotes.
- If PostgreSQL stops with "recovery ended before configured recovery target was reached", the tool either
  widens the window once (the expected case after an archiver outage) or replays to the end of the WAL. The
  latter passes with `targetReached: "end-of-wal"` only when the archive demonstrably extends to `T`;
  otherwise it is an earlier restore and needs `--allow-earlier`.

Then the write probe and your `checks` run, the managed block is replaced by its permanent part
(`archive_mode = off`), the staging directory is removed, and the server stops so the volume is ready for
cut-over. The receipt lands next to the command; `receipt check --file <receipt.json>` re-validates it.

## 7. Cut-over after a restore

The restored database is on a **new timeline** and must not archive into the old prefix: the fence refuses
it, and the write probe keeps `archive_mode = off`.

1. Stop the old primary and keep it untouched until the new one is verified.
2. Start the restored volume as the new primary and run your own application smoke test.
3. Immediate new base backup, then a new `<cluster>` name in configuration, `init`, and only then
   `archive run`. Never reuse the old prefix: its fence belongs to the old timeline.
4. Update the register: `last-restore-proof`, and the new `kid` if you rotated.

## 8. Credential roles and rotation

| Role | Rights | Held by | Used by |
|---|---|---|---|
| `writer` | put, list; no get, no delete | runner `Secret`, tenant namespace | `archive`, `backup`, `init`, `doctor` |
| `reader` | get, list | scheduled `verify`, operator host | `verify`, `restore`, `replicate` (source) |
| `pruner` | list, delete | operator host only | `prune`, `replicate` (destination uses its `writer`) |

Rotate on an explicit cycle, recorded in the register. The writer needs no read access at all: the fence is
carried by an object name.

Put permission alone can overwrite any key in a bucket without versioning. Archiving real data therefore
requires receipt R4 from lot 0.2, showing your provider protects earlier versions from the writer key.
Until R4 exists, only synthetic data may be archived.

## 9. Drill

`make lab-recovery-drill SIZE_GB=n` runs a timed restore on a synthetic database in the disposable lab and
writes one timing receipt: per-phase timings, plaintext and ciphertext bytes, per-phase MiB/s, and the
minimum link rate that would meet your profile RTO at this size. A drill on real data is receipt R3 and is
run by you, with the key read from its custody location rather than from the machine that generated it.

## 10. What this runbook does not cover

- Where the restore runner runs when the private key must reach it (design §12, question 1).
- Provider-side protection and versioning semantics: lot 0.2, receipt R4.
- VersityGW versioning or object lock: `unverified`, a lot 0.2 probe on real providers.
- The value of the RPO in your own environment: it is measured by scenario S4, not asserted.
