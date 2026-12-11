# sentbase-recovery runbook

Plain PostgreSQL backup and recovery, operated by the tenant. Design: `DESIGN-LOT-1.0.r2` §3–§11; unverified
and measured assumptions: `docs/recovery/ASSUMPTIONS.md`.

> **Stage B scope (current build — live execution + lab proofs, lot 6):**
> - **Wired and available:** `config render`, `keygen`, `doctor`, `init`, `verify` (shallow and `--deep`),
>   `replicate`, `prune`, `receipt check`, and the `@sentropic/sentbase-recovery` TypeScript library.
> - **Wired in stage B:** live streaming execution of `archive run`, `archive once`, `backup run`, and
>   `restore` (with `--allow-earlier` and the end-of-WAL path, §6); disposable lab startup
>   (`lab-recovery-up`), scenario suite S1–S15 (`lab-recovery-prove`, receipt R1), timed drill S10
>   (`lab-recovery-drill`, receipt R2).
> - Still deferred: restores against a real cluster and real provider data (receipt R3, run by you) and the
>   provider versioning/object-lock probe (receipt R4, lot 0.2).

Nothing here is run by sentbase, and the tool never touches a cluster on its own: every command below is run
by the tenant on its own host, against its own primary and its own buckets.

## 1. What you are given

| Item | Where it comes from |
|---|---|
| `sentbase-recovery` CLI | this repo; `pip`-free, no runtime npm dependency, Node ≥ 22.15.0 |
| `s5cmd` | baked into the sentbase runner image (`/usr/local/bin/s5cmd`) and bound by the digest list the image carries (§2); a `lab` run may name its own file in `config.binaries.s5cmd` instead, and the version this branch was proven against is recorded in `tools/recovery-lab/versions.json` |
| Configuration file | you write it, §2; it holds environment variable **names**, never values |
| Private recovery key | you generate it with `keygen`, §3; sentbase never holds it |

## 2. Configuration

One JSON file per tenant and cluster. `tenant`, `cluster`, `profile`, `runnerImage`, `source`, `targets`,
`encryption`, `schedule`, `retention`, `checks`.

- `profile`: `standard` (RPO 15 min, RTO 2 h) or `geo` (RPO 1 h, RTO 4 h).
- `source.pgdata` and `source.spool`: absolute paths inside the database container. The spool MUST be
  outside `pgdata`; `doctor` refuses otherwise.
- `targets[]`: one dedicated bucket per target per tenant. Each target declares a `failureDomain`, and at
  least one **required** target must differ from `source.failureDomain`; `doctor` refuses otherwise.
- `targets[].credentialsEnv`: the names of the three credential roles per target (`writer`, `reader`,
  `pruner`). Each role declares `accessKey`, `secretKey`, and an optional `sessionToken` environment-variable
  name (no implicit suffix is read; when `writer.sessionToken` is configured, `config render` mounts key
  `sessionToken` from the `<cluster>-<target>-writer` Secret).
- `checks[]`: your own SQL queries, one row each; `restore` runs them after the write probe.
- `runnerImage`: the sentbase recovery runner image the rendered tenant pod (Deployment and base-backup
  CronJob) runs, named **by digest**:
  `"ghcr.io/<owner>/sentbase-recovery-runner@sha256:<64 lowercase hex>"`. A tag alone is refused — it can be
  re-pointed after review. `config render` refuses to render a `kubectl` pod without it (there is no
  placeholder image), so set it before rendering; a `docker` (lab) source renders settings only and needs none.
- `binaries.<name>`: **`lab` mode only** (see below). Where the tool finds `s5cmd` (and, on the `kubectl`
  transport, `kubectl`), and the SHA-256 those bytes must have. `{ "path": "/usr/local/bin/s5cmd", "sha256":
  "<64 hex>", "platform": "linux/amd64" }`; `path` absolute, `platform` optional. **The tool executes the pinned
  file and nothing else.** A name on `PATH` is not a proof of anything.

### Binary modes

The runner decides once, at start-up, which contract it runs under, and `doctor` reports it as a level-0
`binary-mode` finding.

- **`image` — the default, and the only mode in the sentbase runner image.** Pins come *only* from the manifest
  the image baked, `/usr/local/lib/sentbase-recovery/baked-digests.json`, which must name exactly `s5cmd` and
  `kubectl` for the running platform. A `binaries` block, a register in the working directory and `PATH` are
  **not read**: nothing a tenant writes can re-point a baked binary, and a missing, partial, malformed or
  foreign-platform manifest stops the run.
- **`lab` — explicit only:** `--lab` on the command line (`sentbase-recovery doctor --config config.json --lab`),
  or `SENTBASE_RECOVERY_MODE=lab`. It is the only mode that accepts `binaries.<name>`, the register file and a
  `docker` digest baseline. Use it on a checkout, never in a tenant pod: inside the sentbase runner image the
  baked production marker refuses a `lab` selection outright, and `--lab` contradicting
  `SENTBASE_RECOVERY_MODE=image` is refused before the command runs.

Every spawn is preceded by a hash of the file, in both modes. **What binds the hash to the execution** differs:
in `image` mode the tool first requires that the running uid is not root, that the binary and every directory
above it are owned by root and writable by no one, and that the mount is read-only — so the bytes it hashed are
the bytes the kernel execs. In `lab` mode that guarantee does not hold: a lab runs as a normal user on a
writable checkout, so the hash is only a check that the file has not changed yet. `ASSUMPTIONS.md` U10 states
the boundary.

There is no unbound execution path left in either mode. An `S3Client` cannot be constructed without a binding,
and an `ExecTransport` over `kubectl` refuses at construction without one; only the `docker` client keeps a
`lab`-only baseline, because the container runtime is not a runner binary. `doctor` therefore never probes a
binary it has refused: it reports the refusal as a level-3 `binary-binding` finding and skips that side of the
report.

An integrity refusal mid-run is terminal. When a binary hashes to something other than its pin after the run
started, `archive`, `backup` and `restore` stop at once and exit 3: the error is never folded into a per-target
failure, never degrades an optional target, and never triggers another poll, another part or a retry — every
later spawn would execute the same refused bytes.

Validate before anything else: `sentbase-recovery config render --config config.json`. It prints the
settings and objects and applies nothing. For a `kubectl` source the render refuses until `runnerImage` names
the sentbase recovery runner image by digest (§2), and the rendered Deployment/CronJob carry that reference.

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
3. Create the credentials (writer: put+list; reader: get+list; pruner: list+delete) and export them. For
   Kubernetes runner pods, create the tenant-owned ConfigMap `sentbase-recovery-<cluster>-config` (holding
   `config.json`, mounted read-only at `/etc/sentbase-recovery`) and one writer Secret
   `<cluster>-<target>-writer` per target with keys `accessKey`, `secretKey` (and `sessionToken` if configured).
4. `sentbase-recovery doctor --config config.json`. Fix everything it reports before continuing; it also
   prints the spool free space as a number of segments.
5. `sentbase-recovery init --config config.json`, once, to write the prefix fence.
6. Start exactly one archiver first, `sentbase-recovery archive run`, or install the rendered
   `CronJob`/`Deployment`. `archive once` performs a single archiver pass (same checks, lock, and
   spool handling; exit 0 when clean).
7. Take the first base backup: `sentbase-recovery backup run --config config.json`. `backup run`
   finishes only after every segment in the base's WAL range is confirmed on every required target,
   and those segments arrive through the archiver, so the archiver from step 6 must already be
   running concurrently; otherwise the first backup polls for 15 minutes and exits 1 leaving an
   incomplete prefix.

## 5. Daily operation

| Command | Stage | Frequency | Exit 0 / 2 / 3 |
|---|---|---|---|
| `verify` | A | every 15 min (scheduled) | clean / warning / not recoverable |
| `verify --deep --key-env NAME ...` | A | weekly, operator host only | clean / — / any authentication failure |
| `backup run` | B | daily | success / — / refused |
| `prune` then `prune --apply` | A | weekly | plan / — / validation error |
| `replicate --from offsite --to second` | A | when a target is behind | copied / — / conflict |
| `restore` (drill) | B | quarterly, and before every release of this tool | receipt / — / refused |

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
  "postgresOptions": ["-F"]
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
- A WAL gap before the target refuses with exit 3 and names the last contiguous segment with its upload
  time, which is an upper bound on what is replayable, not the instant of the last replayed commit; pass
  `--allow-earlier` to restore before the gap instead (lab scenario S2).
- If PostgreSQL stops with "recovery ended before configured recovery target was reached", the tool either
  widens the window once (the expected case after an archiver outage, lab scenario S3) or replays to the end
  of the WAL. The latter passes with `targetReached: "end-of-wal"` only when the archive demonstrably
  extends to `T` (heartbeat proof, lab scenario S11); otherwise it is an earlier restore and needs
  `--allow-earlier`.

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

## 9. Disposable lab and drill

Local Docker lab only — never a real cluster. Run in this order:

```
make lab-recovery-pin              # record the s5cmd release URL and archive SHA-256 (executable digest from the admission register)
make lab-recovery-up               # start pinned postgres:16-alpine + two VersityGW instances
make lab-recovery-prove            # S1–S9, S11–S15, receipt R1
make lab-recovery-drill SIZE_GB=n  # S10 timed restore on a synthetic database, receipt R2 (default n=1)
make lab-recovery-down             # destroy containers, network, volumes; always run on exit/failure
```

Receipts land in `tmp/recovery-lab/receipts/`: one file per scenario (`S1.json`…`S15.json`) plus
`R1-summary.json` (suite pass/fail) and `R2-drill.json` (the drill receipt: per-phase timings, plaintext
and ciphertext bytes, per-phase MiB/s, and the profile RTO thresholds).

Per-phase MiB/s measure bytes where they move: base download and WAL fetch in ciphertext bytes,
extract in plaintext tar bytes, and 0 for every other phase (resolve, replay, promote, checks move
no bulk data). The minimum link rate (`S10.json`, `minimumLinkMbps`) is sized from total ciphertext
bytes — the bytes the operator-host link actually carries — inside the profile RTO at 70 % usable
throughput. Lab parameters are part of every figure: timed runs use `archive_timeout = 300`, the
functional scenarios a short value (10 s) with a 1 s poll.

Measured drill (`SIZE_GB=1`, `R2-drill.json`, `verdict: pass`): phase total `totals.phaseMs` 141821 ms,
of which replay `timings.replay` 47412 ms and checks `timings.checks` 90265 ms — far under the
`thresholds.rtoMinutes` 120 min RTO. 1048576 rows restored. The per-phase rates and minimum link rate
in `S10.json`/`R2-drill.json` are refreshed by every `lab-recovery-drill` run; figures quoted from an
older run are superseded by the newest receipts.

A drill on real data is receipt R3 and is run by you, with the key read from its custody location rather
than from the machine that generated it.

## 10. What this runbook does not cover

- Where the restore runner runs when the private key must reach it (design §12, question 1).
- Provider-side protection and versioning semantics: lot 0.2, receipt R4.
- VersityGW versioning or object lock: `unverified`, a lot 0.2 probe on real providers.
- The value of the RPO in your own environment: it is measured by scenario S4, not asserted. The lab
  figure is 7.27 s against the 15 min limit, measured with lab-only parameters (`archive_timeout = 10`
  and a 1 s archiver poll, versus the 300 s timeout and 30 s poll this runbook configures), so it sizes
  nothing on your side; the receipt records them as `archiveTimeoutSeconds` and `pollSeconds`.
