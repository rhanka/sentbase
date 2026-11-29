# CNPG phase 0 lab, tenant moves and footprint

**Two PG16 moves passed. PG17 split, rollback and merge passed on the later rerun.** In the first PG17 attempt, kubelet evicted the shared cluster bootstrap under ephemeral-storage pressure. The threshold was 50,186,822,789 bytes. A node-local tmpfs data PVC still required disk for the pod and its bootstrap container.

**Scope.** Synthetic databases, CNPG 1.30.2, K3s 1.34.13+k3s1, one instance per Cluster. The lab conductor provisions the databases and applies fences. The tenant runner calls native PostgreSQL utilities in a same-major, linux/amd64 client pod. In the recorded run the move client ran as UID 0 and read root-owned mode-0600 Secret projections for multiple roles. The current fixtures stage a single mode-0600 file per non-root Job. Live ownership evidence here covers the original client. The route is a private local file consumed by the next SQL probe. [Tenant runner](../../tools/cnpg-lab/move.ts) · [Conductor](../../tools/cnpg-lab/move-lab.ts) · [Fixtures and pins](../../tools/cnpg-lab/move-fixtures.ts)

## Move evidence

Each fixture started with 32 parents, 8,192 children, one FK, three indexes and a 4,096-row view. The reader performed ordered row checksums and catalog reads. A separate non-superuser ops login inherited only its writer role. The destination owner ran filtered custom-format restore with `--exit-on-error --no-owner -L`, then `ANALYZE`. Comparison included sequence state, index definitions and validity, validated constraints, view definition, owner, effective reader privileges and the database setting on a fresh session.

| Legacy source → CNPG target | Seal and comparison | Elapsed¹ |
|---|---|---:|
| PG16 Alpine → standard Bookworm, `atlas` | 27,946-byte dump, SHA-256 prefix `5dd040fefd2a`. Counts 32/8,192, sequence 32/called, all three indexes valid, FK validated, reader SELECT and view passed. Source libc locale `en_US.utf8`, target `C`. Both sorted the six test strings as A,Z,a,z,ä,é. | 4.9 s / 0.8 s |
| PostGIS 16-3.4 → CNPG PostGIS, logical `carto`, accepted slot `carto_retry` | 55,357-byte dump, SHA-256 prefix `fadf29c4a70a`. Two extension TOC entries removed. Same data/catalog checks, valid GiST, 821 matches at SRID 4326. Both returned PostGIS 3.4.3 e365945, GEOS 3.9.0 and PROJ 7.2.1. glibc `en_US.utf8` sorted a,A,ä,é,z,Z. Target `C` sorted A,Z,a,z,ä,é. | 18.2 s / 53.8 s |

¹ Dump through seal verification/archive inspection, then restore through analyze. These small-fixture durations include kubectl transport and host load. The runner compared all 8,500 extension-owned `spatial_ref_sys` rows before omitting their data from the dump. The reader repeated their checksum during comparison. The first PostGIS restore reached the final seal check, which refused the switch. Source autoanalyze ran during the window. The fresh-slot retry kept the fence and matched database mutation counters `21539/118/57` across the dump.

| Gate or PG17 scenario | Live result |
|---|---|
| Reconnect and scoped drain | Both legacy owners hit the engine's connection-limit rejection. A non-superuser member terminated one held writer each. New dump connections used the separate reader. |
| Archive seal | Alpine WAL `0/1A9C850 → 0/1A9C890`, commits 17 → 34, inserted/updated/deleted 8327/10/0 unchanged. Accepted PostGIS WAL `0/4C25F60` both times, commits 79 → 100. Both samples required a zero connection limit, zero writer sessions and zero prepared transactions. |
| Occupied destination | The runner attempted a second restore on each populated PG16 target and refused it. The first PostGIS freeze also survived the failed final seal. |
| PG17 split, merge and reverse move | **Confirmed on rerun.** Storage pressure blocked the first attempt. The addendum gives the switch times, sibling writes and retained-slot result. |
| Interrupted restore and rejected comparison | **First attempt stopped before split.** The later successful split exercised SIGTERM while the data restore waited on a table lock, refusal of the partial scratch on retry, and rejection of a target-row mismatch. |

The client binaries reported PG16.16 on Alpine and PG17.12 on standard Bookworm. SHA-256 prefixes for `pg_dump` / `pg_restore` / `psql` were `d7bf7ee82d93 / 44a4abbe259f / 3bc95c56300d` and `f51602b424e3 / c6c3469afe84 / 0ee77741106e`, respectively. [Image digests](../../tools/cnpg-lab/versions.json)

For a fresh PG17-only rehearsal, run the guarded lab bootstrap, then `install.ts --operator-only`. Run `move-lab.ts` with `init`, `setup-pool`, `split`, `rollback`, `merge`, `broken-seal` and `measure` in order. Invoke each script with `node --conditions=development --import tsx tools/cnpg-lab/<script>` and append `--kubeconfig tmp/cnpg-lab/kubeconfig --context k3d-opendb-cnpg-lab`. The tenant-only CLI exposes `precheck`, `drain`, `transfer` and `postcheck` for provisioned fixtures.

## Footprint

CPU in millicores, working-set memory in MiB. S4 samples are from 20:52:40 UTC after the on-demand backup and after recovery. The PG17 attempt installed only the operator.

| S4 component | Request CPU / MiB | After backup | Application-idle |
|---|---:|---:|---:|
| CNPG operator | 100 / 100 | 25 / 29 | 31 / 52 |
| Barman plugin | 0 / 0 | 15 / 24 | 9 / 24 |
| Barman sidecar | 0 / 0 | 433 / 68 | 0 / 23 |
| cert-manager controller / cainjector / webhook | 0 / 0 each | 10 / 34 · 5 / 21 · 3 / 13 | 5 / 31 · 5 / 28 · 13 / 25 |
| VersityGW | 0 / 0 | 9 / 27 | 5 / 15 |
| PG16 instance, excluding sidecar | 100 / 256 | 199 / 65 | 36 / 60 |

During the accepted Alpine copy, cluster-wide start/end samples counted **6 pods / 1 PVC**. The PostGIS retry counted **8 pods / 2 PVCs**, including the PG16 client and both legacy pods. These are observed copy-window maxima. A sustained busy-PG17 sample and PG17 move peak remain unverified.

## Verification ledger

References S1–S4 point to the earlier [inventory](cnpg-lab-phase0-step1-2026-11.md), [placement tests](cnpg-lab-phase0-step2-2026-11.md) and [admission, archive and recovery tests](cnpg-lab-phase0-step3-4-2026-11.md). The [study](../studies/cloudnative-boundary-and-packages-2026-11.md) defines the remaining platform and owner decisions.

| Study §6/§9 claim | Disposition and evidence |
|---|---|
| Image variants, Python and invoked archive tools | **Confirmed for inventoried digests.** S1 inspected merged filesystems and package records. PG16/17 standard Bookworm lack Python and Barman. D4 exceptions cover the CNPG PostGIS operand and Barman sidecar. S4 ran the sidecar. Per-layer provenance, mirror validation and other digests remain unverified. |
| Kubernetes support, scheduling and storage | **Corrected.** S2 ran on tested/unsupported 1.32. S3–S5 used supported 1.34. Three nodes, local prebound RWO volumes. S2 observed a PDB refuse drain. Portable storage, failover to another worker and production headroom remain unverified. |
| Cluster/Database fields, placement, isolation and ports | **Confirmed in part.** S2 exercised dedicated PG16, PostGIS and a two-DB PG17 pool, ordered HBA denials, app TCP 5432 and operator TCP 8000. Operator SQL access for other workflows, status projection semantics, cross-namespace Secret delivery, tenant boundaries, pool contention and controller restart remain unverified. |
| Reclaim policy, hibernation and retirement | **Still unverified at runtime.** The pinned Database CRD declares `retain` and `delete`. The original drain retained a running primary. Database deletion semantics, orphaned PVC survival, released PV/Cinder cleanup and hibernate/resume need dedicated lifecycle tests. |
| Writer/shape admission, backup mode and job images | **Confirmed in part.** S3 checked Warn/Audit and Deny across identities, caps, catalog, create/update/delete, missing parameters and reconciliation. Logical mode omits backup. **Corrected:** the physical plugin uses an assigned ObjectStore. Job/CronJob image admission and unrelated status subresources remain unverified. |
| S3 compatibility, rotation and permissions | **Corrected.** S4 demonstrated path-style PUT/GET, old-key refusal and continued WAL after rotation. The reader could list foreign key names without a prefix. Production IAM, sealed delivery and tenant dump transfer remain unverified. |
| Base backup, schedule and PITR | **Confirmed.** S4 scheduled and triggered backups, suspended/resumed the schedule and recovered A present/B absent on the same worker. Application-idle WAL advanced. A fully WAL-silent interval, alerting on a true stall, full-pool PITR extraction and an app RTO remain unverified. |
| Alternative archivers and recovery exits | **Still unverified.** No inventoried WAL-G executable. No CSI/native recovery drill, in-tree Barman comparison, mirror, signed option-C exit, 24-hour cadence or production RPO trial. The selected plugin path has S4 marker evidence. The 1.30.2 manual dates in-tree Barman deprecation to 1.26 and removal to 1.32. [Release manual](https://github.com/cloudnative-pg/cloudnative-pg/blob/v1.30.2/docs/src/backup.md#L36-L40) |
| Roles, extensions, DB settings and restore | **Confirmed** for PG16 logical restore and Database-managed PostGIS in S5. **Corrected:** the Database CRD has no general GUC map. The DB owner set `search_path=public` and a new connection read it back. Managed role limit/membership fields exist in the CRD. The PG17 rerun verified owner fencing and logical restore. All-member fencing is covered by the current unit suite. |
| Broader move matrix and credentials | **Still unverified.** PG17 Alpine as a legacy server, topology/raster/tiger data, legacy bootstrap import, app-password rotation, real prepared transactions and end-to-end failure canaries for each transfer mechanism need separate fixtures. |
| Monitoring, footprint and alert delivery | Metrics-server samples above cover the local lab. Backup/restore overlap, production per-node quotas, capacity savings, stale/missing/missed-run delivery and host-signed receipts remain **unverified**. |

## Close

The first pull preflight measured **59,020,034,048 bytes** free. PG16 node images were released between stages. K3d left two nodes during deletion. After Docker recorded their exits, removal by run-labelled ID completed. At **22:36:20 UTC** independent Docker name and label queries counted **zero running or stopped lab containers**. The lab network, named image volume and both newly pulled host runtime image references were absent. The lab kubeconfig contained only its bootstrap stub.

The default kubeconfig SHA-256 remained `58269e980e311ae3cc5c2f099d47f4ed5f5d48c4044d8c60b3abc6d19ead18aa` with the original mtime. Docker and workspace each had **45,561,872,384 bytes** free after cleanup. The 50 GB guard refused a rerun. TypeScript, all **33** lab tests and the no-Python check passed. [Move gate tests](../../tests/cnpg-lab/step5.test.ts)

## Addendum — PG17 moves rerun (2026-11-28, 23:23–23:30 UTC)

The rerun used 134 GB free, K3s v1.34.13, CNPG 1.30.2 with the operator only, and one run ID for all moves. The corrected rollback rule denied the owner on the retained database. The teardown fallback in that run waited for exiting nodes, selected the lab cluster label and checked the name prefix. Its final removal loop omitted the run UUID check. The current teardown validates surviving node labels before removal.

| Move | Source → target | Freeze to switch (ms) | Restore (ms) | Source content hash unchanged during freeze | Restored hash = source hash | Sibling writes during move |
|---|---|---:|---:|---|---|---|
| Split | `shared-rw/moving` → `single-rw/moving` | 3,151 | 326 | yes | yes | 35 → 68 rows |
| Rollback after a post-switch write | `single-rw/moving` → `shared-rw/moving_return` | 4,992 | 313 | yes | yes | 333 → 393 rows |
| Merge | `merge-source-rw/merging` → `shared-rw/merging` | 7,606 | 3,113 | yes | yes | 1,214 → 1,295 rows |

Every move recorded zero active writers and zero prepared transactions on the fenced role (`max_prepared_transactions = 0`), identical C locale on both sides, and the DB-owner `search_path=public` setting read back on a fresh connection. The post-switch row is carried by the rollback (inserted-tuple counter 8,329 → 8,331). The deliberately broken seal was refused (`Broken source seal refused`). The retained-slot probe observed an HBA refusal for `moving`. The rule at the time still allowed `moving_ops`. Unit coverage of the current rule set includes the owner and its login members.

Teardown left zero lab containers. The default kubeconfig SHA-256 stayed `58269e98…`. The completed PG17 split ran its negative branch before switching routes. That branch sent SIGTERM to the data restore blocked on the table lock, required a nonzero exit and zero loaded rows, refused a retry on the partial scratch and rejected a changed target row. The run verifies interruption while COPY was blocked. It provides no timing evidence for interruption after rows have started loading.

## Addendum — live revalidation after the review fixes (2026-11-29, 00:47–01:14 UTC)

Run from branch `feat/opendb-cloudnative-package` at `8f8b7d5`, K3s v1.34.13, CNPG 1.30.2 operator only. At that revision the lab imported the package build output. A stale `dist/` from the first scaffold round made the first attempt fail at import (`guardKubectlCommand` missing) before any cluster was created. The package was rebuilt with `tsc` and the run repeated.

| Move | Freeze to switch (ms) | Restore (ms) | Seal unchanged during freeze | Restored digest = source |
|---|---:|---:|---|---|
| Split | 26,941 | 563 | yes | yes |
| Rollback after a post-switch write | 32,083 | 578 | yes | yes |
| Merge | 22,272 | 2,705 | yes | yes |

The seal now uses refreshed user-table mutation sums, sequence state, a catalog DDL digest and writer checks across every login member of the owner. The content comparison discovers relations and streams ordered per-row hashes. This explains the longer freeze windows compared with the earlier run (3–8 s): the cost is in the comparison, not in the restore. Rollback reported marker 1 on the new target and 0 on the retained slot. The deliberately broken seal was refused. Teardown left zero lab containers. The default kubeconfig SHA-256 stayed `58269e98…`.

Not covered by this run: the PG16 legacy migrations (Alpine, PostGIS) with the new seal and the new `filterToc`, and an explicit runtime assertion of the non-root UID inside the move client pod. Both remain `unverified` live after the fixes; the unit tests cover the rendered security context and the TOC filter.
