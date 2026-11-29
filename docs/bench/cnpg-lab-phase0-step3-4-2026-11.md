# CNPG phase 0 lab, steps 3–4

CNPG 1.30.2 recovered a new PG16 cluster with a read-only S3 identity. SQL verified **A present, B absent** at the requested timestamp.

## Platform and admission

All three nodes ran `v1.34.13+k3s1`, the latest stable 1.34 release found. The linux/amd64 Rancher digest is `sha256:ed9cb009fa36c6075d1d8761b47cb722570b932b758d6ed5d2c730282cd5bd5a`. The 1.32.13 pin is under `legacy.k3s`. CNPG 1.30.x lists Kubernetes 1.34, 1.35 and 1.36 as supported. The D4 exceptions are PostGIS 16-3.4 and Barman sidecar v0.16.0. Plain PG16/17 uses Python-free standard Bookworm digests. [Release matrix, line 92](https://github.com/cloudnative-pg/cloudnative-pg/blob/v1.30.2/docs/src/supported_releases.md#L92) · [Image and manifest ledger](../../tools/cnpg-lab/versions.json)

Lab RBAC granted both impersonated service accounts the tested verbs. The writer policy in that run covered primary CNPG resources. Status subresources retain their separate RBAC. The Cluster shape policy reads the administrator’s namespace ConfigMap. The lab caps are one instance and 1Gi. For plugin archiving, CEL checks the assigned ObjectStore name. The historical writer policy omitted the parameter ConfigMap and ObjectStore. The current fixtures also protect those writes and validate the store’s destination. Unit tests exercise the rendered policies. The API-server matrix below records an interactive run. [Policies](../../tools/cnpg-lab/admission.ts) · [Parameters and ObjectStores](../../tools/cnpg-lab/backup-fixtures.ts)

| API-server case | Warn + Audit | Deny + Audit |
|---|---|---|
| Gatekeeper valid create, update, delete | Accepted | Accepted |
| Tenant valid create, update, delete | Warned and accepted | Writer denied |
| Gatekeeper over instance cap, over storage cap, missing resource requests, superuser enabled, missing request label | Shape warned on each | Shape denied each |
| Direct image or namespaced catalog reference | Shape warned on each | Shape denied each |
| Physical namespace with assigned plugin store or exact inline backup prefix | Accepted | Accepted |
| Physical namespace with no backup, wrong store or wrong inline prefix | Shape warned on each | Shape denied each |
| Logical namespace with no archive stanza / with archive plugin | Accepted / warned | Accepted / denied |
| Missing namespace parameter | Denied | Denied |

Delete probes used server dry-run. Real gatekeeper writes created the source, backups and recovery Cluster. Both policies emitted validation-failure audit annotations in both stages. Under Deny the catalog check accepted the D4 PostGIS entry and refused its tag-only form. A gatekeeper update changed `log_min_duration_statement` from 1750ms to 2100ms in PostgreSQL while the source remained Ready.

## Backup, recovery and rotation

The plugin v0.16.0 manifest matched SHA-256 `aee614683892dd4b44ff9f7afaca55254f1c28de17abbaa0552bf2e1228f7155`. Its Issuer and two Certificates used cert-manager v1.21.3. The cert-manager manifest matched the published release hash `c04a51295adda2b1a775146751f973e787190778c7f35180861d9678876e5c74`. Deployments and the injected sidecar used digest references. The step 1 Docker export scanner found zero interpreters and zero libpython files in lab-only VersityGW v1.11.0 (82,281,793 regular-file bytes). Both ObjectStores used explicit path-style addressing to its ClusterIP and `s3://cnpg-lab/tenant-a`. [Release installer](../../tools/cnpg-lab/install.ts)

| Source event on 2026-11-28 (UTC) | Evidence |
|---|---|
| Scheduled base backup | Immediate run of daily schedule, ID `20261128T204922`. Completed. Schedule suspend and resume read back true and false |
| On-demand base backup | ID `20261128T205214`, 20:52:14–20:52:33. Selected by recovery |
| A committed, target T recorded, B committed | Separate SQL transactions. A insert 20:52:55.121818, T **20:52:57.377790**, B insert 20:52:57.607869. Recovery stopped before B’s commit at 20:52:57.608042 |
| WAL switch after B | `000000010000000000000007` archived at 20:53:01.109805. Reader listed its compressed object |
| Recovery in separate namespace | `lab-recovery/recovered` created 20:53:05, Ready 20:57:24 (4m19s). A/B SQL counts **1/0**. Its own 1Gi PVC used the same lab worker |

The S3 service setup, key rotation, backup scheduling and PITR marker checks in this section were interactive. The fixture renders the parameter ConfigMaps, ObjectStores and credential references.

The source used writer Secret `archive-auth`. Recovery used reader Secret `restore-auth`. Reader GET of the assigned control succeeded. Its PUT to that prefix and GET of an existing foreign-prefix control both returned **403 AccessDenied**. Explicit foreign-prefix listing also returned 403. Barman’s bucket HEAD initially returned 403 and WAL archiving stalled. Allowing the bucket check when the prefix was absent restored archiving. **An unprefixed listing then exposed foreign key names**.

Rotation minted a second writer, updated the existing Secret, verified a new-key PUT with a reader GET, and revoked the old key (403 InvalidAccessKeyId). A subsequent forced switch archived WAL ending in `0008` at 20:53:31.841925. The reader listed it. Source pod UID `e81a6dc2-17b9-411d-b0d0-dd8f77753046` and all three container restart counts (zero) stayed unchanged.

With `archive_timeout=5min` and no application writes or forced switches, the archive count rose from 10 at 20:53:37 to 11 at 20:58:50.858686 (WAL ending in `0009`). The insert LSN advanced during the observation. This cluster archived while application-idle. A completely WAL-silent interval remains `unverified`.

## Footprint and cleanup

CPU is in millicores and memory in MiB. Metrics-server samples were taken at 20:52:40, just after the on-demand backup, and after recovery.

| Component | Requested CPU / memory | After backup | Application-idle |
|---|---:|---:|---:|
| CNPG operator | 100 / 100 | 25 / 29 | 31 / 52 |
| Barman plugin Deployment | 0 / 0 | 15 / 24 | 9 / 24 |
| Source Barman sidecar | 0 / 0 | 433 / 68 | 0 / 23 |
| cert-manager controller + cainjector + webhook | 0 / 0 | 18 / 68 | 23 / 84 |
| VersityGW | 0 / 0 | 9 / 27 | 5 / 15 |

Docker/workspace free space was **63,311,003,648 bytes before inventory** and **59,998,658,560 after cleanup**. All heavy operations passed the 50 GB guard. Named teardown left two stopped nodes. Their run labels were verified before removal. Independent name and label queries found **zero running or stopped lab containers**. The lab network, volume, host image references and temporary key file were removed. The default kubeconfig SHA-256 stayed `58269e980e311ae3cc5c2f099d47f4ed5f5d48c4044d8c60b3abc6d19ead18aa` with unchanged mtime.

TypeScript, all 17 lab tests and the no-Python check passed. Production storage permissions, restore on a different worker and peak resource usage remain `unverified`.
