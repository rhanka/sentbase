# CloudNativePG in opendb

Design study · revision 3 · 2026-11-28 · Node/TypeScript

D2 assigns the CloudNativePG (CNPG) service to opendb, from validating a request to producing restore evidence. D3 covers the remaining platform libraries. D5 gives each app one logical database by default. Placement is configurable. The tenant operates its backups and controls its migration window. The platform operates Kubernetes and the gatekeeper. [Owner amendment to the convergence plan, §9](https://github.com/rhanka/k8s-ops/blob/30ffb1c/docs/studies/cnpg-cluster-mesh-convergence-plan.md#9-owner-decisions)

Names, contracts and procedures below are a `proposal`. All CNPG fields, image contents and release behavior are `unverified` until phase 0 records evidence for a digest. `source-gap` identifies missing inputs. An `estimate` is a planning assumption. §8 has three open decisions.

## 1. Scope and ownership

| Function | opendb | Platform | Tenant |
|---|---|---|---|
| Requests and placement | Schema, diagnostics, capacity calculation, placement diff, split/merge and recovery plans | Supplies policy, catalog, namespace mapping and available capacity | Declares app, consumers, extensions, placement and recovery objectives |
| Identity and execution | Accepts scoped ports and returns execution outcomes | Local h2a in phases 1–2, then the sentropic host, composes membership, tenancy, authority, secrets and audit | Initiates requests through a human or delegated workload identity |
| Infrastructure and admission | Renders namespaced CNPG objects, DB access policies and the CEL admission bundle | Installs operator, CRDs, catalog and admission. Owns RBAC, quotas, storage, base network policy and shared compute. Runs gated writes | Reviews the diff and requests temporary capacity |
| Credentials | Produces Secret intents and metadata preconditions. Tenant tools consume opaque handles | Secrets service mints, delivers, registers, rotates and revokes DB and S3 credentials | Controls use of its app, backup and drill credentials |
| Backups and point-in-time recovery (PITR) | Schedule and lifecycle planners, native drivers, checks and drill evidence | Supplies scoped storage and scratch capacity. Gatekeeper actuates approved CNPG requests | Owns and operates every backup. Sets retention, monitors freshness and runs drills. Cross-tenant `pg-shared-*` and Python option C omit `Cluster.spec.backup` and use tenant logical dumps (§4, `unverified` CNPG shape) |
| Migration and retirement | Runbook, target apply, SQL checks and evidence | Provisions the empty target and records the routing decision. Executes approved retirements | Fences writers, moves data, switches consumers, accepts or rolls back |

The Rust `OpenDbCluster` operator serves the Rust engine. The proposed TS packages run as libraries and tenant jobs.

## 2. Package decomposition and names

All options preserve separate gatekeeper and tenant entrypoints. The owner suggested « eventuellement @sentropic/opendb + opendb-.... itere repropose ».

| Option | Packages under `@sentropic/` | Cost and consequence |
|---|---|---|
| A · one | `opendb-cloudnative` with `./gatekeeper`, `./ops`, `./cli` (tenant) and `./contracts` | One version and install. Keep `pg` an optional peer for tenant ops. Every tenant CLI fix republishes the control plane. Subpath import tests must enforce the boundary |
| **B · two (recommended)** | **`@sentropic/opendb-cloudnative`** for gatekeeper, planners, CNPG status and contracts. **`@sentropic/opendb-pg-ops`** for tenant data operations and the tenant CLI | Each actor installs its own runtime. h2a provides the platform CLI. Test the two packages together when runbook contracts change. Reserve `@sentropic/opendb` for the Rust engine's future TS SDK |
| C · three | `opendb` facade with actor-specific exports, `opendb-cloudnative` for control, `opendb-ops` for tenant operations | The facade pins a tested pair and uses the owner's suggested root name. Adds a third release on contract changes and consumes the engine's natural SDK name |

In B, `@sentropic/opendb-pg-ops` imports contract types and the pure CNPG status projector from `@sentropic/opendb-cloudnative/contracts`. This entrypoint has no I/O or gatekeeper imports. Both actors use the same projector. The control package uses injected I/O. Neither package depends on cluster-mesh.

## 3. Public API and integration boundary

**Who supplies the context.** In cluster-mesh 0.27.1, `createBoundaryDomain({ homeNodeId, memberships })` returns an object implementing the `BoundaryDomain` interface. Its method `resolve({ workspaceId, userId })` resolves approved membership to `TenantResidenceContext { tid, workspace, userId, homeNodeId }`. The root re-exports the factory and types. The provider catalog has no CNPG service. Sources at sentropic `origin/main` `51001f91dc`. [Boundaries](https://github.com/rhanka/sentropic/blob/51001f91dc8c683597a9f697d6d0b63ef93d7313/packages/cluster-mesh/src/boundaries.ts) · [Exports](https://github.com/rhanka/sentropic/blob/51001f91dc8c683597a9f697d6d0b63ef93d7313/packages/cluster-mesh/src/index.ts) · [Catalog](https://github.com/rhanka/sentropic/blob/51001f91dc8c683597a9f697d6d0b63ef93d7313/packages/cluster-mesh/src/modules/contracts.ts)

`platform-tenancy` maps residence and environment to consuming and hosting namespaces. `platform-authority` owns `assertSeat` for the action and resource. The host constructs opendb's own `ScopedCallerContext`. Binding a headless runner's identity to a tenant and delegated mandate is a host `source-gap`. The mesh lookup requires a workspace ID and user ID.

**Host sequence.** Offline validation and planning use a non-secret snapshot. For interactive runs, local h2a (phases 1–2) or the sentropic host (phase 3) verifies seat, mandate and act-specific owner GO before binding read or write ports. This covers live inventory and tenant SQL probes. The host selects the view, targets and namespaces. It rechecks authority, plan digest and revisions before mutation. For scheduled runs, the host verifies seat, mandate and schedule GO when applying or updating the CronJob manifest, Secret bindings and RBAC (§6).

| Order | Host calls | Completion condition |
|---|---|---|
| 1 | `platform-tenancy` verifies or applies approved quota in the target namespaces | Current quota and per-node headroom cover the plan |
| 2 | `platform-secrets` materializes required S3 and managed-role Secret intents in the hosting namespace | Named Secret references and resourceVersions are available |
| 3 | `createGatekeeperService(gatekeeperPorts).applyTarget(plan, context)` checks those metadata preconditions and conditionally applies approved CNPG and NetworkPolicy objects | Step outcome identifies applied, unchanged or pending objects. The host observes readiness through kube projections |
| 4 | `platform-secrets` delivers the consumer Secret and updates the register | After readiness and verified delivery, the host signs the provisioning Receipt with the step outcomes |

**Proposed contracts** (abridged). Adapters return transport results. opendb returns an `ExecutionOutcome` for each executed step. A live read also returns its typed observation.

```ts
type ScopedCallerContext = {
  readonly tenantId: string
  readonly environment: Environment
  readonly allowedNamespaces: readonly string[]
}
type ExecutionOutcome = {
  operationId: string
  stepId: string
  planDigest: string
  outcome: "observed" | "applied" | "unchanged" | "refused" | "partial" | "failed"
  observedRefs: readonly NamedRef[]
  metadataHashes: readonly string[]
}
interface KubeReadPort {
  observe(ref: ProjectedResourceRef): Promise<SafeObservation>
  list(query: ScopedLabelQuery): Promise<readonly SafeObservation[]>
  secretMetadata(ref: ExpectedSecretRef): Promise<UidAndVersion>
}
interface KubeWritePort {
  apply(change: ConditionalObjectChange): Promise<WriteResult>
  delete(target: ConditionalObjectDelete): Promise<WriteResult>
}
interface SqlPort {
  read(db: DbRef, check: CheckId, credential: SecretHandle): Promise<CheckResult>
  terminateSessions(db: DbRef, role: AppLoginRef, opsCredential: SecretHandle): Promise<DrainResult>
  setDatabaseParameters(db: DbRef, settings: AllowedDatabaseParameters, ownerCredential: SecretHandle): Promise<CheckResult>
}
interface TenantJobPort { run(task: PgDumpTask | PgRestoreTask | PgAnalyzeTask, dbCredential: SecretHandle): Promise<JobResult> }
interface ObjectStorePort {
  transfer(copy: ScopedCopy, credential: SecretHandle): Promise<TransferResult>
  list(prefix: TenantPrefix, credential: SecretHandle): Promise<readonly ObjectMetadata[]>
  head(key: TenantObjectKey, credential: SecretHandle): Promise<ObjectMetadata>
}
```

`WriteResult` carries UID, resourceVersion and disposition. `JobResult` carries exit code, duration and optional artifact SHA-256. `TransferResult` carries byte count, duration and SHA-256. Record the runner image digest or local binary version and SHA-256.

For host-mediated actions, the host binds a clock and purpose-scoped handles. It signs a `Receipt` with actor, verified seat, mandate, owner GO, resource and time. Track/audit stores it, including for schedule installation or update. Stable operation and step IDs let the host reconcile uncertain writes and audit failures before retry. Tenant data checks stay in private evidence. Receipts carry only allow-listed references and non-secret metadata hashes.

| Entrypoint | Exports and privileges |
|---|---|
| Pure control library | `validate`, `plan`, `planSplit`, `planMerge`, `planRecovery`, `planPooledAppRestoreTarget`, `renderAdmission`. `renderTenantJobs` produces digest-pinned Job and CronJob manifests. Plans carry request and policy digests, catalog/object revisions, peak capacity, secret intents and diff. Replan on drift or insufficient headroom |
| Gatekeeper service · `h2a platform pg …` | `applyTarget` is step 3 only. `readClusterStatus` and `readDatabaseStatus(dbRef)` accept distinct scoped kube projections. The host selects the function and binds the port. opendb has no caller-role filter |
| Gatekeeper lifecycle | `planBackupTrigger`, `planScheduleSuspend` (suspend/resume), `planRoleFence` (fence/unfence), `planHibernation` (hibernate/resume), `planScratchTeardown`, `planRetirement`. `applyLifecycle` executes the approved action. Deletes check UID/version, drill or acceptance evidence and the approved object list |
| Teardown and retirement | `KubeWritePort.delete` requires `propagationPolicy: "Orphan"` on a Cluster delete ahead of PVC approval. Scratch teardown and retirement both hand off `Retain` volume cleanup to the platform after the separate PVC GO (§6). The platform executor also handles legacy StatefulSets and PVCs |
| Tenant runner · `createTenantOpsRunner(tenantPorts)` | `probe`, `precheck`, `terminateSessions`, `setDatabaseParameters`, `verifyFreezeUnbroken`, `dump`, `restore`, `analyze`, `postcheck`, `checkBackupFreshness`, `recordDrill`. Bind SQL, native jobs and tenant-prefix storage per act. An optional `KubeReadPort` supplies permitted physical-backup observations to the shared projector. The tenant CLI has no kube writer |

In phases 1–2 the tenant backup operator requests each CNPG trigger, schedule change, scratch creation and teardown through the gatekeeper. Drills require gatekeeper availability. Standalone tenant CronJobs run with pre-mounted `0600` credentials under the installed schedule. The `opendb-pg-ops` CLI consumes scoped ports. Mandate verification and Track writes belong to the host at manifest apply time. Each run writes its outcome to the tenant’s S3 manifest prefix and reports Job exit status to job-alerts (§5, contract `source-gap`).

**Adapter constraints.** Inject an explicit identity. Exclude the h2a session client's `fromDefault()`, raw reads and pod logs. Strip HTTP error bodies. Bind only the methods needed for the act. For Secret preconditions, restrict GET to expected names and request `PartialObjectMetadata` exclusively. Only the tenant runner receives SQL or dump credentials.

The tenant runner uses structured arguments, a scrubbed child environment and private temporary archives. Use `0600` regular files on protected Secret/tmpfs mounts for `PGPASSFILE` and `s5cmd --credentials-file`. Ownership, file mode and tool compatibility are `unverified` until lab step 5. Use separate scoped upload and read-only restore identities. Keep credential values, raw SQL/rows and subprocess output out of argv, logs, receipts, git and CI. Synthetic failure tests inspect errors, logs and receipts for canary credentials.

## 4. DatabaseRequest v1, placement and tenant moves

The tenant owns the v1 request file. Its logical identity is `(tenant, environment, app, name)`. Policy resolves omitted placement. Require recovery objectives and a backup operator. Optional `migration.from` and `migration.method` identify a legacy source. The parser rejects unknown fields, free-form SQL/manifests and credentials.

```yaml
version: v1
tenant: geo
environment: preprod
app: geo-api
name: geo
engine: { major: 16, flavor: postgis, extensions: [postgis] }
databaseParameters: { search_path: "public" }
placement: dedicated
size: { storage: 8Gi, cpuRequest: 100m, memoryRequest: 512Mi, memoryLimit: 1Gi }
access: [{ namespace: geo-preprod, podSelector: { app: geo-api }, role: app }]
backup: { schedule: daily, pitrDays: 7 }
rpo: 24h
rto: 4h
```

| Effective placement | Namespace, custody and eligibility |
|---|---|
| Dedicated | One app in the tenant namespace. The tenant owns logical dumps and any physical backup, WAL and scratch recovery. Select this for independent PITR or hard resource isolation |
| Same-tenant pool | Multiple apps of one tenant/environment in its namespace. The tenant owns and operates logical backups and any physical backup, prefix and full-pool scratch. Pool-wide physical recovery requires compatible retention and RTO. Savings start with the second app |
| Cross-tenant non-prod pool (owner opt-in) | Platform owns the compute in `pg-shared-*`. Each tenant operates per-database logical dumps to its own prefix with a 24 h RPO. Route requests requiring PITR to dedicated placement with proven PITR |

Cross-tenant pools and all Python option C clusters omit `Cluster.spec.backup` (`unverified` field). Both run without physical base backups or WAL archiving. After whole-cluster loss the gatekeeper provisions an empty replacement. Each tenant restores and verifies its own logical dump.

Match catalog digest, major, image family and PostGIS patch compatibility. Within the plan's non-prod pair, `openerp-dev` and `geo-preprod` each run one DB. Same-tenant pooling saves no instance for that pair. Cross-tenant consolidation requires dev/preprod policy approval, both tenants' acceptance of logical recovery and a per-node capacity check.

**Admission and delivery.** The controls are a `proposal`. CNPG object shapes and reconciliation are `unverified`.

| Boundary | Enforce and prove |
|---|---|
| Shared resources | Label the hosting namespace and bind separate VAP parameters and caps there. Render the Database, role changes and pod-selecting policies there. Authorize a pool-scoped platform write for the named DB. Serialize changes and compare resourceVersion before merging the delta. Tenants read a named DB projection in their own scope. Pool-wide list/watch belongs to the platform |
| Network and login | NetworkPolicy selects pods and TCP ports (L3/L4). Allow operator traffic and selected app/probe/job pods. In PostgreSQL, render ordered `pg_hba` allows per (database, role) and reject other app pairings before any broad allow. CNPG rule order/rendering is `unverified`. Require a refused sibling login on a reachable endpoint even with default `PUBLIC CONNECT`. If isolation fails, use dedicated placement |
| Admission | Install independent writer and shape ValidatingAdmissionPolicies (VAP) with trusted parameters. Restrict CNPG mutations to the gatekeeper and required operator reconciliation. Check caps, request labels, disabled superuser access and catalog. Deny direct `Cluster.spec.imageName` and namespaced `ImageCatalog`. Require approved `ClusterImageCatalog` entries pinned by SHA-256 (64 hex digits) |
| Physical backup admission | `proposal` · Bind a platform-controlled ConfigMap per hosting namespace as the shape VAP’s `paramKind`. `requirePhysicalBackup` defaults to true and requires `Cluster.spec.backup` with the tenant’s `assignedBackupPrefix`. Set it to false in every `pg-shared-*` and approved option C namespace and nowhere else. False forbids the stanza. Deny create/update if the parameter object is missing. CNPG backup shape and reconciliation are `unverified` |
| Backup and restore S3 identities | Platform rule, 2026-11-28. Every new CNPG backup or restore identity conditions `s3:ListBucket` on `s3:prefix` = `<tenant>/<cluster>/*`, or lives in a dedicated bucket (D7). Lab step 4 showed that an unprefixed list exposes foreign object names even when object reads return 403. OVH support for the prefix condition is `unverified` and is checked by the k8s lane |
| Jobs and Secrets | Enforce approved digests for all containers/init containers in rendered Jobs and CronJobs, including probes and restores. Platform-secrets uses in-place generation, governed deposit or sealing. For strict SealedSecret scope, seal separately for each namespace/name. Actual sealing mode and delivery are `unverified` |
| Capacity and recovery | Check per-node CPU/memory, connections, pods, PVCs, storage class, quota and overlapping source, target, jobs and scratch. Set `maxPoolStorageGi` from scratch quota and measured throughput. For physical pools require full-pool restore + one-DB export/import + validation and routing to fit the tightest app RTO |
| One-app recovery | For same-tenant PITR, restore the pool into isolated scratch and extract only the affected DB. For logical-only recovery, read that DB's dump. `planPooledAppRestoreTarget` reserves a clean replacement DB slot or dedicated target. Verify before switching the app's connection. Keep its logical identity. Retire the old slot separately using the tested database reclaim policy (§6) |

**Tenant-run split and merge.** The host supplies `Snapshot.activeRoutingReceipt?: SignedRoutingReceipt` from audit/Track after checking signature, resource and latest accepted revision. Require it for an existing placement. A missing or conflicting route stops the move. A stable move ID binds source, destination, plan and steps until the host records the accepted switch.

| Stage | Required action and evidence |
|---|---|
| Qualify and rehearse | Split to a fresh dedicated target or merge to an empty slot in a compatible pool. Reserve capacity for rollback, including retained PVCs. Rehearse using a tenant custom-format dump. Check tenant RPO/RTO, backup drill and source/target privileges before booking a window |
| Prepare target | Declare matching owner/secondary roles and grants. Pre-create extensions declaratively. CNPG `Database.spec.extensions`, managed roles and declarative per-DB settings are `unverified`. If step 5 finds no field for `databaseParameters`, the runner uses typed `setDatabaseParameters` as the non-superuser DB owner. Allow-list keys and values for `ALTER DATABASE … SET`. Check settings on a fresh connection. Admit only combinations proven with superuser access disabled |
| Prepare fence | On dedicated and pooled CNPG targets, render the app-exclusive writer logins in `managed.roles`, including the dedicated bootstrap owner. Provision a separate non-superuser `<db>-ops` login with membership only in this DB’s app writer roles and a tenant-only SecretIntent. Allow it to connect only to that DB. CNPG role reconciliation is `unverified` |
| Fence source | Stop consumers, jobs and background writers. Before lockout, `precheck` requires `max_prepared_transactions = 0` and zero rows in `pg_prepared_xacts`. Abort on either failure. For CNPG, `planRoleFence` sets each writer’s `managed.roles[].connectionLimit: 0` (`unverified`). Verify new logins fail. For legacy sources the tenant DBA applies the fence and provides equivalent scoped drain access |
| Drain and hold | The tenant runner uses the separate ops login for `terminateSessions(db, role, opsCredential)`. Select only backends matching the approved DB and writer role for `pg_terminate_backend`. Require zero remaining writer sessions and prepared transactions. Verify the separate read-only dump login. Hold the fence through switch |
| Dump and check the seal | Immediately before and after `pg_dump`, sample the fence, writer sessions, prepared transactions, WAL LSN, DB transaction/tuple counters, table mutations, sequence state and schema digest. Take fresh statistics snapshots. `verifyFreezeUnbroken` rejects moving-DB changes, counter resets, lost fences or ambiguous samples. Sibling writes advance cluster LSN. Read-only probes increment commits. Treat both as context |
| Restore and analyze | Verify archive SHA-256 and target emptiness. Review `pg_restore -l` and supply the filtered TOC with `pg_restore -L`. Exclude pre-created EXTENSION and COMMENT ON EXTENSION entries. Restore with `--exit-on-error --no-owner` as the declared owner. Preserve named grants and test secondary roles. Run `PgAnalyzeTask` (e.g. `vacuumdb --analyze-only`) before switching. Retry a partial restore on a clean target |
| Compare and switch | Compare row counts and deterministic keyed row hashes/checksums, sequence values and `is_called`, owners, ACLs, settings and extension versions. Digest index definitions/validity, constraints, triggers, views/materialized views and routines. Check SRIDs, GiST indexes and spatial queries. A mismatch stops the switch. Tenant accepts, secrets service changes routing, consumers reload, then tenant tests reads/writes and backups |
| Rollback window | Before target writes, verify the source and route, then unfence. After a write, fence the active target and seal a reverse dump. Restore to a fresh dedicated Cluster with the original DB name or, for a split rollback, a new uniquely named physical DB slot in the source pool. Before reopening pool logins, verify the access rules deny them entry to the retained slot. Size space for one new copy plus working space and count retained volumes. Compare before switching the consumer’s host and DB name. Preserve the active copy on failure |
| Release and retire | After a verified retained final dump, scale a legacy source to zero. For an entire idle CNPG source, test gated `cnpg.io/hibernation: on`, retained PVCs, released requests and resume (`unverified`). A split leaves the live source pool serving siblings. If hibernation fails, reserve overlap capacity or reschedule. Each destructive retirement needs tenant acceptance and its own owner GO |

Use the same logical path for legacy imports. Dedicated bootstrap import remains an optional `unverified` candidate. Rehearse non-prod first. Continue logical dumps alongside physical backups for the first 30 days where applicable. The geo owner controls participation. Schedule the sentropic IdP last under plan §6. Retained Kapsule volumes and scaled-to-zero drills stay with their existing owners.

## 5. Observability and drill evidence

| Reader | Inputs and result |
|---|---|
| Platform status | `readClusterStatus` projects readiness, last successful base backup, earliest recovery time and archive health from Cluster, Backup, ScheduledBackup and instance observations. `readDatabaseStatus(dbRef)` returns the scoped DB kube summary. CNPG field names, status meanings and ports are `unverified` |
| Tenant probe | Fixed read-only SQL in the tenant namespace observes its DB size, connections, oldest transaction and extensions. The tenant selects a monitoring role and allowed pod selector. Shared-pool code keeps SQL results and credentials within the tenant |
| Tenant backup operator | The tenant sets the cadence inside the RPO with retry margin. The host applies the rendered freshness CronJob in the tenant namespace. Use tenant-prefix `list`/`head` to check the latest successful dump manifest and artifact. For permitted physical backups, project status and correlate WAL progress with activity. Emit `BACKUP_STALE`, `ARCHIVE_STALLED` or an unknown reason for missing observations |
| Alert delivery | Each run writes an outcome to the tenant’s S3 manifest prefix and reports Job status. Exit nonzero on breach. Send time, scoped reference and reason to `platform/job-alerts`. Its delivery contract, deduplication, missed-run detection and Prometheus availability remain a platform `source-gap` |

`DrillEvidence` records backup, isolated target, marker checks, measured data-loss interval and elapsed recovery time against objectives. Tenant drills run before cutover and quarterly. A logical drill proves a specific dump restorable. A PITR pass requires timestamp recovery with an earlier marker present and a later marker absent. The tenant host signs pass, fail or inconclusive outcomes.

## 6. Phase 0 lab and later owner GO

**Python scope and delivery paths.** Upstream CNPG may publish variants with and without Barman tooling, sometimes called minimal/standard (`unverified`). Python in operators, operands, backup plugins, sidecars and invoked archivers is `unverified` for every candidate. Phase 0 step 1 inventories exact digests before selecting a path.

| Owner option | Progress and acceptance | Cost |
|---|---|---|
| A · strict cluster-wide | Every image running on the cluster must lack a Python interpreter. Inventory all images, including injected containers. Rebuild Python-free PG16/PostGIS 3.4 and PG17 operands as needed. Test Go WAL-G (`wal-g`), a Python-free CNPG-I plugin, or CSI snapshots with continuous WAL and timestamp replay. Each path must preserve the base backup and WAL in off-cluster S3. Integration, CSI capability and recovery are `unverified`. Start with compliant operands and logical rehearsals while building the PITR path | `estimate` 3–6 engineer-weeks for two image families, one recovery integration and drills. A new plugin or noncompliant infrastructure images add work. Each upgrade needs inventory, rebuilds as needed and restore tests |
| **B · authored scope (recommended)** | Keep authored repos, jobs and images Python-free. Third-party operand and backup images may contain Python after D4 digest pin, inventory, review and mirroring. Compare the eligible in-tree Barman and plugin paths for support, footprint, rotation and marker recovery. Contents, compatibility and deprecation are `unverified`. If neither passes, proceed with logical rehearsals and the native integration from A | `estimate` 2–4 engineer-days for inventory, mirror validation and a restore drill on available images. Platform takes on upstream Python dependency review, patching and repeat validation per digest |
| C · logical first (D6c) | Use an inventoried Python-free operand and tenant per-DB dump jobs. Omit `Cluster.spec.backup` (`unverified` shape) under the §4 namespace parameter. Restore a dump and admit workloads accepting a **24 h RPO**, measured RTO and a signed logical-only exit. Allow retry margin. PITR workloads stay on their existing placement until timestamp recovery is proven | `estimate` 1–3 engineer-days for jobs and drills once compliant operands exist. Rebuilding a Python-free operand adds effort if needed |

**Future experiments, all `unverified`.** Use synthetic tenants, private lab credentials, local S3 and a named disposable k3d cluster. The plan's original 2–3 day phase 0 is an `estimate` for the basic lab. The alternatives above identify additional scope or prerequisites.

| Step | Procedure | Evidence required |
|---|---|---|
| 1. Preflight and inventory | Record free bytes on workspace and image-runtime filesystems. The workstation permits **no build below 50 GB free** and **at most two concurrent builds**. Budget Docker and per-node image copies, imports, PVCs and dumps. Inventory layers/SBOMs, interpreters and invoked tools for each digest before use | Revision 2 recorded 65,378,603,008 bytes free. Remeasure before each build/import. Stage fixtures, release lab-only imports or use a sized isolated runner. Record Python findings and verify the k3d binary SHA-256 |
| 1 (lab start) | Pin `rancher/k3s:<1.32-patch>@sha256:<digest>`, operator, operands, fixtures, jobs, S3 and injected containers. Create k3d with `--servers 1 --agents 2`, schedulable workers, a portable test volume for rescheduling, isolated identity and loopback API | Verify K8s and CRD compatibility, admission, node placement and operator readiness. Record the test storage class and differences from production. Stage legacy fixtures outside Kubernetes if strict policy excludes their image |
| 2. Placement and isolation | Exercise dedicated PG16/PostGIS, plain PG17, same-tenant and cross-tenant non-prod pools. Test login for each allowed pair and **require role A → DB B to fail**. Verify default-deny, operator → instance TCP 8000/5432 and app/probe → 5432 only (`unverified` operator ports). Rotate app credentials. Drain one worker and measure PDB behavior, rescheduling and outage on another | Record actual rules/order, negative logins, per-app projections and digest/field fixtures. Test contention during pool updates, operator restart and a full hibernate/resume cycle |
| 2 (storage lifecycle) | Test `Database.spec.databaseReclaimPolicy` values `retain` and `delete` with `enableSuperuserAccess: false` (`unverified`). Inspect SQL after deleting each Database object. Delete a scratch Cluster with orphan propagation, then separately delete its PVC on a `Retain` class | Verify the retained DB exists, the deleted DB is absent and siblings still serve. Verify the PVC survives Cluster deletion. Record the released PV and rehearse the platform cleanup handoff |
| 3. Admission | Stage Warn + Audit, then Deny. Exercise tenant and gatekeeper writes, bad shapes, direct images, namespaced catalogs, unpinned jobs, wrong prefixes and operator reconciliation. Test create/update/delete with lab-only RBAC that lets the VAP decision be observed | Distinguish RBAC and writer/shape denials. Verify accepted lifecycle plans, scoped deletes and a refused request with zero objects created |
| 3 (backup shape) | Exercise both namespace parameter values under Deny. In physical mode submit missing, wrong-prefix and tenant-prefix stanzas. In cross-tenant and C namespaces submit absent and present stanzas | Accept only the assigned prefix in physical mode and only absence in logical-only mode. Refuse a missing parameter object |
| 4. Storage and rotation | Force path-style local S3. Exercise scoped write/list and read-only drill identities. Rotate the mounted S3 Secret during archiving (during logical jobs under C). Verify a transfer with the new key, revoke the old key and record any required reload/restart | Four rotation receipts, revoked-key refusal, wrong-prefix refusal and rejected writes with the restore identity |
| 4 (recovery) | For physical backups, trigger and suspend/resume a schedule, complete a base backup, commit marker A, capture time, commit B, archive past B and recover to the captured time. Test idle periods, small writes, `archive_timeout` and a true stall | Require A present/B absent, idle vs stalled observations and timed extraction to a clean app target. For logical-only pools or C, restore the last successful dump, measure age/RTO and record PITR as deferred or inapplicable |
| 5. Moves and credentials | Use digest-pinned legacy `postgres:16-alpine`, `postgres:17-alpine` and `postgis/postgis:16-3.4` sources. Check locale/collation across musl/glibc and declared PostGIS topology/raster/tiger extensions. Exercise split, merge, non-superuser TOC restore, grants, settings and ANALYZE. Verify mount permissions and secret canaries on failing kube, dump, restore and transfer calls | Demonstrate refusal of a reconnecting writer, detection of a broken seal, continued sibling writes, occupied/partial target refusal and rollback preserving a post-switch write. Compare catalogs, data and spatial queries. Record binary/image hashes and timings |
| 5 (fence, settings and rollback) | Refuse a prepared transaction before lockout. Exercise role fence/unfence on dedicated and pooled logins. Use the ops login to drain a writer. Check declarative per-DB settings and exercise the owner SQL fallback where needed. Rehearse split rollback with the original slot occupied | Verify sibling sessions survive and reconnecting writers fail. Read back the setting on a fresh session. Verify the reverse dump in the new slot, its routed DB name and the intact pre-split copy |
| 6. Measure and close | Measure operator, DB, jobs and eligible backup components at idle and overlapping backup/restore. Count per-node CPU/memory requests and usage, pods, PVCs and scratch bytes. Exercise stale, missing and missed-run alerts. Remove only the named synthetic lab and its temporary imports | Publish a pinned-version ledger of confirmed/corrected fields and outstanding limits. Replace plan §5.2 estimates with measurements. Use the applicable PITR or logical-only acceptance criteria |

**Per-act owner GO for real resources.** Before interactive reads or writes, the host checks seat, mandate and GO against the act, subject, target and time window. The signed Receipt links that GO. For a tenant CronJob, the host checks and records the schedule GO at install or update. The installed runner emits per-run outcomes to the tenant’s S3 prefix and job-alerts (§5).

| Act | Required scope or condition |
|---|---|
| Live inventory and observations | Obtain read GO before collecting headroom, objects or quotas for planning. Scope subsequent status reads, SQL probes and scheduled checks |
| D4 image approval and registry push/mirror | Approve the exact inventory and digest before accepting or publishing that image |
| Operator, CRDs, webhooks and catalog | Installation/upgrade GO names the release, cluster and recovery procedure |
| Install VAP Warn + Audit | GO covers bindings, parameters, affected namespaces and observation window |
| Promote VAP to Deny | Separate GO after audit hits and reconciliation tests are reviewed |
| D7 storage and keys | Separate GO for **each new S3 user and each bucket**. Scope prefix policy, Secret delivery, rotation and revocation. Record mint → deliver → verify → revoke |
| Capacity | GO per ResourceQuota increase. Separate D8c GO before provisioning a temporary burst node |
| Provision and operate | GO for named namespace/RBAC changes, each target apply, schedule or trigger, recovery/drill target, hibernation/resume and scratch teardown. Scope the writes for each act |
| D9 geo participation | geo tenant owner's explicit sign-off reversing its 2026-06-18 decision before scheduling its migration |
| D10 sentropic major | sentropic tenant owner's PG17/PG18 choice after rehearsal and before target provisioning. Default proposal is same-major PG17 |
| Tenant cutover or rollback | GO for each tenant's window, engine fence, routing change and release of writers. Rollback requires a scoped GO. Tenant approval, verified dump, comparison and recovery evidence precede the switch |
| Irreversible retirement | Separate GO per old StatefulSet, CNPG Database, Cluster and PVC. Verify UID, retained final dump and tenant acceptance. For a retired pool slot, request the tested `delete` reclaim policy only with GO to drop the SQL database. Verify its absence. When deleting a Cluster ahead of its PVC GO, require `propagationPolicy: "Orphan"` and verify the PVC survives (CNPG reclaim and cascade `unverified`) |
| Retained storage | After approved PVC deletion on a `Retain` class, the PV becomes `Released` and the Cinder disk remains billable. For retirement and scratch teardown, the platform checks the PV UID and volume handle, obtains scoped cleanup GO and removes the PV and backing disk. Verify both are gone. This requires cluster and storage privileges outside the namespaced writer |

Phase 1 starts with a scratch service. Its exit requires a signed ready-database Receipt, refusal of unsigned/expired mandates, Deny enforcement, a four-step S3 rotation and a measured restore. Under A/B the scratch exit and each production cutover require proven PITR. C changes the exit only for explicitly approved logical-only workloads.

## 7. Repository layout and release

For §2 option B, add npm workspaces at `packages/opendb-cloudnative` and `packages/opendb-pg-ops`. For A or C, use the package names and count in §2. Keep the private ESM root and independent Rust release tags. Pin the tested contract pair for B.

| Existing source at opendb `161aefd` | Proposed reuse and checks |
|---|---|
| `tools/k3d-up.ts`, `k3d-down.ts`, `k3s-smoke.ts` | Extract named-lab creation, guarded teardown, bounded waits and plan printing. Current up builds engine images even with Cargo skipped. Existing engine Dockerfiles use tag-only bases. Give CNPG an isolated harness with pinned inputs. Exclude ambient configuration, raw command/error formatting and nonlocal overrides |
| `tools/check-manifests.ts`, `pgwire-smoke.ts`, `pgwire-exec.ts` | Reuse YAML decoding and namespace-aware fixture checks. Keep engine probes separate. The raw SQL argv, rows and error logging in the exec tooling are unsuitable for tenant operations |
| Root package and configs | Root runtime dependencies include `hono` and `@hono/node-server`. Existing dev tools include `pg`, `yaml`, Vitest and `tsx`. Extend strict NodeNext with package includes and `skipLibCheck: false`. Require package tests with `passWithNoTests: false`. Preserve existing engine scripts |
| `tools/no-python.ts` and CI | Scan scripts, CI actions, transitive tools and job commands. Under **all three options (A/B/C)**, layer-scan every image we author, including runner and engine images, and fail on any Python interpreter. Apply the selected §6 policy to third-party and injected images. Pin base and runner digests. Path-filter Cargo and npm suites, run both for shared tooling, and test schema, redaction and package compatibility with synthetic data |

## 8. Owner decisions

**Recorded 2026-11-28** (owner answers to the decision dossier `docs/decisions/2026-11-28-cnpg-opendb/`, through AskUserQuestion):

| Decision | Owner answer | Effect on this study |
|---|---|---|
| Packages | One package **`@sentropic/opendb-cloudnative`** with **`/platform`** (gatekeeper: validate, plan, render, apply, CNPG status) and **`/tenant`** (probes, dump/restore, fencing, drills, tenant CLI) entrypoints, plus `/contracts`. The owner rejected `cloudnative` vs `pg-ops` as unclear semantics | Option A of §2, renamed by actor. `@sentropic/opendb` stays free. Subpath isolation tests are mandatory: `/tenant` must not import `/platform` |
| Python scope | **B**: zero Python in authored repos, jobs and images; third-party operator, operand and backup images admitted through D4 validation | §6 option B is the phase 0 path |
| Pooling | « Tout doit etre possible et configurable » | Every placement mode is supported and selected by configuration: dedicated, same-tenant pool, cross-tenant non-prod pool. Proof gates of §6 still apply before a mode is offered on a real cluster |
| Phase 0 lab | « Tu fais de bases tu touches jamais a la prod … k8s es l agent operateur pour des environnements reels » | opendb builds the libraries and runs the local disposable lab only. Every real-environment act is operated by the k8s lane |

The table below is the option analysis presented to the owner.

| Decision | Option | Cost or saving | Recommendation |
|---|---|---|---|
| Packages under `@sentropic/` | A · `opendb-cloudnative` with actor subpaths | One install. A tenant CLI fix republishes the control package. Test subpath isolation | — |
| Packages | B · `opendb-cloudnative` + `opendb-pg-ops` | Test the pair when contracts change | **Choose B.** Separate gatekeeper and tenant installs. Reserve `@sentropic/opendb` for the engine SDK |
| Packages | C · `opendb` facade + `opendb-cloudnative` + `opendb-ops` | Three releases on contract changes. The facade takes the SDK name | — |
| Python | A · Python-free cluster, native PITR | `estimate` 3–6 engineer-weeks for two operand families, recovery integration and drills. Budget rebuilds and restore tests per upgrade | — |
| Python | B · Python-free authored repos, jobs and images. D4-reviewed upstream images | `estimate` 2–4 engineer-days for inventory, mirroring and a drill. Review patches per digest | **Choose B.** Use vetted upstream images and enforce zero Python in authored images |
| Python | C · Python-free operand, logical dumps first | `estimate` 1–3 engineer-days for jobs and drills, plus an operand rebuild if needed. 24 h RPO. PITR workloads wait | — |
| Pooling | Same tenant and environment only | `estimate` 0 pods saved in the plan inventory. Migrate one at a time. Temporary overlap may need capacity trims or a D8c burst node | Default until cross-tenant proofs pass |
| Pooling | Opt-in cross-tenant non-prod in `pg-shared-*` | `estimate` 1 pod and ~100m requested CPU saved. Plan §1.1 lists one PG16 pod each for `openerp-dev` and `geo-preprod`. Two become one at the §2.3 example request of 100m per pod. Actual requests are a `source-gap` (§5.2). Costs include cross-namespace Secret delivery, VAP parameters, serialized writes, noisy neighbours and no PITR (24 h logical RPO) | **Enable opt-in after isolation, restore and capacity proofs.** Both tenants must accept. Route PITR candidates to dedicated placement |

## 9. Evidence and outstanding verification

| Source | What it establishes |
|---|---|
| k8s-ops plan `abacce7`, amended by `30ffb1c` (rhanka/k8s-ops, branch `feat/ovh-canada-migration`) | Both commits are pushed. The plan header's “Not committed” predates the commits. §9 records full D2/D5 scope. §1.1 supplies the historical two-node inventory. Current headroom, extensions and consumers are a `source-gap` |
| sentropic `origin/main` `51001f91dc` | `packages/cluster-mesh` 0.27.1, specifically `src/boundaries.ts`, `src/index.ts` and `src/modules/contracts.ts`, establishes the membership API and catalog. §3 links all three pinned paths. Host seat/namespace adapters, workload binding and alert integration remain a `source-gap` |
| k8s-ops storage manifest | The OVH Cinder classes `block-standard`, `block-fast` and `block-standard-xfs` specify `Retain`. [Storage classes](https://github.com/rhanka/k8s-ops/blob/30ffb1c/platform/storage/storageclass-ovh.yaml) |
| h2a session client | The plan cites `origin/main` `07880d7496`. The study inspected `229573e3ab` (local, unpushed). Its kube client supports create/read/delete and optional pod logs. A scoped conditional writer and safe projections are proposed host work. Client: `../../../h2a/packages/remote-k8s-orchestrator/src/k8s/object-api-client.ts` (outside this repository, unverified in this checkout) |
| Pinned lab evidence | `unverified` for CNPG fields, image variants, SQL isolation rendering, extension provisioning, hibernation, monitoring ports, restore behavior and resource figures. §6 defines the proof for each |

### Review round 1 disposition

| Finding ID | Disposition | Where |
|---|---|---|
| 1.1 | Changed | §§1, 4, 8 · two pool modes and a logical-only cross-tenant choice |
| 1.2, 1.3 | Accepted | §§1–3, 5 · four-step host sequence, separate entrypoints and tenant-only SQL |
| 2.1 | Changed | §§6, 8 · inventory first, three delivery paths and costs |
| 2.2, 2.3 | Accepted | §§3–7 · lifecycle planners, tenant freshness job and image admission |
| 2.4, 7.1, 7.2 | Accepted | §§3, 5–7 · protected regular files, tenant-only SQL, scoped kube client and redaction tests |
| 3.1, 3.2, 7.3 | Accepted | §§3, 4, 6 · engine fence, seal, per-pair login policy, filtered restore and ANALYZE |
| 3.3, 3.4, 3.5 | Accepted | §§3, 4, 6 · fresh rollback target, routing input, comparison and sized pool recovery |
| 4.1, 7.4 | Accepted | §§3, 9 · mesh exports and platform contract ownership |
| 4.2, 4.3 | Accepted | §§3, 5, 6 · host-signed receipts, scoped views and transport results |
| 5.1, 5.2, 5.3 | Accepted | §6 · disk/build rules, multi-node and legacy proofs, per-act GO |
| 6.1 | Changed | §§2, 8 · all three naming options, two packages recommended |
| 7.5 | Accepted | §§4, 6, 7, 9 · sealing, disk measurement, package configs and local provenance |

### Review round 2 disposition

| Finding | Round 1 rows rated partially resolved | Revision 3 change |
|---|---|---|
| N1 | 3.1, 3.3 | §§3, 4, 6 · role fence/unfence, scoped session drain, prepared-transaction precheck and hibernate/resume |
| N2 | 2.2 | §§2, 3, 5 · shared status projector, optional kube reads, tenant job renderer and S3 list/head |
| N3 | 1.1 | §§1, 4, 6 · tenant backup ownership, logical-only recovery and namespace-specific admission tests |
| N4 | 4.2 | §§3, 5, 6 · host authorizes the installed schedule. Runs report to tenant S3 and job-alerts |
| N5 | — | §§3, 4, 6 · orphan deletion, retained-volume cleanup and database reclaim test |
| N6 | 3.2, 3.3 | §§3, 4, 6 · DB-owner settings fallback and distinct split-rollback slot |
| N7 | — | §§3, 9 · pinned sentropic membership, exports and catalog sources |
| N8 | — | §§6–9 · authored-image scans, comparable effort, inventory-derived pooling costs and corrected disposition references |
