# CNPG phase 0 lab, step 2

On 2026-11-28, all three single-instance clusters reached Ready. Both pooled roles connected to their own database and received a PostgreSQL HBA rejection on the other. The dedicated primary remained on its worker through a 120-second drain. The network-policy port and label checks, PostGIS queries and drain were interactive checks in this run.

## Target and operator

The verified k3d v5.9.0 binary listed both create switches. Creation used `--kubeconfig-update-default=false --kubeconfig-switch-context=false`. Every k3d process used the lab `KUBECONFIG`. The wrapper validated the named cluster's exported config and wrote it to `tmp/cnpg-lab/kubeconfig` with mode 0600. Every kubectl call checked the explicit context `k3d-opendb-cnpg-lab` and server `https://127.0.0.1:16443`. The default kubeconfig had the same SHA-256 `58269e980e311ae3cc5c2f099d47f4ed5f5d48c4044d8c60b3abc6d19ead18aa` and mtime `1782992995110749045` ns before and after creation.

| Node | Internal IP | Status | Placement |
|---|---|---|---|
| k3d-opendb-cnpg-lab-server-0 | 172.22.0.2 | Ready, control plane | Pool |
| k3d-opendb-cnpg-lab-agent-0 | 172.22.0.4 | Ready, worker | PostGIS, operator |
| k3d-opendb-cnpg-lab-agent-1 | 172.22.0.3 | Ready, worker | Dedicated |

All nodes ran K3s `v1.32.13+k3s1`. Initial status counted zero PVCs. The CNPG v1.30.2 manifest matched SHA-256 `ea4cc355b394e10661d30c6b409cefb19029dd973bccb76b1ed8c789985bc68c` before server-side apply. All 11 CNPG CRDs reached Established and the operator Deployment reached Available. The running image index resolved to the pinned linux/amd64 manifest `7172ea6acc90…`. The run sampled the bundled metrics-server. The current create arguments also enable CoreDNS. The manager requested **100m CPU / 100Mi**, with limits of **100m / 200Mi**. Metrics-server samples were **17m / 16Mi** after installation and **44m / 27Mi** with three Ready clusters.

## Quota inputs

| Namespace | Running PostgreSQL | Data / WAL PVCs | Steady pods | App / init / sidecar containers | Effective CPU / memory request |
|---|---|---:|---:|---:|---|
| lab-dedicated | 16.16 standard Bookworm | 1 / 0 | 1 | 1 / 1 / 0 | 100m / 256Mi |
| lab-postgis | 16.4 with PostGIS 3.4 | 1 / 0 | 1 | 1 / 1 / 0 | 100m / 256Mi |
| lab-pool | 17.12 standard Bookworm | 1 / 0 | 1 | 1 / 1 / 0 | 100m / 256Mi |

Each 1Gi RWO claim bound to a preassigned `lab-local` PV backed by `/var/lib/cnpg-lab/<cluster>` inside its node. Each Cluster also created three Services, one primary PDB and one transient initdb Job pod. Both pod shapes requested 100m / 256Mi for each of their two sequential containers. Scheduling takes their maximum. The three steady pods together requested **300m / 768Mi**, with **3Gi** claimed storage. The operator and temporary clients are additional. Both standard operands were Python-free in step 1. The third-party PostGIS digest contains Python. All three live operand image IDs matched the pins. [Image ledger](../../tools/cnpg-lab/versions.json)

## Fields, networking and SQL

Installed v1 CRDs confirmed the following paths with `kubectl explain`. All three Clusters reported `enableSuperuserAccess: false`. No field spelling required correction.

| Kind | Confirmed paths under spec |
|---|---|
| Cluster | `instances`, `imageName`, `enableSuperuserAccess`, `resources`, `storage.{size,storageClass}`, `bootstrap.initdb.postInitApplicationSQL`, `managed.roles[].{name,login,passwordSecret.name}`, `postgresql.pg_hba` |
| Database | `name`, `owner`, `cluster.name` |

Under default-deny ingress and egress, allowing only operator TCP 5432 produced three status failures on `10.42.1.3:8000`. Allowing only operator TCP **8000** restored cluster health. Connection tracking confirmed the flow from the operator pod. The final render permits a same-namespace app labeled `app=lab-client` to reach only TCP **5432** on the instance. A cross-node client reached 5432, failed on 8000, then lost access to 5432 when its label was removed. Instance egress permitted the Kubernetes API service on 443 and its endpoint on 6443. Operator TCP 5432 for other CNPG workflows remains `unverified`. [Renderer](../../tools/cnpg-lab/render.ts) · [Upstream networking guidance](https://github.com/cloudnative-pg/cloudnative-pg/blob/v1.30.2/docs/src/networking.md)

PostGIS bootstrap ran `CREATE EXTENSION IF NOT EXISTS postgis` in `app`. The SQL function `postgis_full_version()` returned PostGIS **3.4.3 e365945**, PGSQL 160, GEOS 3.9.0 and PROJ 7.2.1.

Both Database objects reported `applied=true`. The pinned Python-free `postgres:17-alpine` client used TLS and two read-only Secret projections. Each root-owned projected password file measured 0600 in that client. The current probe stages one credential per non-root Job. Positive queries checked both `current_user` and `current_database()`. Negative probes required the server's explicit HBA rejection. Live HBA rules 6–9 put each role's TLS/SCRAM allow before its all-database reject and ahead of CNPG's rule 10 fallback. [Login probe](../../tools/cnpg-lab/pool-probe.ts)

| Login | db_a | db_b |
|---|---|---|
| role_a | Connected | HBA rejected |
| role_b | HBA rejected | Connected |

## Drain and cleanup

The `dedicated-primary` PDB reported one healthy primary, `minAvailable: 1` and zero allowed disruptions. Ordinary drain stopped at the pod's scratch and shared-memory emptyDirs. Retrying with `--delete-emptydir-data --ignore-daemonsets --timeout=120s` reached the eviction API. The PDB refused each retry until drain exited 1 at 2m0s. The worker was uncordoned and the same pod UID remained Ready. Cross-node storage recovery and continuous availability during the drain remain `unverified`.

Docker filesystem free space was **65,388,437,504 bytes** before pulls and **63,836,680,192 bytes** after cleanup. Pull batches passed the 50 GB guard. Named teardown and an independent Docker check found **zero** running or stopped lab containers. The lab network, named volumes and the two newly pulled host image references were removed. TypeScript and the no-Python check passed. Vitest passed all 15 lab tests.
