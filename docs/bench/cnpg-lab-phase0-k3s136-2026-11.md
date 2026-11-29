# CNPG phase 0 lab — K3s 1.36 revalidation

Date: 2026-11-29, 17:11–17:40 UTC. Branch `feat/opendb-cloudnative-package` at `53e02a8`. The production cluster runs Kubernetes 1.36.6 since 2026-11-29 02:03 UTC; CNPG 1.30.x supports 1.34, 1.35 and 1.36 ([release matrix](https://github.com/cloudnative-pg/cloudnative-pg/blob/v1.30.2/docs/src/supported_releases.md#L90-L92)).

## Inputs

| Input | Pin |
|---|---|
| K3s | `rancher/k3s:v1.36.6-k3s1`, linux/amd64 `sha256:c47f384b997da1718c009c95b5e3abb4bcb906ceeeae64c37ffa9cab1e3d9537` (v1.34.13 kept as legacy reference) |
| CNPG operator | v1.30.2 manifest, sha256 verified by the installer |
| Package code | `@sentropic/opendb-cloudnative` 0.1.0 sources (development condition) with the round-3 review fixes |
| Lab topology | 1 server + 2 agents, explicit lab kubeconfig, loopback API |

## Results

Every step exited 0: `up`, operator install, `init`, `setup-alpine`, `alpine`, `setup-gis`, `gis`, `release-legacy`, `setup-pool`, `split`, `rollback`, `merge`, `broken-seal`, `measure`, `down`.

| Move | Source → target | Freeze to switch (ms) | Restore (ms) | Restored digest = source digest |
|---|---|---:|---:|---|
| Legacy PG16 | `postgres:16-alpine` → CNPG PG16 standard | 18,054 | 994 | yes |
| Legacy PostGIS | `postgis/postgis:16-3.4` → CNPG PostGIS 16-3.4 | 28,075 | 466 | yes |
| Split | shared PG17 pool → dedicated PG17 | 18,040 | 598 | yes |
| Rollback after a post-switch write | dedicated → fresh slot in the pool | 19,049 | 599 | yes |
| Merge | dedicated PG17 → shared pool | 18,026 | 643 | yes |

- Rollback: marker 1 on the new target, 0 on the retained slot; the retained slot refused the owner and its login members (`pg_hba` with refusal probes and a final catch-all reject).
- The deliberately broken seal was refused.
- Seal and comparison run with canonical role names, record-text row hashing, and one full content scan per endpoint.

## Footprint sample (requests)

| Component | CPU | Memory |
|---|---:|---:|
| CNPG operator | 100m | 100Mi |
| Each single-instance cluster (PG16, PG17) | 100m (+100m init) | 256Mi (+256Mi init) |
| Tenant move client | 50m (+50m init) | 64Mi (+64Mi init) |
| K3s bundled CoreDNS, metrics-server | 100m each | 70Mi each |

## Close

Teardown left zero lab containers. The default kubeconfig SHA-256 stayed `58269e98…`. Free space: 114.0 GB before, 111.8 GB after.

Two transient failures happened earlier the same day and are not code defects: a `docker rm` failure during teardown under host load (resolved by a second guarded `down`), and a sequencing error by the conductor (`release-legacy` run before both legacy moves).

Still `unverified` live on 1.36: the admission policies (Warn then Deny) and PITR with the Barman Cloud plugin, last proven on 1.34 (steps 3–4); their scripted runners are not committed yet.
