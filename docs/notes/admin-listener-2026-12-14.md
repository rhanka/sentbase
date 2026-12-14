# Admin HTTP Listener (`0.0.0.0:7300` -> Loopback Default & Fail-Closed Guard)

Track item: `01M9T1M71MYNAP9KN9CZ56FTCR` — "Admin split/merge listener has no authentication (0.0.0.0:7300)".

## Threat
`opendb-node` exposes an unauthenticated HTTP admin listener (`crates/opendb-node/src/admin.rs`)
serving `POST /admin/ranges/split` and `POST /admin/ranges/merge`. Previously,
`OPENDB_ADMIN_ADDR` (`crates/opendb-node/src/config.rs`) defaulted to `0.0.0.0:7300`, binding all
network interfaces with no authentication or authorization. Any pod or host able to reach port `7300`
over the cluster/pod network could issue range split/merge proposals against the leader.

## Decision
Fail closed now by restricting the unauthenticated admin listener to loopback addresses by default
and refusing non-loopback binds at startup; defer bearer-token authentication to a follow-up once
the shared secret-file loader lands.

## Behaviour
- `OPENDB_ADMIN_ADDR` now defaults to `127.0.0.1:7300` (`crates/opendb-node/src/config.rs`).
- At startup in `crates/opendb-node/src/main.rs` (before opening storage/consensus or binding any
  listener: health, pgwire, internal Raft RPC, or admin), `NodeConfig::validate_admin_addr` checks
  `admin_addr.ip().is_loopback()`.
  - IPv4 loopback (e.g. `127.0.0.1:7300`) and IPv6 loopback (`[::1]:7300`) are accepted.
  - Any non-loopback address — including IPv4 unspecified (`0.0.0.0`), IPv6 unspecified (`[::]`),
    or LAN/routables — is refused with an error naming `OPENDB_ADMIN_ADDR` and
    `OPENDB_ADMIN_ALLOW_UNAUTHENTICATED_REMOTE=true`.
- `crates/opendb-node/src/admin.rs::serve` repeats the same check before `TcpListener::bind` as
  defense-in-depth.

## Escape Hatch (`OPENDB_ADMIN_ALLOW_UNAUTHENTICATED_REMOTE=true`)
- Setting `OPENDB_ADMIN_ALLOW_UNAUTHENTICATED_REMOTE=true` explicitly allows binding the
  unauthenticated admin listener to a non-loopback `OPENDB_ADMIN_ADDR`.
- Any other value (`false`, `1`, empty, unset) keeps fail-closed refusal active.
- This escape hatch is **unsafe and test-only**. When used for a non-loopback address,
  `opendb-node` emits a `WARN` log naming `OPENDB_ADMIN_ALLOW_UNAUTHENTICATED_REMOTE` and the
  bound address (`main.rs` also defaults `EnvFilter` to `warn` when `RUST_LOG` is unset so the
  warning is never silently suppressed).

## Caller & Manifest Audit
Nothing in the repository relies on reaching port `7300` from outside the pod:
- `tools/k3s-smoke.ts`: opt-in `--with-range-split` uses `kubectl port-forward pod/<leader> <localAdminPort>:7300`,
  which forwards to the pod's loopback interface (`127.0.0.1:7300`) and continues to work unchanged.
- `tools/pgbench-runner.ts` and `tests/tools/pgbench-runner.test.ts`: pass `--admin-addr 127.0.0.1:<port>`.
- `tools/sentropic-poc/` (`smoke.ts`, `real-smoke.ts`, `http-poc.ts`, `migrate-poc.ts`, `seed-poc.ts`,
  `bench-poc.ts`, `bench-concurrent.ts`): pass `--admin-addr 127.0.0.1:<adminPort>`.
- `tests/parity/sql-smoke.test.ts`: omits `--admin-addr`, using the new `127.0.0.1:7300` default.
- `deploy/k8s/base/services.yaml`: exposes only `7000` (`opendb-peer`) and `5432` (`opendb-pgwire`);
  port `7300` is not exposed by any Kubernetes `Service`.
- `crates/opendb-operator/`: queries the health endpoint (`/status`), not port `7300`.

## Follow-Ups
1. **Kubernetes manifest (`deploy/k8s/base/statefulset.yaml`)**: `StatefulSet/opendb` still
   declares `containerPort: 7300` (`name: admin`), and `Dockerfile.alpine` keeps `EXPOSE ... 7300`.
   `deploy/k8s/base/statefulset.yaml` is intentionally untouched here (out of scope; another open
   PR edits that file) and should be reviewed in a follow-up if port `7300` is kept loopback-only or
   gated behind auth.
2. **Bearer-token authentication**: add bearer-token authentication to the admin HTTP listener,
   reusing the pgwire secret-file loader once **ODB-PLAT-01 (PR #88)** merges.
