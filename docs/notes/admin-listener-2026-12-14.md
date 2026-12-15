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
and refusing non-loopback binds at startup; defer bearer-token authentication to a follow-up reusing
the shared secret-file loader.

## Behaviour
- `OPENDB_ADMIN_ADDR` now defaults to `127.0.0.1:7300` (`crates/opendb-node/src/config.rs`).
- At startup in `crates/opendb-node/src/main.rs` (before loading pgwire TLS/verifiers, opening
  storage/consensus, or binding any listener: health, pgwire, internal Raft RPC, or admin),
  `NodeConfig::validate_admin_addr` checks `admin_addr.ip().is_loopback()`.
  - IPv4 loopback (`127.0.0.0/8`, e.g. `127.0.0.1:7300`) and IPv6 loopback (`[::1]:7300`) are
    accepted.
  - Any non-loopback address — including IPv4 unspecified (`0.0.0.0`), IPv6 unspecified (`[::]`),
    or LAN/routable addresses — is refused with an error naming `OPENDB_ADMIN_ADDR` and
    `OPENDB_ADMIN_ALLOW_UNAUTHENTICATED_REMOTE=true`.
  - **IPv4-mapped IPv6 addresses**: `[::ffff:0.0.0.0]`, `[::ffff:10.0.0.1]`, and mapped loopback
    `[::ffff:127.0.0.1]` are all **deliberately refused** without the escape hatch. `IpAddr::is_loopback()`
    admits only native IPv4 `127.0.0.0/8` and IPv6 `::1`, avoiding any `::ffff:0:0/96` canonicalization
    or prefix logic that could accidentally expose mapped non-loopback addresses. Callers needing
    loopback must use an IPv4 loopback address (`127.0.0.1`) or `[::1]`.
- `crates/opendb-node/src/admin.rs::serve` takes the validated `allow_unauthenticated_remote`
  boolean and calls `validate_admin_addr` again before `TcpListener::bind` as defense-in-depth,
  refusing non-loopback binds and logging the escape-hatch warning on its own path too.

## Escape Hatch (`OPENDB_ADMIN_ALLOW_UNAUTHENTICATED_REMOTE=true`)
- Setting `OPENDB_ADMIN_ALLOW_UNAUTHENTICATED_REMOTE=true` explicitly allows binding the
  unauthenticated admin listener to a non-loopback `OPENDB_ADMIN_ADDR`.
- Any other value (`false`, `1`, empty, unset) keeps fail-closed refusal active.
- This escape hatch is **unsafe and test-only**. When used for a non-loopback address,
  `opendb-node` emits a `WARN` log naming `OPENDB_ADMIN_ALLOW_UNAUTHENTICATED_REMOTE` and the
  bound address. `main.rs` defaults `EnvFilter` to `warn` when `RUST_LOG` is unset so the warning
  is emitted under the default configuration; operators who explicitly configure a stricter filter
  (such as `RUST_LOG=error`) will suppress `WARN` logs, including this warning.

## Caller & Manifest Audit
Nothing in the repository relies on reaching port `7300` from outside the pod:
- `tools/k3s-smoke.ts`: opt-in `--with-range-split` uses `kubectl port-forward pod/<leader> <localAdminPort>:7300`,
  which forwards to the pod's loopback interface (`127.0.0.1:7300`) and continues to work unchanged.
- `tools/pgbench-runner.ts` and `tests/tools/pgbench-runner.test.ts`: pass `--admin-addr 127.0.0.1:<port>`.
- `tools/sentropic-poc/` (`smoke.ts`, `real-smoke.ts`, `http-poc.ts`, `migrate-poc.ts`, `seed-poc.ts`,
  `bench-poc.ts`, `bench-concurrent.ts`): pass `--admin-addr 127.0.0.1:<adminPort>`.
- `tests/parity/pgwire-fixtures.ts` and `tests/parity/sql-smoke.test.ts`: pass `--admin-addr 127.0.0.1:<port>`.
- `tools/bench/jsonb.ts`, `tools/bench/alter-then-select.ts`, `tools/bench/fk-insert-delete.ts`: omit
  `--admin-addr` and take the new `127.0.0.1:7300` default. Because they share the fixed default port
  `7300`, running two bench spawners concurrently on one host collides on `7300` (the same collision
  that existed under `0.0.0.0:7300`).
- `Makefile` (`db-up` target): omits `--admin-addr` and publishes only `5432` and `8080` on
  `127.0.0.1`, so the container's admin listener takes `127.0.0.1:7300` inside the container.
- `deploy/k8s/base/services.yaml`: exposes only `7000` (`opendb-peer`) and `5432` (`opendb-pgwire`);
  port `7300` is not exposed by any Kubernetes `Service`.
- `crates/opendb-operator/`: queries the health endpoint (`/status`), not port `7300`.

## Follow-Ups
1. **Kubernetes port declaration (done); Alpine EXPOSE (deferred).** Removed the admin port from
   `deploy/k8s/base/statefulset.yaml`. `EXPOSE 7300` in `Dockerfile.alpine` stays until the next change to that
   file, because its digest is bound by admission decision `EX-20261208-01` (advisory metadata only). Numeric
   `kubectl port-forward pod/<leader> <localAdminPort>:7300` still reaches the pod's loopback
   listener without a declared container port.
2. **Bearer-token authentication (open).** Add it only if remote admin access is required.
   Reuse `crates/opendb-node/src/pgwire/secret_file.rs` (landed via ODB-PLAT-01).
