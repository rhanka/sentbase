# ODB-PLAT-01 · pgwire authentication and TLS

Add SCRAM-SHA-256 and TLS for PostgreSQL protocol 3.0 on the existing pgwire
port. Configured logins grant access to the existing SQL service. ODB-PLAT-02
owns roles and per-user SQL permissions.

`handle_connection` currently responds `N` to SSLRequest and calls
`write_startup_ok` before `Session::open`. Move negotiation and authentication
ahead of session attachment. Feed the resulting stream into the existing simple
and extended query loop. Both COPY entry points use `collect_copy_data`, so the
transport change must cover it, along with Sync recovery and all frame writers.
Keep the per-connection transaction and portal state described in the roadmap.
[pgwire.rs](../../crates/opendb-node/src/pgwire.rs) · [main.rs](../../crates/opendb-node/src/main.rs) · [Phase B](../roadmap/phase-b-sequencing-2026.md) · [Sentropic client roadmap](../roadmap/2026-05-12-sentropic-substitution.md)

```mermaid
sequenceDiagram
    participant C as PostgreSQL client
    participant P as pgwire connection
    opt Client sends SSLRequest
        C->>P: SSLRequest
        alt TLS configured
            P-->>C: S
            C->>P: TLS handshake
        else TLS unavailable
            P-->>C: N
        end
    end
    C->>P: StartupMessage
    P-->>C: AuthenticationSASL
    C->>P: SASLInitialResponse
    P-->>C: AuthenticationSASLContinue
    C->>P: SASLResponse
    P-->>C: AuthenticationSASLFinal, AuthenticationOk
    Note over P: Attach SQL session
    P-->>C: ParameterStatus, ReadyForQuery
```

## Transport and startup

- Add `--pgwire-tls-cert` and `--pgwire-tls-key` in `config.rs` with
  `OPENDB_PGWIRE_TLS_CERT` and `OPENDB_PGWIRE_TLS_KEY` equivalents. Load once in
  `main.rs` before the listeners open and pass the shared settings to pgwire in
  both standalone and Raft modes. Use a leaf-first PEM certificate chain and one
  unencrypted PEM private key (PKCS#8, PKCS#1, or SEC1). Reject partial settings,
  read or parse errors, empty chains, multiple keys and a key/certificate mismatch
  before binding. An operator mounts the key read-only, readable by the node
  identity, and restarts the node to rotate the pair.
- Use `tokio-rustls` 0.26.4 (MIT OR Apache-2.0, already in `Cargo.lock`). It
  re-exports the locked `rustls` 0.23.46 (Apache-2.0 OR ISC OR MIT) and its
  `rustls-pki-types` 1.14.1 (MIT OR Apache-2.0) for PEM parsing. Select the
  `ring` provider explicitly with default features off and `ring` and `tls12`
  enabled on `tokio-rustls`. Allow TLS 1.2 and 1.3 with server certificates and
  no client certificate requirement. `ring` 0.17.14 (Apache-2.0 AND ISC) and
  `base64` 0.22.1 (MIT OR Apache-2.0) are also locked and cover SCRAM primitives
  and encoding. Record the licenses in the PR.
  [Committed Cargo SBOM](../../admission/sbom/cargo.cdx.json)
- A valid SSLRequest is exactly eight bytes, including the length, with code
  `80877103`. With a configured acceptor, write and flush the single byte `S`,
  then transfer the raw socket to rustls without reading ahead. Read the
  StartupMessage from TLS. After `S` a failed handshake closes the connection.
  With no acceptor, send `N` and accept a subsequent StartupMessage on that
  socket. Answer a well-formed GSSENCRequest with `N`. Allow each probe once,
  only on the raw transport, and allow either order following `N`. Reject repeat
  probes and probes inside TLS. Direct TLS and query cancellation are out of scope.
- Add `--pgwire-tls-mode` / `OPENDB_PGWIRE_TLS_MODE` with `allow` (default)
  and `require`. `require` needs a configured certificate and refuses plaintext
  StartupMessage before SASL. Apply the same auth policy on both transports.
  Use a common async read/write stream for handshake and session handlers and
  explicitly flush response batches before waiting for client input, including
  authentication challenges and CopyInResponse.
  [PostgreSQL startup flow](https://www.postgresql.org/docs/16/protocol-flow.html) · [Tokio rustls flushing](https://docs.rs/tokio-rustls/0.26.4/tokio_rustls/)

The following modes describe libpq with GSS encryption disabled. For server
identity verification, clients can use `verify-full` with a trusted CA and
matching hostname. `require` guarantees encryption and its certificate checks
depend on the client configuration.
[libpq SSL modes](https://www.postgresql.org/docs/16/libpq-ssl.html)

| Client `sslmode` | Server with TLS, `allow` | Server without TLS, `allow` | Server with TLS, `require` |
| --- | --- | --- | --- |
| `require` | `S`, TLS, then SCRAM | `N`, client fails | `S`, TLS, then SCRAM |
| `prefer` | `S`, TLS, then SCRAM | `N`, client continues with plaintext SCRAM | `S`, TLS, then SCRAM |
| `disable` | Direct startup, plaintext SCRAM | Direct startup, plaintext SCRAM | Direct startup, `28000` |

## Verifiers and authentication

| Store | Benefits | Costs |
| --- | --- | --- |
| A. Static file or environment secret reference | Available before database attachment, simple to mount on each replica, independent of roles | Out-of-band provisioning and coordinated restarts for rotation |
| B. System table | Transactional rotation and possible replication with the catalog | Requires protected storage, recovery/bootstrap ordering and pre-auth lookup without ordinary SQL access |

Choose A. `--pgwire-verifier-file` / `OPENDB_PGWIRE_VERIFIER_FILE` is a path to a
read-only JSON secret. Use a bounded file (1 MiB), containing `iterations`,
`dummy_key` (32 random bytes, base64) and `users` (an array of `user` and
`verifier` records). Each verifier uses PostgreSQL's
`SCRAM-SHA-256$iterations:salt$StoredKey:ServerKey` representation with standard
base64 fields. Require a 16-byte salt, two 32-byte keys and the file's common
iteration count (4,096 to 1,000,000). Reject missing or empty files, duplicate
users, invalid records and unknown fields before opening listeners. Provision
verifiers offline with a PostgreSQL-compatible SCRAM generator that applies
PostgreSQL's SASLprep and raw-byte fallback. Mount the same secret on each node.
Rotate by replacing the file and restarting. Keep lookup behind a small verifier
store interface so ODB-PLAT-02 can replace the source.
[PostgreSQL password storage](https://www.postgresql.org/docs/16/catalog-pg-authid.html) · [PostgreSQL SASL normalization](https://www.postgresql.org/docs/16/sasl-authentication.html)

Use SCRAM in shipping binaries and Node/TS tests. Expose `Trust` only in
`cfg(test)` with loopback bind and peer addresses. Rust trust fixtures also
send a valid `user`.

1. Parse a protocol 3.0 StartupMessage with complete NUL-terminated key/value
   pairs and one final NUL. Require a single nonempty UTF-8 `user` and use the
   user as the default database. Bound the user to 63 UTF-8 bytes, validate the
   other values as UTF-8, and accept well-formed extra parameters. Lookup the
   exact username. PostgreSQL uses that identity even when SCRAM `n=` is empty
   or a placeholder. Preserve the original SCRAM bytes in the transcript.
2. Send `AuthenticationSASL` (`R`, 10), advertising `SCRAM-SHA-256` as a NUL
   string followed by the list terminator. Read `SASLInitialResponse` (`p`)
   with the advertised mechanism and an exact, nonnegative initial length.
   Accept GS2 `n,,` and `y,,` for this base-only release. Reject authorization
   identities, unsupported mandatory extensions and duplicate attributes.
3. Send `AuthenticationSASLContinue` (`R`, 11) with `r=…,s=…,i=…`. Append a
   freshly generated CSPRNG nonce (at least 18 random bytes, base64) to the
   client's bounded RFC nonce. For an unknown user, use a dummy verifier with
   a stable per-user salt and dummy keys derived with domain-separated
   HMAC-SHA-256 from `dummy_key`. Derive the dummy for both paths, advertise the
   same lengths and iteration count, and track whether the login exists.
4. Read `SASLResponse` (`p`) and require exact nonce equality and `c=` to
   encode the initial GS2 header. Decode an exact 32-byte proof. Use the raw
   client-first-bare, server-first and client-final-without-proof bytes for
   `AuthMessage`. Recover ClientKey by XORing the proof and
   HMAC(StoredKey, AuthMessage). Compare SHA-256(ClientKey) with StoredKey using
   a fixed-length constant-time comparison such as `subtle::ConstantTimeEq`
   (2.6.1, BSD-3-Clause, already locked). Combine the result with account
   presence after proof verification. Perform password stretching only when
   provisioning a verifier. Use `ring` for randomness, SHA-256 and HMAC.
5. On success send `AuthenticationSASLFinal` (`R`, 12) with
   `v=base64(HMAC(ServerKey, AuthMessage))`, followed immediately by
   `AuthenticationOk` (`R`, 0). Attach `Session`, send the existing startup
   parameters and `ReadyForQuery`, then dispatch SQL on the same stream.
   Reject any non-SASL message during authentication and close on failure.
   [PostgreSQL SASL messages](https://www.postgresql.org/docs/16/sasl-authentication.html) · [RFC 5802](https://www.rfc-editor.org/rfc/rfc5802) · [RFC 7677](https://www.rfc-editor.org/rfc/rfc7677)

Defer `SCRAM-SHA-256-PLUS` to a later lot. On TLS with a supported certificate,
advertise PLUS before the base mechanism, validate the GS2 channel-binding
flag and compare `c=` to the header plus the RFC 5929 `tls-server-end-point`
leaf-certificate hash. Use its specified digest selection and test the `y`
downgrade check when PLUS is offered. Advertise only the base mechanism on
plaintext. [RFC 5929](https://www.rfc-editor.org/rfc/rfc5929#section-4)

## Failure handling and bounds

| Condition | Response |
| --- | --- |
| Wrong password, unknown login or incorrect validly encoded proof | `28P01` · `password authentication failed for user "<user>"` |
| Missing or empty startup user | `28000` · `no PostgreSQL user name specified in startup packet` |
| Plaintext refused | `28000` · `pgwire access rejected for user "<user>", database "<database>", no encryption` |
| Invalid startup length, malformed startup or unexpected frame | `08P01` · `invalid length of startup packet` or `invalid startup packet layout` for startup, `invalid message format` for framing |
| Malformed SCRAM attributes, invalid nonce/binding or wrong SASL stage | `08P01` · `invalid SCRAM response` |

Write one `FATAL` ErrorResponse with severity, SQLSTATE and primary message
when a PostgreSQL transport is available. Bound and escape echoed identities.
Close on failure, EOF, elapsed deadline or failed TLS negotiation.

Check lengths before allocation. Cap untagged startup packets at 10,000 bytes
including length and tagged SASL frames at 8 KiB including length (excluding
tag). Limit the client nonce to 256 printable RFC nonce bytes. An absolute
10-second startup deadline starts at accept and covers SSL probes, TLS
handshake, startup parsing and SASL through the AuthenticationOk flush. Attach
the SQL session afterward and use the existing query/COPY limits. Log only
stage, SQLSTATE or a fixed reason and peer address. Exclude passwords, verifier
records, nonce/proof data, raw startup parameters, key contents and parser input.

## Tests and release gates

- Rust unit tests replay RFC 7677 `3 byte-for-byte through proof and server
  signature verification and check RFC 5802 transcript and GS2 rules. Use fixed
  nonce injection only in tests. Check dummy challenge shape and stability,
  malformed verifiers and permission/read errors where portable.
- Rust wire tests cover bounds, incomplete startup and TLS/SASL timeouts,
  repeat negotiations, pre-auth SQL refusal, wrong state/tag, malformed
  attributes, wrong nonce/binding, failed TLS with no plaintext continuation,
  and the absence of startup success or SQL execution after a failure. Exercise
  both COPY entry points over TLS, including an extended transaction and Sync.
- Extend [SQL parity](../../tests/parity/sql-smoke.test.ts) using the existing
  `pg` 8.23.1 driver, a temp verifier file, isolated pgwire/health/admin ports and test-only
  certificate fixtures. Use `pg` for authenticated plaintext and TLS connections,
  wrong/unknown credentials (`28P01`), `disable` refused (`28000`), `require`
  without TLS, and CA/hostname validation. For `prefer`, test TLS success with
  `pg` and verify `N` followed by a plain StartupMessage on the same socket with
  a Node wire probe. The pinned driver closes on `N` in its TLS path. Keep the
  typed schema smoke and verify a parameterized query on the encrypted connection.
  [Pinned driver negotiation](https://unpkg.com/pg@8.23.1/lib/connection.js)
- Mount a disposable verifier for the unprivileged exact-image SQL checks before
  and after restart. Provision verifier files and client credentials for existing
  deployments and smoke/benchmark launchers before upgrading. Provision the
  certificate and key before selecting `require`. Missing verifiers stop startup.

## Implementation lots and BRANCH.md scope

Each row is an ordered lot budgeted at at most about 150 changed lines. Use
`BRANCH.md` for the checklist and keep the dependency, lockfile and generated
SBOM changes atomic. The paths under `pgwire/` below are new Rust modules.

| Lot | Change and files | Make gate |
| --- | --- | --- |
| 0 | Declare scope and exceptions in `BRANCH.md` | `make scope-check` |
| 1 | Declare the locked dependencies in `crates/opendb-node/Cargo.toml`, refresh `Cargo.lock` and `admission/sbom/cargo.cdx.json` | `make cargo-update CRATES=--workspace`, then `make sbom check-admission build` |
| 2 | Generalize session I/O and flush response writes in `pgwire.rs` | `make test-node` |
| 3 | Parse and bound startup packets, add fixed fatal responses and deadline in `pgwire.rs` and `pgwire/startup.rs` | `make test-node` |
| 4 | PEM loading and validation in `pgwire/tls.rs`, config flags in `config.rs` | `make test-node` |
| 5 | Wire TLS and plaintext policy into `main.rs` and `pgwire.rs` | `make test-node poc-musl` |
| 6 | Parse and validate the verifier file in `pgwire/verifiers.rs`, add config in `config.rs` | `make test-node` |
| 7 | SCRAM crypto, dummy verifier and RFC vector in `pgwire/scram.rs` | `make test-node` |
| 8 | SASL initial message and GS2 parsing in `pgwire/scram/first.rs` | `make test-node` |
| 9 | SASL final response and validation in `pgwire/scram/final_message.rs` | `make test-node` |
| 10 | Gate startup and load verifiers in `main.rs`, `pgwire.rs` and `pgwire/startup.rs`, wire Rust test-only trust | `make test-node lint` |
| 11 | Node fixture and existing parity setup in `tests/parity/pgwire-fixtures.ts` and `tests/parity/sql-smoke.test.ts`, use the normal binary | `make check-ts` |
| 12 | Port the existing SQL smoke transport to `pg` in `tools/pgwire-smoke.ts`, preserving SQL assertions | `make vitest` |
| 13 | Add the TLS/SCRAM matrix and negative client cases in `tests/parity/pgwire-auth.test.ts` and `tests/parity/fixtures/pgwire/` | `make check-ts vitest` |
| 14 | Add TLS wire and COPY regression cases in `pgwire/startup/tests.rs` and `pgwire.rs` | `make test-node` |
| 15 | Mount the fixture and authenticate the restart probe in `tools/image-integration.sh` | `make image-integration` |
| 16a | Use the existing `pg` driver in `tools/pgwire-exec.ts` for configured credentials | `make check-ts` |
| 16b | Remove superseded TCP helpers from `tools/pgwire-exec.ts` | `make check-ts` |
| 16c | Wire the verifier mount and client settings through the local DB recipes in `Makefile` | With test credentials, run `make db-up`, `make db-query SQL="SELECT 1"` and `make db-down` separately |
| 17 | Confirm deployment handoff, then run final gates and update `BRANCH.md` | `make check image-receipt verify-image-receipt` |
| Later | Add and test PLUS in `pgwire/tls.rs`, `pgwire/scram/` and parity tests. Split digest handling and wire validation into separate lots | `make test-node vitest` |

Use the [branch template](../../plan/BRANCH_TEMPLATE.md). Keep Make-only and
zero Python. Check scope before each implementation commit.
[Project rules](../../rules/MASTER.md)

- **Allowed Paths** include `BRANCH.md`, this design, `.h2a/DESIGN-REPORT.md`
  if tracked, `crates/opendb-node/src/{main,config,pgwire}.rs` (enumerate each),
  `crates/opendb-node/src/pgwire/**`, the parity files and fixture directory
  listed above, `tools/pgwire-{smoke,exec}.ts` (enumerate both), and
  `tools/image-integration.sh`.
- **Forbidden Paths** include workspace `Cargo.toml`, `Dockerfile*`,
  `docker-compose*.yml`, `rust-toolchain.toml`, `.github/workflows/**`,
  `.githooks/**`, `tools/check-attribution.sh`, `LICENSE` and deployment
  manifests. Role/catalog and storage changes belong to other work.
- **Conditional Paths** include the node manifest, `Cargo.lock`,
  `admission/sbom/cargo.cdx.json` and `Makefile`.
  Declare `BR01-EX1` in the Feedback Loop for the node manifest, lockfile and
  SBOM to record the already locked crypto crates as direct dependencies.
  Impact is the node dependency graph and static musl build. Roll back the
  dependency and associated code together and regenerate the SBOM.
  Declare `BR01-EX2` for the two local DB recipes to pass configuration.
  Impact is local Docker mounts and client settings. Revert both recipes and
  the corresponding client change together with the local workflow cutover.
