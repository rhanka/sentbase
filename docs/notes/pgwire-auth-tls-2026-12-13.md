# ODB-PLAT-01 · pgwire authentication and TLS

Add SCRAM-SHA-256 and TLS for PostgreSQL protocol 3.0. Authenticate before
attaching the existing SQL session. Keep simple and extended queries, COPY
(including `collect_copy_data` and Sync recovery), and per-connection transaction
and portal state on the negotiated stream. ODB-PLAT-02 owns SQL authorization.
[pgwire.rs](../../crates/opendb-node/src/pgwire.rs) · [Phase B](../roadmap/phase-b-sequencing-2026.md)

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
    P-->>C: AuthenticationSASLFinal, AuthenticationOk (flushed)
    alt SQL session attaches
        P-->>C: ParameterStatus, ReadyForQuery
    else Attach fails or times out
        P-->>C: FATAL 08006, close
    end
```

## Transport and startup

- Configure `--pgwire-tls-cert`, `--pgwire-tls-key` and `--pgwire-tls-mode`
  through flags or the corresponding `OPENDB_PGWIRE_TLS_{CERT,KEY,MODE}`
  variables. Mode `allow` (default) supports either transport. Mode `require`
  requires a certificate pair and refuses plaintext StartupMessage before SASL.
  Load configuration before binding either standalone or Raft listeners.
- Use locked `tokio-rustls` 0.26.4 (MIT OR Apache-2.0), defaults off with
  `ring,tls12`. Use re-exported `rustls` 0.23.46 (Apache-2.0 OR ISC OR MIT)
  with its explicit `ring` provider, TLS 1.2/1.3, and no client certificates.
  Declare locked `rustls-pki-types` 1.14.1 (MIT OR Apache-2.0) directly with
  defaults off and `std` (which enables `alloc`). Validate every PEM block in
  both files before binding. Scan raw boundaries through EOF, requiring exact
  matching BEGIN/END labels, base64 payload lines, and only blank lines outside
  blocks. Accept LF and CRLF. Reject unknown or misplaced labels, malformed
  boundaries, stray text and legacy encryption headers. The certificate file
  contains one or more `CERTIFICATE` blocks, leaf first. The key file contains
  exactly one `PRIVATE KEY`, `RSA PRIVATE KEY` or `EC PRIVATE KEY` block
  (unencrypted PKCS#8, PKCS#1 or SEC1). Decode each isolated block with
  `CertificateDer::from_pem_slice` or `PrivateKeyDer::from_pem_slice` via
  `rustls_pki_types::pem::PemObject`. Use `with_single_cert` to check the key
  and leaf match. Reject partial configuration and propagate read/decode errors.
  Test valid keys mixed with certificates or unknown labels, and chains with
  a non-certificate section.
  [PemObject API](https://docs.rs/rustls-pki-types/1.14.1/rustls_pki_types/pem/trait.PemObject.html)
- Validate the length of SSLRequest (code `80877103`) and GSSENCRequest
  (`80877104`) as exactly eight bytes including length. Use a raw socket for
  each probe, at most once per kind, allowing either order after `N`. Reply
  `N` to GSS and to SSL when TLS is unavailable. With TLS configured, flush
  `S` before transferring the socket to rustls without read-ahead. After
  `S`, handshake failure closes the socket. Reject probes within TLS.
- A well-formed 16-byte CancelRequest (code `80877102`) closes silently,
  including after a probe or inside TLS. Invalid lengths use the startup
  framing error path. Query cancellation, BackendKeyData and direct TLS
  remain out of scope.
- Require complete NUL-terminated UTF-8 key/value pairs and one final NUL in
  protocol 3.0 StartupMessage. Require one nonempty `user` (up to 63 UTF-8
  bytes) for exact lookup. Accept any well-formed `database` value, including
  empty or different from `user`. Use the database value only in plaintext
  refusal text and default that display value to `user` when absent. Accept
  well-formed extra parameters.
- Set TCP_NODELAY and capture the peer before adapting the stream. Use a
  common `AsyncRead + AsyncWrite + Unpin + Send` trait object for framing,
  authentication and the query loop. Flush each server response batch before
  another blocking read or a terminal close, including negotiation, Sync,
  errors and CopyInResponse.
  [PostgreSQL startup flow](https://www.postgresql.org/docs/16/protocol-flow.html) · [Tokio rustls flushing](https://docs.rs/tokio-rustls/0.26.4/tokio_rustls/)

## Verifiers and provisioning

Use a static verifier file to keep startup independent of catalog recovery.
`--pgwire-verifier-file` / `OPENDB_PGWIRE_VERIFIER_FILE` names a JSON secret of
at most 1 MiB. It contains a common integer `iterations` (4,096 to 100,000
inclusive, within the default limit of the pinned Node `pg` 8.23.1 client),
a 32-byte random base64 `dummy_key`, and a nonempty `users` array of
`{user, verifier}` records. A verifier has PostgreSQL's
`SCRAM-SHA-256$iterations:salt$StoredKey:ServerKey` form with standard base64,
a 16-byte salt and two 32-byte keys. Require each embedded iteration count to
equal the common count before binding. Use this validated count for both real
and dummy challenges. Reject missing, empty or oversized files, duplicate
users, invalid records and unknown fields. Give loader errors fixed messages.

Check metadata on the opened file descriptor before reading. Require regular
files for the verifier and TLS private key. On Unix reject any group or
other permission bits and use owner-readable `0400` or `0600` with the runtime
UID. On other platforms, set the equivalent owner-only ACL when provisioning.
Mount the secrets read-only, identically on replicas. Rotate by replacing a
staged file and restarting. Keep lookup independent of the source.
[PostgreSQL password storage](https://www.postgresql.org/docs/16/catalog-pg-authid.html)

Provide `make pgwire-verifier VERIFIER_OUT=<path>` in the pinned Node toolchain.
Consume a JSON array of `{user, password_b64}` from private stdin. Use an
optional common `VERIFIER_ITERATIONS` (default 4,096) with the loader's
inclusive range. Apply the loader's file and username limits. Derive StoredKey
and ServerKey with Node crypto PBKDF2-HMAC-SHA-256, HMAC and SHA-256, with a
fresh 16-byte salt per user and a fresh dummy key per file.

Require a nonempty decoded password consisting entirely of bytes `0x20`–`0x7E`
(printable ASCII, including space). Preserve every byte, including leading
and trailing spaces. Full SASLprep and pinned `pg`'s partial SASLprep both
leave these bytes unchanged, so the generator uses them directly. Reject
empty input, controls, DEL and non-ASCII bytes, including invalid UTF-8 and
Unicode text that would normalize to ASCII. The generator and first-party
Node clients share the check, with clients validating UTF-8 bytes before
connecting. Pass configured passwords as exact strings. When a password is
omitted, supply an explicit `pg` password callback that fails with a fixed
diagnostic if invoked. This keeps the pre-cutover passwordless gates working
and prevents implicit `PGPASSWORD` or `.pgpass` fallback. Unicode passwords
and PostgreSQL's raw-byte SASLprep fallback are outside the supported domain.
The server sees proofs and verifier records, so externally provisioned
records must follow the same password contract. Re-provision credentials
outside this domain or above the iteration cap before use with these clients.

Atomically publish the complete JSON to a fresh path under the toolchain's
workspace mount with mode `0600`. Exit with fixed diagnostics and keep
credentials and verifiers off arguments, stdout and stderr. Fixtures import the
same generator and use disposable credentials. Test fixed-salt RFC output,
password byte preservation and rejection, iteration bounds, and private output
permissions before using the generator in parity, image or operator workflows.
[PostgreSQL SASL normalization](https://www.postgresql.org/docs/16/sasl-authentication.html) · [RFC 4013](https://www.rfc-editor.org/rfc/rfc4013)

## SCRAM exchange

1. Use the startup username even when the client's SCRAM `n=` is empty or a
   placeholder. Send `AuthenticationSASL` (`R/10`) with the NUL-terminated
   `SCRAM-SHA-256` name and list terminator. Read `SASLInitialResponse` (`p`)
   with the selected mechanism and an exact, nonnegative initial length.
   Accept GS2 `n,,` and `y,,`. Reject authzid, unsupported mandatory extensions
   and duplicate attributes.
2. Send `AuthenticationSASLContinue` (`R/11`) with `r=…,s=…,i=…`. Append at
   least 18 random bytes in base64 to a nonempty RFC nonce of at most 256
   printable bytes. Derive a stable per-user dummy salt and keys from
   `dummy_key` by domain-separated HMAC-SHA-256 on both paths. Advertise the
   same salt length and iteration count for known and unknown users.
3. Read `SASLResponse` (`p`), require exact nonce equality and `c=` encoding
   of the original GS2 header, and decode an exact 32-byte proof. Preserve the
   original client-first-bare, server-first and client-final-without-proof
   bytes in AuthMessage. Recover ClientKey via proof XOR HMAC(StoredKey,
   AuthMessage) and compare its SHA-256 with StoredKey in constant time.
   Combine proof validity and account presence after verification. Use the
   locked `ring` 0.17.14 (Apache-2.0 AND ISC), `subtle` 2.6.1 (BSD-3-Clause)
   and `base64` 0.22.1 (MIT OR Apache-2.0). PBKDF2 runs during provisioning.
4. Send `AuthenticationSASLFinal` (`R/12`) with
   `v=base64(HMAC(ServerKey, AuthMessage))`, followed by `AuthenticationOk`
   (`R/0`). Flush the batch, attach `Session`, then send the existing
   ParameterStatus and ReadyForQuery before SQL dispatch. Require SASL tags
   while authentication is in progress. Shipping binaries require SCRAM and
   a verifier file. Compile `Trust` only in Rust tests, with both bind and
   peer on loopback and the same valid StartupMessage requirement.
   [PostgreSQL SASL messages](https://www.postgresql.org/docs/16/sasl-authentication.html) · [RFC 5802](https://www.rfc-editor.org/rfc/rfc5802) · [RFC 7677](https://www.rfc-editor.org/rfc/rfc7677)

Defer SCRAM-SHA-256-PLUS and its `y` downgrade check. When added, advertise PLUS
first on supported TLS connections and verify `tls-server-end-point` against
the leaf certificate using the specified digest selection.
[RFC 5929](https://www.rfc-editor.org/rfc/rfc5929#section-4)

## Failures and resource limits

| Condition | Response |
| --- | --- |
| Wrong password, unknown login or incorrect well-formed proof | `28P01` · `password authentication failed for user "<user>"` |
| Missing or empty startup user | `28000` · `no PostgreSQL user name specified in startup packet` |
| Plaintext refused | `28000` · `pgwire access rejected for user "<user>", database "<database>", no encryption` |
| Well-framed selection of an unadvertised SASL mechanism | `28000` · `unsupported SASL mechanism` |
| Invalid startup length, malformed startup or unexpected frame | `08P01` · fixed startup length, layout or frame diagnostic |
| Malformed SASL fields, invalid nonce or binding, wrong SASL stage | `08P01` · `invalid SCRAM response` |
| SQL session attachment failure or timeout after AuthenticationOk | `08006` · `could not attach SQL session` |

Send one FATAL with severity, SQLSTATE and primary text on the applicable
PostgreSQL transport. Bound and escape identities in responses. Close silently
on EOF, valid CancelRequest, pre-auth deadline or failed TLS negotiation.

- Reject lengths before allocation. Cap startup at 10,000 bytes and SASL
  frames at 8 KiB, both including length and excluding any tag. Start a
  single absolute 10-second deadline at accept through the AuthenticationOk
  flush. Before spawning, acquire one of 64 per-listener pre-auth permits
  with `try_acquire_owned`. Close excess sockets immediately, without
  queuing work, negotiating or emitting per-rejection logs. Release on
  success at the flush boundary, or on every other exit by dropping the permit.
  A loopback flood test holds a small injected cap with stalled clients,
  checks prompt closure of excess connections and verifies admission after
  timeout/failure and that authenticated sessions hold no permits.
- At the listener boundary map all pre-auth errors to a fixed enum before
  logging, including I/O, TLS, framing, policy, credentials, timeout and
  cancelled outcomes. Emit only a static reason and peer. Keep anyhow chains
  and client-facing text outside that event. Test captured tracing with
  sentinels in parser input and an error chain, and assert only reason and
  peer appear. Install this boundary before strict parsing or SASL.
- Give attachment a separate 10-second deadline after the auth flush. On
  error or timeout, best-effort flush the fixed FATAL within one second and
  close without ParameterStatus, ReadyForQuery or SQL. Time-bound the await
  and check the deadline again before accepting a result from replay. A
  non-yielding replay poll that overruns delays the error until that poll
  returns. Test post-auth frame order and close with injected attachment
  failures and stalls. The existing query and COPY limits apply after ReadyForQuery.

## Client and release gates

| libpq `sslmode` | TLS configured, `allow` | TLS absent, `allow` | TLS configured, `require` |
| --- | --- | --- | --- |
| `require` | TLS and SCRAM | Server refuses TLS, client fails | TLS and SCRAM |
| `prefer` | TLS and SCRAM | Client falls back to plaintext SCRAM | TLS and SCRAM |
| `disable` | Plaintext SCRAM | Plaintext SCRAM | Plaintext refused with `28000` |

Run all nine cells using `psql` from the already pinned PostgreSQL 16 image
(`L03_PG_IMAGE`) in `make image-integration` against the exact node image on
its isolated test network. Use `gssencmode=disable`, `channel_binding=prefer`,
a clean client home, a finite connect timeout and fixture credentials.
Success runs `SELECT 1` and checks `psql`'s `\conninfo` for the expected TLS
status. Failures assert exit status and the expected TLS-unavailable or
plaintext-refusal diagnostic. A raw probe proves the SSL
`N` then StartupMessage sequence and the wire test asserts `28000`. Exercise
both GS2 forms in Rust and over authenticated plaintext and TLS with the
pinned `pg` 8.23.1 driver (`enableChannelBinding: true` for TLS).
[libpq SSL modes](https://www.postgresql.org/docs/16/libpq-ssl.html) · [Pinned driver SCRAM](https://unpkg.com/pg@8.23.1/lib/crypto/sasl.js)

With the normal binary and pinned `pg` defaults, authenticate and query using
a generated verifier at exactly 100,000 iterations. Check that 100,001 fails
generation and that a verifier file carrying that count in both places fails
node startup before bind. Use a literal printable-ASCII fixture with boundary
spaces and punctuation for authenticated `pg` and `psql` tests at the default
count. Assert the generator and first-party Node clients reject Unicode such as
`Ａא` (full SASLprep rejects the bidi mix, while `pg` maps it to `Aא`) and
`Ａ` (which would normalize to `A`).

Keep typed SQL parity on the normal binary. Verify CA and hostname checks and
a parameterized query with `pg`. Exercise simple and extended COPY over TLS,
including a transaction and Sync. Check unknown and wrong credentials with
`28P01`, malformed startup/SASL, no SQL or startup success after failure, and
no plaintext retry after a failed TLS handshake. Keep the authenticated
exact-image SQL write/read and restart recovery probe under the image's
unprivileged user. Copy the disposable verifier and private key into owner-only
runtime files before mounting them read-only with that user's ownership.

Provision verifier files and client credentials for deployments, smoke and
benchmark launchers before upgrading. Provision the certificate and key
before selecting `require`. Missing verifiers stop shipping node startup.

## Implementation order and scope

The branch plan (`BRANCH.md` of PR #92, removed at merge) owned ordered file changes and Make gates.
Each implementation lot targets about 150 changed lines including tests.
Refresh dependency manifests, lockfile and applicable generated SBOM
atomically, with no unrelated resolution or generated changes.

- Reconcile with the current `origin/main` before resuming implementation.
  Preserve the completed Lots 2a and 2b and rerun their gates after integration.
- Lot 1 refreshes only the `opendb-node` package entry from the current Cargo
  lock. Its guard reconstructs the expected lock from the pre-lot revision
  using exactly the five new dependency edges (`base64 0.22.1`, `ring`,
  `rustls-pki-types`, `subtle`, `tokio-rustls`) and compares the whole file.
  Run a locked build and regenerate and verify the SBOM afterward. Keep
  all versions, checksums and other package entries byte-identical.
- Lot 2a covers the server signatures and Lot 2b covers flush sites. The
  reviewed `pgwire.rs` has 42 `&mut TcpStream` signatures (23 server, 19
  client-test) and 36 `.write_all(` calls (20 server, 16 client-test). Change
  server signatures first on TCP (about 55–75 changed lines), then route
  server write batches through write-and-flush (about 50–75 changed lines).
  Leave test client types and writes as TCP. Move raw TLS ownership in Lot 5a.
- Lot 3b lands strict startup parsing, loopback test-only Trust and the
  corrected shared Rust StartupMessage fixture together. The new cap and
  safe logs have independent gates. Prepare the credential generator and
  every existing gated client before enabling shipping SCRAM. Before that
  cutover, the existing shipping path remains transitional with no new
  production trust switch. Subsequent lots add the authenticated matrix.
- Use the declared BR01-EX1/EX2 exceptions for the scoped dependency,
  Make and SBOM changes. Enumerate new generator and test paths in the branch
  scope. Work Make-only with zero Python and check scope before each commit.
  [Branch template](../../plan/BRANCH_TEMPLATE.md) · [Project rules](../../rules/MASTER.md)
