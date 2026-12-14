# Feature: pgwire authentication and TLS (ODB-PLAT-01)

## Objective
Add PostgreSQL SSLRequest negotiation with TLS and SCRAM-SHA-256 authentication to the pgwire server,
following `docs/notes/pgwire-auth-tls-2026-12-13.md`.

## Scope / Guardrails
- Scope limited to pgwire startup, TLS, SCRAM, node configuration and the listed tooling and tests.
  Roles, GRANT and catalog changes belong to ODB-PLAT-02.
- Use Make in worktree `tmp/plat01`. Run `make scope-check` and commit via `make commit` with hooks.
- Keep all new text in English. Use zero Python and no AI attribution. Keep pgrust code outside
  the design and implementation.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**
  - `BRANCH.md`
  - `docs/notes/pgwire-auth-tls-2026-12-13.md`
  - `.h2a/DESIGN-R2-REPORT.md` (local ignored report)
  - `.h2a/DESIGN-R3-REPORT.md` (local ignored report)
  - `crates/opendb-node/src/main.rs`
  - `crates/opendb-node/src/config.rs`
  - `crates/opendb-node/src/pgwire.rs`
  - `crates/opendb-node/src/pgwire/startup.rs`
  - `crates/opendb-node/src/pgwire/startup/tests.rs`
  - `crates/opendb-node/src/pgwire/secret_file.rs`
  - `crates/opendb-node/src/pgwire/tls.rs`
  - `crates/opendb-node/src/pgwire/verifiers.rs`
  - `crates/opendb-node/src/pgwire/scram.rs`
  - `crates/opendb-node/src/pgwire/scram/first.rs`
  - `crates/opendb-node/src/pgwire/scram/final_message.rs`
  - `tests/parity/pgwire-fixtures.ts`
  - `tests/parity/sql-smoke.test.ts`
  - `tests/parity/pgwire-auth.test.ts`
  - `tests/parity/pgwire-verifier.test.ts`
  - `tests/parity/fixtures/pgwire/ca.pem`
  - `tests/parity/fixtures/pgwire/server-cert.pem`
  - `tests/parity/fixtures/pgwire/server-key.pem`
  - `tools/check-pgwire-lock.mjs`
  - `tools/pgwire-verifier.ts`
  - `tools/pgwire-verifier-cli.ts`
  - `tools/pgwire-smoke.ts`
  - `tools/pgwire-exec.ts`
  - `tools/image-integration.sh`
  - `tools/image-pgwire-libpq.sh`
  - `deploy/k8s/base/statefulset.yaml` (BR01-EX4)
  - `deploy/k8s/README.md` (BR01-EX4)
  - `crates/opendb-operator/src/crd.rs` (BR01-EX4)
  - `crates/opendb-operator/src/main.rs` (BR01-EX4)
  - `tools/check-manifests.ts` (BR01-EX4)
  - `tests/cluster/manifests.test.ts` (BR01-EX4)
  - `tools/pgwire-run.ts` (BR01-EX4)
  - `tools/k3s-smoke.ts` (BR01-EX4)
  - `tests/cluster/k3s-smoke.test.ts` (BR01-EX4)
  - `tools/sentropic-poc/smoke.ts` (BR01-EX4)
  - `tools/sentropic-poc/real-smoke.ts` (BR01-EX4)
  - `tools/sentropic-poc/seed-poc.ts` (BR01-EX4)
  - `tools/sentropic-poc/migrate-poc.ts` (BR01-EX4)
  - `tools/sentropic-poc/http-poc.ts` (BR01-EX4)
  - `tools/sentropic-poc/bench-poc.ts` (BR01-EX4)
  - `tools/sentropic-poc/bench-concurrent.ts` (BR01-EX4)
  - `tools/bench/jsonb.ts` (BR01-EX4)
  - `tools/bench/alter-then-select.ts` (BR01-EX4)
  - `tools/bench/fk-insert-delete.ts` (BR01-EX4)
  - `tools/pgbench-runner.ts` (BR01-EX4)
  - `tests/tools/pgbench-runner.test.ts` (BR01-EX4)
- **Forbidden Paths (must not change in this branch)**
  - `Cargo.toml`
  - `Dockerfile*`
  - `docker-compose*.yml`
  - `rust-toolchain.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `tools/check-attribution.sh`
  - `LICENSE`
  - `deploy/**` outside the BR01-EX4 paths listed under Allowed Paths
- **Conditional Paths (allowed only with explicit exception)**
  - `crates/opendb-node/Cargo.toml` (BR01-EX1)
  - `Cargo.lock` (BR01-EX1)
  - `admission/sbom/cargo.cdx.json` (BR01-EX1)
  - `Makefile` (BR01-EX1, BR01-EX2)
- **Exception process**
  - Declare `BRxx-EXn` in the Feedback Loop with reason, impact and rollback before using a conditional path.

## Feedback Loop
- BR01-EX1 (declared) records already locked TLS and SCRAM dependencies and adds the narrow
  `pgwire-lock` Make gate. Impact is the node dependency graph, Cargo SBOM and static musl build.
  Roll back the dependency additions, guard and associated Rust code together and regenerate the SBOM.
  Record the crate licenses in the PR.
- BR01-EX2 (declared) covers `db-up` and `db-query` for the verifier mount and client credentials,
  the `pgwire-verifier` recipe and passing the existing `L03_PG_IMAGE` to the image gate.
  Impact is local Docker, offline verifier provisioning and libpq test coverage. Roll back the
  affected recipes together with their tools and call sites.
- BR01-EX4 (declared) covers the deployment and launcher verifier handoff: the k8s base StatefulSet
  Secret volume, staging init container, mount and env; the deployment README; the operator CRD
  Secret field and its use; the manifest checker and its tests; the k3s smoke plan and its test; and
  the shared launcher helper plus the POC, bench, pgbench and k3s launchers that hand it the verifier
  and client credentials.
  Reason: the Lot 14 cutover makes the verifier file mandatory, so a launcher or cluster manifest
  without it starts a node that refuses to bind. Impact: k8s base manifests, operator CRD contract,
  offline manifest checks and the manual POC/benchmark launchers. Rollback: revert the Lot 18
  commits; nothing outside those paths depends on them.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Design and declared scope**
  - [x] Record the design and exceptions. Run the branch harness in `tmp/plat01`.
  - [x] Obtain approval of the revised design before implementation.
- [x] **Lot 0a — Baseline reconciliation**
  - [x] Before the next implementation lot, integrate the current `origin/main` and verify it is
    an ancestor of the branch. Preserve the committed work and completed status of Lots 2a and 2b.
  - [x] Lot gate — rerun the branch harness, `make scope-check` and the Lots 2a/2b `make test-node` gates.
- [x] **Lot 1 — Direct edges to locked crates (BR01-EX1)**
  - [x] Pin the five locked versions and declared features in the node manifest. Populate the
    pre-lot cache with `make build` if needed. Add `make pgwire-lock` to refresh via offline,
    package-specific Cargo check against the existing lock and run `tools/check-pgwire-lock.mjs`.
    The guard accepts exactly the five added dependency lines in the `opendb-node` entry against
    `LOCK_BASE` (default `HEAD` before commit). Compare the full lockfile and reject other changes.
  - [x] Lot gate — `make pgwire-lock`, `make sbom`, `make check-admission build`. Verify Cargo SBOM
    drift is limited to its manifest input digest and new edges, and the npm SBOM is byte-identical.
- [x] **Lot 2a — Server stream signatures**
  - [x] In `pgwire.rs`, introduce the common I/O trait and convert 23 server signatures in framing,
    query, COPY and response writers. Exercise TCP throughout. Budget 55–75 changed lines.
  - [x] Lot gate — `make test-node`, including existing simple and extended COPY and Sync.
- [x] **Lot 2b — Server response flushes**
  - [x] In `pgwire.rs`, audit all 20 server writes and use one write-and-flush helper for response
    batches including SSL refusal, CopyInResponse and fatal close. Budget 50–75 changed lines.
  - [x] Lot gate — `make test-node`, including COPY clients that wait for CopyInResponse.
- [x] **Lot 3a — Fixed pre-auth log reasons**
  - [x] In `pgwire.rs` and `pgwire/startup.rs`, split the pre-auth result from session errors, map
    failures to a fixed reason enum before listener logging and remove pre-auth `%error` there.
    Flush AuthenticationOk at the pre-auth boundary. In `pgwire/startup/tests.rs`, capture tracing
    and assert marker input and chained errors stay out.
  - [x] Lot gate — `make test-node`, including the captured-log regression.
- [x] **Lot 3b — Strict startup, Rust fixture and test-only Trust**
  - [x] Land bounded parsing and fixed fatal responses in `pgwire/startup.rs` and `pgwire.rs` alongside
    the corrected shared `connect()` fixture and explicit `cfg(test)` loopback Trust selection.
    Cover missing/duplicate user, malformed lengths/layout, and a database different from the user
    in `pgwire/startup/tests.rs`. Keep the existing shipping path until Lot 14.
  - [x] Lot gate — `make test-node`, including all existing Rust wire tests and the strict cases.
- [x] **Lot 3c — Absolute pre-auth deadline**
  - [x] Start the deadline at accept in `pgwire.rs`, apply it through the AuthenticationOk flush and
    test incomplete startup and timeout closure in `pgwire/startup/tests.rs`. Reuse the deadline
    for TLS and SASL as those phases land.
  - [x] Lot gate — `make test-node`.
- [x] **Lot 3d — Pre-auth concurrency cap**
  - [x] In `pgwire.rs`, acquire a per-listener permit before spawning and immediately close excess
    sockets. Test saturation, prompt rejection, permit recovery after failure/timeout and the
    AuthenticationOk release boundary with a small injected cap in `pgwire/startup/tests.rs`.
  - [x] Lot gate — `make test-node`, including the loopback flood test.
- [x] **Lot 4a — Secret file permissions and test certificates**
  - [x] Add `pgwire/secret_file.rs` for regular-file and Unix owner-only checks on an open descriptor.
    Cover allowed/unsafe modes there and add disposable CA, certificate and key under
    `tests/parity/fixtures/pgwire/`, using compact ECDSA PEM fixtures valid for localhost and database.
  - [x] Lot gate — `make test-node`.
- [x] **Lot 4b — PEM and certificate validation**
  - [x] In `pgwire/tls.rs`, validate all raw PEM block boundaries and enforce each file's label
    allowlist before decoding isolated blocks with pinned `PemObject::from_pem_slice`. Use the
    explicit provider and copy the public test key into an owner-only temporary file before loading.
  - [x] Test a valid key with an appended certificate or a prepended unknown label, and a valid
    chain with a non-certificate block. Keep the bad-file, absent/extra/encrypted-key and mismatch cases.
  - [x] Lot gate — `make test-node`.
- [x] **Lot 5a — SSL upgrade and plaintext policy**
  - [x] In `pgwire.rs` and `pgwire/startup.rs`, handle the raw SSL decision and transfer socket
    ownership after `S`. Enforce `require` before auth. Verify SSL refusal and required TLS with
    explicit settings in `pgwire/startup/tests.rs`. Keep the listener default until Lot 5b.
  - [x] Lot gate — `make test-node`.
- [x] **Lot 5b — TLS configuration wiring**
  - [x] Add TLS flags and env settings in `config.rs`. Validate and pass one shared TLS configuration
    through `main.rs` and `pgwire.rs` for both node modes. Test invalid configuration before bind.
  - [x] Lot gate — `make test-node poc-musl`.
- [x] **Lot 5c — Special startup packets**
  - [x] Finish probe ordering, repeat and inside-TLS rejection and silent 16-byte CancelRequest
    handling in `pgwire/startup.rs`. In its tests assert `N` then startup on the same socket,
    silence on cancel and no plaintext retry after TLS handshake failure. Check that a stalled
    TLS handshake expires under the original accept deadline. Close a refused TLS peer cleanly:
    the FATAL is followed by a flushed `close_notify` instead of a bare drop.
  - [x] Lot gate — `make test-node`.
- [x] **Lot 6a — Verifier format**
  - [x] In `pgwire/verifiers.rs`, require a nonempty user list, valid keys and salts, unique users
    and exact iteration equality within 4,096–100,000 inclusive. Test malformed records, both range
    endpoints, 4,095 and 100,001, and a single mismatched iteration count.
  - [x] Lot gate — `make test-node`.
- [x] **Lot 6b — Verifier configuration and bounded loading**
  - [x] Add the verifier file setting in `config.rs` and the bounded loader in `pgwire/verifiers.rs`
    using `secret_file.rs`. Test empty, oversized and inaccessible files and unsafe Unix modes.
  - [x] Lot gate — `make test-node`.
- [x] **Lot 7a — Proof and server signature**
  - [x] In `pgwire/scram.rs`, implement constant-time proof verification and replay the RFC 7677
    section 3 transcript through the server signature in a unit test.
  - [x] Lot gate — `make test-node`.
- [x] **Lot 7b — Dummy challenge and server nonce**
  - [x] In `pgwire/scram.rs`, add nonce generation and the dummy derivation used on both lookup paths.
    Test the dummy challenge's stability, salt length and shared count.
  - [x] Lot gate — `make test-node`.
- [x] **Lot 8 — SASL initial message**
  - [x] In `pgwire/scram/first.rs`, bound the initial frame and validate mechanism, GS2 and required
    attributes. Test both GS2 flags, malformed fields and `28000` for an unadvertised mechanism.
  - [x] Lot gate — `make test-node`.
- [x] **Lot 9 — SASL final message**
  - [x] In `pgwire/scram/final_message.rs`, validate the raw transcript, nonce, binding and proof
    length. Test wrong stages and malformed, duplicate or mismatched attributes.
  - [x] Lot gate — `make test-node`.
- [x] **Lot 10a — Bounded SCRAM exchange**
  - [x] In `pgwire/startup.rs`, drive the SASL stages under the pre-auth deadline, writing success and
    fixed errors at the auth boundary. Test the exchange in `pgwire/startup/tests.rs` before enabling
    it in the normal binary. Assert refusal of pre-auth SQL, unknown/wrong credentials and SASL stalls.
  - [x] Lot gate — `make test-node`.
- [x] **Lot 10b — Post-auth session attachment**
  - [x] In `pgwire.rs` and `pgwire/startup.rs`, flush AuthenticationOk, attach under the separate
    deadline, then send ParameterStatus and ReadyForQuery. Inject attach failure and stall in
    `pgwire/startup/tests.rs` and assert one `08006`, closure and no session-ready frames.
  - [x] Lot gate — `make test-node`.
- [x] **Lot 11a — Supported provisioning inputs**
  - [x] In `tools/pgwire-verifier.ts`, define the shared nonempty printable-ASCII byte check and
    validate the inclusive 4,096–100,000 count range. In `tests/parity/pgwire-verifier.test.ts`,
    test space and punctuation preservation, invalid UTF-8, controls, DEL and Unicode normalization
    cases. Accept both iteration endpoints and reject 4,095 and 100,001.
  - [x] Lot gate — `make check-ts vitest`.
- [x] **Lot 11b — Reusable verifier derivation**
  - [x] In `tools/pgwire-verifier.ts`, generate records and whole files with Node crypto from the
    validated password bytes. In `tests/parity/pgwire-verifier.test.ts`, cover the RFC vector,
    matching iteration counts and independent salts.
  - [x] Lot gate — `make check-ts vitest`.
- [x] **Lot 11c — Operator entry point (BR01-EX2)**
  - [x] In `tools/pgwire-verifier-cli.ts` and `Makefile`, use private stdin and publish to a fresh
    owner-only output file. Test mode, readback and safe failure with disposable inputs.
  - [x] Lot gate — `make pgwire-verifier` with disposable inputs, then `make check-ts vitest`.
- [x] **Lot 12a — SQL smoke client cutover**
  - [x] In `tools/pgwire-smoke.ts`, route the existing SQL assertions through `pg` and parameterize
    credentials. Validate configured passwords before connecting and use the explicit missing-password
    callback for the pre-cutover gate. Preserve text results and assert SQLSTATE via the driver.
  - [x] Lot gate — `make check-ts vitest`, including typed SQL parity against the normal binary.
- [x] **Lot 12b — SQL smoke helper removal**
  - [x] Remove the superseded startup and framing helpers in `tools/pgwire-smoke.ts`.
  - [x] Lot gate — `make check-ts vitest`.
- [x] **Lot 12c — SQL parity credential fixture**
  - [x] Create the bounded fixture launch/provisioning helpers in `tests/parity/pgwire-fixtures.ts`.
    Reuse the generator, isolated pgwire/health/admin ports and private temp files in
    `tests/parity/sql-smoke.test.ts`. Supply verifier path and matching client credentials.
  - [x] Lot gate — `make check-ts vitest`.
- [x] **Lot 13a — Image credential fixture**
  - [x] Use the shared generator via `tools/image-integration.sh`. Stage the fixture in a disposable
    volume owned by the image's `opendb` user, mount read-only and exercise the `pg` write/read and
    restart probes with the matching password and existing health and receipt assertions.
  - [x] Lot gate — `make image-integration`.
- [x] **Lot 13b — Local DB client cutover**
  - [x] In `tools/pgwire-exec.ts`, switch configured credential handling and output to `pg` while
    preserving the existing output contract. Validate configured passwords before connecting and
    use the explicit missing-password callback for the pre-cutover gate.
  - [x] Lot gate — `make check-ts` and `make db-up`, `make db-query SQL="SELECT 1"` and `make db-down`.
- [x] **Lot 13c — Local DB client helper removal**
  - [x] In `tools/pgwire-exec.ts`, delete superseded raw helpers.
  - [x] Lot gate — `make check-ts` and `make db-up`, `make db-query SQL="SELECT 1"` and `make db-down`.
- [x] **Lot 13d — Local DB verifier mount (BR01-EX2)**
  - [x] Forward the prepared owner-readable verifier mount and client credentials through `db-up`
    and `db-query`. Use a disposable verifier for this gate and the post-cutover DB check.
  - [x] Lot gate — `make db-up`, `make db-query SQL="SELECT 1"` and `make db-down`.
- [x] **Lot 14 — Shipping SCRAM cutover**
  - [x] In `main.rs`, `pgwire.rs` and `pgwire/startup.rs`, require verifier loading before binding
    in both startup modes and enable SCRAM by default. Leave Rust Trust loopback and test-only.
    Test startup refusal with a missing or invalid file in `tests/parity/sql-smoke.test.ts`.
  - [x] Lot gate — `make test-node lint vitest image-integration` and the authenticated
    `make db-up`, `make db-query SQL="SELECT 1"`, `make db-down` sequence.
- [x] **Lot 15a — Authenticated Node matrix**
  - [x] In `tests/parity/pgwire-auth.test.ts`, test plaintext and TLS, 28P01, 28000, TLS without a
    server certificate, CA and hostname checks, and a parameterized query. Keep server starts
    and owner-only key files isolated through `tests/parity/pgwire-fixtures.ts`.
  - [x] Authenticate and query with pinned `pg` defaults at 100,000 iterations. Assert that 100,001
    fails generation and that a file with both counts set to 100,001 stops the node before bind.
    At the default count, authenticate with a printable-ASCII password including leading/trailing
    spaces and punctuation. Assert generation and both first-party clients reject the Unicode
    normalization cases before deriving or connecting.
  - [x] Lot gate — `make check-ts vitest`.
- [x] **Lot 15b — TLS COPY regressions**
  - [x] In `pgwire/startup/tests.rs` and `pgwire.rs`, cover simple and extended COPY on the common
    TLS stream, including CopyInResponse, an extended transaction and Sync recovery.
  - [x] Lot gate — `make test-node`.
- [x] **Lot 16 — libpq matrix in the exact-image gate (BR01-EX2)**
  - [x] Pass the existing PostgreSQL image pin through `Makefile` and call
    `tools/image-pgwire-libpq.sh` from `tools/image-integration.sh`. Run `psql` across three server
    configurations and all three client sslmodes. Assert `\conninfo` TLS status and expected rejection
    cause. Use fresh per-configuration data volumes, the existing isolated network, certificate
    fixtures and a disposable verifier for a literal password with boundary spaces and punctuation
    at the default count. Record matrix success only after all nine cells pass.
  - [x] Lot gate — `make image-integration`, covering all nine libpq cells and restart recovery.
- [x] **Lot 17 — Final validation**
  - [x] Confirm credential/mount handoff for deployments and smoke/benchmark launchers.
  - [x] Lot gate — `make check`, `make image-receipt`, `make verify-image-receipt` and
    `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`.
  - [ ] Use this branch plan as the PR body. Require green CI and owner sign-off, then remove
    `BRANCH.md` in the last commit before merge.
- [x] **Lot 18 — Deployment and launcher verifier handoff (BR01-EX4)**
  - [x] Declare the lot and BR01-EX4 with the exact `deploy/**` and `tools/**` paths it covers.
  - [x] Mount the verifier as a read-only Secret copy the owner-only loader accepts: a staging init
    container writes an owner-readable 0400 file for the pod's runtime UID, the node gets
    `OPENDB_PGWIRE_VERIFIER_FILE`, and clients read their password from a second Secret.
  - [x] Document both Secret names and keys in `deploy/k8s/README.md`, and extend
    `tools/check-manifests.ts` and its tests to require the handoff and refuse a credential literal.
  - [x] Add the optional verifier Secret field to the cluster CRD with its documented default name.
  - [x] Add one shared launcher helper that derives a disposable verifier under the run's own
    worktree temp directory, and cut the POC, bench, pgbench and k3s launchers over to it.
  - [x] Lot gate — `make check-ts vitest`, `make lint`, `make test-node`, `make test`,
    `make check-manifests`, `make scope-check`, `make check-no-python` and `make check`.
- [x] **Lot 19 — Review round 1 hardening**
  - [x] Record the lot. Paths stay within the declared Allowed Paths and the existing
    BR01-EX2/BR01-EX4 exceptions; no new path is introduced.
  - [x] Item 1 — `end_connection` flushes then shuts the TLS session down cleanly (bounded),
    like the pre-auth refusals; test a post-auth framing error over TLS sees FATAL then clean EOF.
  - [x] Item 2 — run the same dummy derivation on the known-user path as on the unknown path;
    structural test that both paths perform the same derivation.
  - [x] Item 3 — `tools/image-pgwire-libpq.sh` passes `PGPASSWORD` as a docker pass-through
    (`-e PGPASSWORD` with the value only in the child env), never `-e PGPASSWORD=value` in argv.
  - [x] Item 4 — k8s verifier init container runs as UID/GID 10001 (no root, no privilege
    escalation, drop all capabilities, read-only root filesystem); `tools/check-manifests.ts`
    and its tests require the non-root staging.
  - [x] Item 5 — README documents Secret rotation (rotate both Secrets together, then restart
    the pods); `tools/k3s-smoke.ts` restarts the pods after applying new Secrets.
  - [x] Item 6 — end-to-end GS2 `y,,` test over TLS against a server that does not advertise
    PLUS, plus a `pg` client test with `enableChannelBinding`.
  - [x] Item 7 — TLS certificate and key loading go through the fd-based regular-file check
    before reading (no FIFO hang) with a 1 MiB read cap; FIFO, oversized and symlink tests.
  - [x] Item 8 — k8s base manifests and README show how to select TLS `require` with a
    Secret-mounted certificate pair, and state that the default is plaintext-allowed.
  - [x] Lot gate — `make test-node`, `make lint`, `make check-ts vitest`,
    `make check-manifests`, `make image-integration`, `make check`, `make scope-check`,
    `make check-no-python`.
- [x] **Lot 20 — Review round 2 hardening**
  - [x] Record the lot. Paths stay within the declared Allowed Paths and the existing
    BR01-EX4 exception; no new path is introduced.
  - [x] Item 1 — the `pgwire/secret_file.rs` descriptor check also requires the secret's owner
    to be the process's effective UID, so a file another local user owns is refused whatever
    its mode. Tests cover the rule itself and one descriptor handed to another UID where the
    environment allows a chown, with a clear skip reason otherwise.
  - [x] Item 2 — the node container runs as the stager's UID 10001 explicitly, so the staged
    copy's owner is the identity the node loads it under; `tools/check-manifests.ts` and its
    tests require that match.
  - [x] Item 3 — `deploy/k8s/README.md` and the `statefulset.yaml` comments state that the
    non-root staging relies on fsGroup group-read of the Secret volume and has not been run
    on a cluster yet (recorded for the CNPG/k3s lab), and that TLS `require` is the
    recommended production setting with the exact stanza to uncomment.
  - [x] Lot gate — `make test-node`, `make lint`, `make check-manifests`,
    `make image-integration`, `make check`, `make scope-check`, `make check-no-python`.
- [x] **Lot 21 — PR review hardening**
  - [x] Record the lot. Paths stay within the declared Allowed Paths and the existing
    BR01-EX2/BR01-EX4 exceptions; no new path is introduced.
  - [x] Item 1 — `tools/k3s-smoke.ts` withholds the diagnostics of a credential-bearing
    kubectl call: its stdout, its stderr and the patch it submitted never reach the error,
    which reports the fixed step label and the exit code only.
    `tests/cluster/k3s-smoke.test.ts` covers a failing credential call that echoes both
    streams and an unlabelled failing call that still reports its diagnostics.
  - [x] Item 2 — `pgwire/secret_file.rs` refuses a secret when the process's effective UID
    cannot be read, instead of skipping the owner match, and reports that refusal under its
    own fixed reason. Tests cover the unreadable UID, the matching owner and the foreign one.
  - [x] Item 3 — `pgwire/scram/first.rs` enforces the RFC 5802 order of
    `client-first-message-bare`: `n=` then `r=`, the reserved `m=` refused, extensions kept
    after the nonce, and PostgreSQL's empty-username acceptance preserved. Tests cover the
    reversed order, the reserved extension and the empty username.
  - Open item handed to the CNPG/k3s lab, not a gate of this PR: the non-root Secret staging
    in `deploy/k8s/base/statefulset.yaml` has not been run on a cluster. The lab reproduces
    its ownership, permissions, authentication and credential rotation on k3s before this
    base is presented as deployable; the note stays in `deploy/k8s/README.md` and in the
    StatefulSet comments.
  - [x] Lot gate — `make lint`, `make test-node`, `make check-ts vitest`,
    `make check-manifests`, `make image-integration`, `make check`, `make scope-check`,
    `make check-no-python`.
