# Authenticated, encrypted peer transport (ODB-RAFT-11)

Date: 2026-12-19 (revision r1)
Status: Design proposal. No lot is built. Decisions D-1..D-14 are the author's
recommendations; the owner decides, and OQ-1..OQ-7 need an explicit answer
before the lot that depends on them starts. This branch changes documentation
only.
Base: `origin/main` at `a6113b1` (lots 09a-09g of ODB-RAFT-09 merged).
Pinned libraries read for this revision: `openraft 0.10.2`, `rustls 0.23.46`,
`rustls-webpki 0.103.17`, `tokio-rustls 0.26.4`, `rustls-pki-types 1.14.1`,
`ring 0.17.14` (all already in `Cargo.lock`).
Companion documents: `docs/specs/2026-12-16-raft-snapshots-design.md` (called
"the snapshot spec" below; its decisions are cited as "snapshot D-n" and its
rules as "Rule S-n") and
`docs/notes/raft-not-leader-forwarding-v2-2026-12-11.md` ("the forwarding
note").

Decisions in this document are numbered D-1..D-14, rules T-1..T-9. §16 lists
what was verified by reading sources and what is `UNVERIFIED`.

## 1. Problem and goal

Nodes of one opendb cluster talk to each other over two TCP ingresses, and
neither authenticates its peer or protects its bytes:

| # | Fact on `main` (`a6113b1`) | Evidence |
|---|---|---|
| 1 | The Raft peer listener accepts any TCP connection, reads one frame and dispatches AppendEntries, Vote, InstallSnapshot or SnapshotCapability into the Raft core with no peer identity | `serve_peer_rpc_with_listener()` / `handle_peer_rpc()` in `crates/opendb-consensus/src/raft.rs` |
| 2 | An unauthenticated peer can make the listener allocate up to 16 MiB per connection before any check (`vec![0; len]` after the length prefix) | `read_json_frame_after_first_byte_bounded()`, `MAX_RAFT_RPC_FRAME_LEN` |
| 3 | The Raft client opens a fresh plaintext `TcpStream` per RPC, per snapshot transfer and per capability probe | `TcpRaftNetwork::call()`, `full_snapshot()`, `probe_peer_snapshot_capability()` |
| 4 | Forwarding exists only in `test-forward-auth` fixture builds. Its authenticator trusts the `Hello{node_id}` claim against the configured member set | `#[cfg(feature = "test-forward-auth")] pub mod forward` in `lib.rs`; `ForwardServer::handle_connection()` in `forward.rs` |
| 5 | Shipping builds refuse `OPENDB_FORWARD_WRITES=on`, `OPENDB_RAFT_SNAPSHOTS=on` and both test switches "until ODB-RAFT-11" | `validate_forwarding_gates()` / `validate_snapshot_gates()` in `crates/opendb-node/src/config.rs`; snapshot D-6/D-10 |
| 6 | There is no cluster identity. "Same cluster" is approximated by the bootstrap replica ID set, and every 3-node Kubernetes cluster has the set `{0,1,2}` | `bootstrap_replica_node_ids` checks in `raft.rs` / `root_range.rs`; `deploy/k8s/base/statefulset.yaml` |
| 7 | TLS exists for pgwire only: server-side, no client certificate, rustls with the `ring` provider, material loaded once at startup | `crates/opendb-node/src/pgwire/tls.rs`, `secret_file.rs` |
| 8 | The operator is status-only: it reads pods and `/status` and patches `OpenDbCluster` status. It reads no Secret | `crates/opendb-operator/src/main.rs`, `deploy/k8s/base/rbac.yaml` |

Goal: every byte exchanged between two nodes of a cluster travels on a
mutually authenticated, encrypted channel on which each side has proven it is
node `N` of cluster `C`; a live plaintext cluster can migrate to that state
without losing quorum; and once a node enforces it, the features gated by
snapshot D-10 (snapshot install, build and send; follower write forwarding)
become available in shipping builds.

The four channels in scope:

1. Raft JSON RPCs (AppendEntries, Vote, the refused legacy InstallSnapshot).
2. Binary snapshot transfer (snapshot spec §8.1, `S` prologue).
3. The `SnapshotCapability` advertisement (snapshot D-9).
4. Follower write forwarding (forwarding note §3.7, dedicated ingress).

## 2. Non-goals

- No Byzantine fault tolerance. A member that holds a valid certificate and
  key is trusted to follow the protocol (§3).
- No encryption at rest. `commit.wal`, `raft-state.json` and snapshot files
  stay plaintext on disk.
- No change to pgwire client authentication or pgwire TLS (separate material,
  separate lots). No TLS on the health or admin HTTP listeners.
- No built-in certificate authority, no automatic issuance, no join tokens
  (D-1).
- No hostname or IP verification of peers (D-3), no Common Name semantics.
- No certificate revocation lists or OCSP in v1 (D-9, OQ-5).
- No FIPS mode and no post-quantum key exchange in v1 (D-11).
- No connection pooling or multiplexing of Raft RPCs in v1 (D-12).
- No replicated cluster UUID. Cluster identity is an operator-chosen name
  bound in certificates (D-2).
- No operator-driven issuance or rotation. The operator observes (D-13).
- No Python anywhere: tooling is Rust, Node/TS or shell already present in
  pinned images.

## 3. Threat model

In scope (the design must defeat these once a node enforces mTLS):

| ID | Adversary | Example | Defense |
|---|---|---|---|
| A-1 | Passive network observer on the peer network | Reads replicated rows, forwarded SQL, snapshot bytes | TLS 1.3 encryption (D-11) |
| A-2 | Active on-path attacker | Injects or alters AppendEntries, forges a snapshot, replays a vote | TLS 1.3 integrity; no 0-RTT; mutual authentication (T-1) |
| A-3 | Unauthorized process that can reach a peer port | Another tenant's pod sends Vote frames or a state-replacing snapshot | Client certificate required before any application byte is read (T-1, T-2) |
| A-4 | Node of another opendb cluster, by accident or on purpose | A joiner wired to the wrong peer list; two clusters sharing an issuer | Cluster name bound in the certificate and checked on both sides (D-2, T-3) |
| A-5 | Member presenting itself as another member | Node 4 (a learner) sends Vote as node 1; a follower forwards a unit with another origin | Sender consistency: the claimed node ID must equal the certificate node ID (T-4) |
| A-6 | Holder of an expired or superseded certificate | Decommissioned node, leaked old key | Expiry checked on every handshake; no session resumption; CA rotation by reload (D-9, D-12) |
| A-7 | Unauthenticated resource exhaustion on the peer port | 16 MiB allocations per connection (fact 2) | No application allocation before authentication; bounded pending handshakes (T-2) |

Out of scope, stated so nobody assumes otherwise:

- **A compromised member.** Raft is crash-fault tolerant. A voter whose key
  is stolen can vote twice, lie about its log and break safety with or
  without this design. Per-node identity (D-2) limits what a *non-voter*
  certificate can do and makes misuse attributable; it does not make a
  malicious voter safe.
- **A compromised CA key or host root.** Whoever can sign for the cluster's
  trust bundle or read a node's key file is a member.
- **Volumetric denial of service** against the listener. T-2 bounds memory
  and pending work; it cannot keep an attacker who saturates the accept
  queue from delaying heartbeats.
- **Traffic analysis.** Frame sizes and timing remain visible.
- **Harvest-now-decrypt-later** against classical key exchange (R-7).
- **Wall-clock attacks.** Certificate validity uses the local clock; a node
  with a wrong clock loses connectivity, never safety (F-6).

## 4. State of the art

Stated from each project's public documentation as known to the author; not
re-fetched in this session (§16).

| Topic | etcd | CockroachDB | TiKV / PD | PostgreSQL replication | opendb (this spec) |
|---|---|---|---|---|---|
| Peer material | `--peer-cert-file`, `--peer-key-file`, `--peer-trusted-ca-file`; separate from client-facing material | One node certificate and key in `--certs-dir`, used for inter-node and for serving | `[security] ca-path`, `cert-path`, `key-path`, shared by all components | `ssl_cert_file` / `ssl_key_file` on the primary; `sslcert` / `sslkey` / `sslrootcert` in `primary_conninfo` | `OPENDB_PEER_TLS_CERT` / `_KEY` / `_CA`, separate from pgwire material (D-1) |
| Mutual auth | Opt-in: `--peer-client-cert-auth` | Always, unless `--insecure` | When the CA path is set | `clientcert=verify-full` in `pg_hba.conf` plus `sslmode=verify-full` on the standby | Always in `permissive` and `strict`; never optional inside TLS (T-1) |
| Who is the peer | SAN hostname or IP of the remote address; optional `--peer-cert-allowed-cn` / `--peer-cert-allowed-hostname` allow-lists | CN `node`, SAN list of node addresses; every node is the same principal | Optional `cert-allowed-cn` allow-list | Certificate CN mapped to a replication role (`pg_ident.conf`); hostname in `verify-full` | URI SAN `opendb://<cluster>/node/<id>`: cluster and node in the certificate, no allow-list, no hostname (D-2, D-3) |
| Wrong-cluster guard | Cluster ID header on every peer request | Cluster UUID checked on RPC | Cluster ID from PD | System identifier checked at replication start | Cluster name in the certificate, checked before any frame (T-3); the 09g bootstrap-set check stays as defense in depth |
| PKI source | Operator files; `--peer-auto-tls` gives self-signed encryption without authentication | `cockroach cert create-ca` / `create-node`; dedicated CA per cluster | Operator files (openssl, cfssl) | Operator files | Operator files from any issuer; optional first-party helper (D-1, OQ-1) |
| Rotation | Certificate and key re-read on new handshakes; CA change needs a restart | Reload on `SIGHUP`, no restart; expiry metrics | Certificates re-read when files change | `ssl_*` files reloaded on `SIGHUP` (`pg_ctl reload`) | Polling reload plus `SIGHUP`, leaf *and* trust bundle, no restart; expiry on `/status` (D-9, D-14) |
| Plaintext to TLS | Rolling `http` to `https` peer URL update through the members API | No in-place migration from `--insecure` documented as supported | Rolling restart with security config | `hostssl` / `hostnossl` lines; `sslmode=prefer` then `verify-full` | `off` then `permissive` then `strict`, with an evidence-based enforcement latch (D-7, D-8) |
| Revocation | `--peer-crl-file` | No CRL; short certificates, OCSP in the enterprise product | No CRL documented | `ssl_crl_file` | Short lifetimes, CA rotation, membership removal; CRL deferred (D-9, OQ-5) |

Three things this design takes from that table and one it declines:

- From CockroachDB: mutual TLS is the only secure mode, a dedicated CA per
  cluster is the documented deployment, and rotation never needs a restart.
- From etcd: peer material is separate from client-facing material, and
  "encrypted but unauthenticated" (`--peer-auto-tls`) is a trap this design
  does not offer.
- From PostgreSQL: the vocabulary of a migration through a both-accepted
  phase, and the lesson (already recorded in snapshot D-10) that a permanent
  warn-only insecure mode becomes the default people run.
- Declined: allow-lists (`cert-allowed-cn`, `--peer-cert-allowed-hostname`).
  They are static configuration that must change on every node whenever
  membership changes, which lot 09g made a runtime operation.

## 5. Design rules

Every lot in §13 preserves these; acceptance tests name them.

- **Rule T-1 (mutual, always).** A TLS peer connection is accepted only
  with a client certificate that chains to the node's current trust bundle,
  and a client continues only if the server certificate does. There is no
  server-only TLS mode and no "encrypt without verifying" mode on any peer
  channel.
- **Rule T-2 (nothing before authentication).** On a TLS connection no
  application frame is read, no buffer sized from peer input is allocated
  and no Raft or store call is made before the handshake has completed and
  T-3 has passed. Pending handshakes are bounded in number and time (§8.2).
- **Rule T-3 (same cluster, expected node).** After every handshake each
  side extracts the peer identity `(C, N)` from the leaf certificate (D-2).
  The server requires `C` to equal its own cluster name. The client
  requires `C` to equal its own cluster name **and** `N` to equal the node
  ID it intended to dial. A mismatch closes the connection before any frame.
- **Rule T-4 (sender consistency).** On an authenticated connection, a
  frame that names its sender must name the certificate's node: the leader
  or candidate ID inside an AppendEntries, Vote or snapshot-header vote, the
  `node_id` of a forward `Hello` and the `origin_node_id` of a forwarded
  unit. A mismatch closes the connection with no response frame and no vote
  observation.
- **Rule T-5 (transport failure is a network error).** No TLS, certificate,
  identity, reload or latch failure may reach openraft as anything other
  than a retryable network error on a `RaftNetworkV2` method, and none may
  reach `RaftLogStorage`, `RaftStateMachine`, `build_snapshot()`,
  `install_snapshot()`, `get_current_snapshot()` or `purge()` at all (§9).
  This extends Rule S-8.
- **Rule T-6 (reload never degrades).** A reload either installs a complete,
  validated set (leaf, key, trust bundle) or changes nothing. A failed
  reload keeps the previous material and raises an alarm; it never stops the
  node and never empties the trust bundle.
- **Rule T-7 (enforcement is monotonic).** Once a node enforces mTLS
  (§10.2) it never accepts or dials plaintext again in this data directory
  without an explicit, stopped-node operator action. In one process the
  predicate `peer_auth_enforced()` only moves from false to true.
- **Rule T-8 (permissive claims nothing).** While a node is not enforcing,
  no feature gated by snapshot D-10 is available and `/status` says so. A
  TLS connection made in `permissive` mode grants nothing a plaintext
  connection would not.
- **Rule T-9 (`off` stays a valid mode).** With `OPENDB_PEER_TLS_MODE=off`
  the node behaves byte-for-byte as on `main` on every peer channel. Each
  lot keeps that mode working, so every lot is independently mergeable and
  revertible (the Rule S-7 posture).

## 6. PKI and identity

### 6.1 D-1 — PKI model: operator-provided files

**Decision.** The node consumes three PEM files and never issues anything:

- `OPENDB_PEER_TLS_CERT`: the node's certificate chain, leaf first.
- `OPENDB_PEER_TLS_KEY`: the leaf's private key, one unencrypted PEM block,
  read through the existing owner-only descriptor check
  (`secret_file::open_owner_only`, mode `0400` or `0600`, owned by the
  process UID).
- `OPENDB_PEER_TLS_CA`: the trust bundle, one to sixteen CA certificates.
  It is used for both directions and is not the system trust store.

Any issuer that produces those files works: `openssl`, `step`, cfssl,
HashiCorp Vault, cert-manager. The documented deployment is **one dedicated
CA per cluster** (CockroachDB's model). A shared issuer is supported because
the cluster name is part of the identity (D-2), not because it is advised.

Alternatives considered:

1. *Built-in CA* (the node generates a CA at genesis and signs joiners).
   Rejected: the CA key would live in a data directory, joiners would need a
   bootstrap secret and a new enrollment protocol, and the node would own
   issuance code it cannot test against real PKI practice. No comparable
   system does this for peers.
2. *Self-signed auto TLS* (etcd `--peer-auto-tls`). Rejected: it encrypts
   without authenticating, which defeats A-2..A-5 and would not justify
   lifting snapshot D-10.
3. *cert-manager as the model.* Rejected as the model, kept as a
   provisioning path (§12): it does not exist outside Kubernetes, and
   self-deploy on plain hosts is a first-class target.
4. *Operator-attested network* (`OPENDB_PEER_NETWORK_AUTHENTICATED`, a
   constant that exists in `not_leader_retry.rs` and is read nowhere).
   Rejected for v1, recorded as OQ-6: a service mesh may authenticate pods,
   but the node cannot check it, and snapshot D-10 already rejected the
   warn-and-trust shape.

Self-deploy ergonomics. Hand-writing `openssl` configuration for a URI SAN
with two extended key usages is the step most likely to go wrong. The
recommended answer is a first-party offline helper, `opendb-node cert`
(`create-ca`, `create-node --cluster <C> --node-id <N>`, `inspect <file>`),
the `cockroach cert` analogue. It needs one new crate, `rcgen`
(`MIT OR Apache-2.0`), in the shipping binary. That is a supply-chain
decision for the owner (**OQ-1**). The design does not depend on it: the
`inspect` half needs no new crate, and §12.4 gives the equivalent `openssl`
commands either way.

### 6.2 D-2 — Node identity: one URI SAN naming cluster and node

**Decision.** A peer certificate carries exactly one subject alternative
name of type URI with scheme `opendb`:

```
opendb://<cluster-name>/node/<node>
```

- `<cluster-name>` is the value of the new `OPENDB_CLUSTER_NAME` setting: a
  lowercase DNS-1123 subdomain (at most 253 bytes, labels of
  `[a-z0-9]([-a-z0-9]*[a-z0-9])?`). Comparison is exact on bytes.
- `<node>` is a node ID in the grammar `--node-id` already accepts
  (`parse_node_id()` in `config.rs`): a decimal `u64` without sign, or a pod
  name ending in `-<ordinal>`. Both `2` and `opendb-2` denote node 2. The
  pod-name form exists so that a per-pod issuer that can only template the
  pod name (§12.2) can produce a valid identity.
- A leaf with zero or more than one `opendb://` URI, a malformed one, a
  query, a fragment, a port or user info is refused. Other SAN entries (DNS,
  IP, other URI schemes) and the subject CN are ignored.
- The leaf must allow both `serverAuth` and `clientAuth` extended key usage,
  because every node is both a peer server and a peer client. Startup
  refuses a leaf that cannot serve both roles.

How a peer proves it is node `N` of cluster `C`:

1. It completes a TLS 1.3 handshake with a private key whose certificate
   chains to the verifier's trust bundle (possession plus issuance).
2. That certificate's URI names `C` and `N`; the verifier's own
   `OPENDB_CLUSTER_NAME` equals `C` (T-3).
3. If the verifier dialed, `N` is the node it meant to reach (T-3). If the
   verifier accepted, every frame that names a sender names `N` (T-4).

A node also checks itself at startup and on every reload: its own leaf must
name its own `OPENDB_CLUSTER_NAME` and `OPENDB_NODE_ID` and must chain to
its own trust bundle. A node with someone else's certificate does not start.

Authorization after authentication, per channel:

| Channel | Server requires | Client requires |
|---|---|---|
| AppendEntries, legacy InstallSnapshot | T-3; `rpc.vote.leader_id.node_id == N` | Server is the dialed target |
| Vote | T-3; `rpc.vote.leader_id.node_id == N` | Server is the dialed target |
| Binary snapshot stream | T-3; header `vote.leader_id.node_id == N`; then the existing receiver checks (snapshot spec §8.2) unchanged | Server is the dialed target |
| SnapshotCapability, PeerHello (§10.3) | T-3 only: any member of `C` may ask | Server is the dialed target, so a `1` is attributable to that voter |
| Forward `Hello` and unit | T-3; `Hello.node_id == N`; `N` in the leader's effective membership (voters and learners) at Hello time; `origin_node_id == N` | Server is the dialed target **and** `HelloAck.node_id` equals it and the intended leader |

Raft RPCs are deliberately **not** filtered by current membership. A server
must answer a candidate or leader it does not yet know as a member: a node
that lags a membership change, and an empty joiner that knows only its
configured peer list, both depend on it. Membership decides who counts; the
transport decides who is speaking. Forwarding is filtered by membership
because the leader always holds the freshest configuration and the existing
fixture authenticator already filters (by the static configured set, which
lot 09g made stale).

Interactions:

- *Wrong-cluster refusal.* Today an empty joiner with a wrong peer list is
  refused only when a snapshot arrives and its bootstrap set differs
  (snapshot spec §8.4), and two clusters with the same ID set are not told
  apart at all (fact 6). With D-2 the refusal moves to the first handshake,
  in both directions, before any vote or log byte, and works for equal ID
  sets. The bootstrap-set check stays where it is, as defense in depth.
- *09g join mode.* The joiner needs its own certificate for `(C, N_new)`
  before it starts. `add_learner(N, addr)` makes the leader dial `addr`
  expecting `N`: a process at that address that is not node `N` of `C`
  never receives an entry or a snapshot byte.
- *Snapshot D-9 capability.* The prober accepts a reply only from the voter
  it dialed, so a capability `1` cannot be supplied by another process.
  Nothing else in D-9 changes: the message bytes, the latch and the
  membership rules are untouched.

Alternatives considered:

1. *Allow-list of names* (TiKV `cert-allowed-cn`, etcd
   `--peer-cert-allowed-cn`). Rejected: static per-node configuration that
   must follow runtime membership.
2. *One certificate for all nodes* (CockroachDB's `node` principal, a
   common etcd deployment). Rejected as the v1 identity: it cannot express
   T-4, so a learner or a forwarding follower could speak as any node.
   Whether a cluster-wide form `opendb://<cluster>/node/*` should be
   accepted for small deployments is **OQ-2** (recommended: no).
3. *SPIFFE IDs* (`spiffe://<trust-domain>/...`). Not adopted in v1: it
   brings trust-domain semantics and SVID rules this project does not need
   yet. The `opendb://` form is a strict subset in shape, so accepting a
   SPIFFE form later is additive.
4. *Cluster UUID generated at genesis* (etcd, CockroachDB). Better than a
   name against operator typos, but a certificate cannot carry a value that
   does not exist until the cluster does, and the root range has no control
   record to replicate it in (snapshot spec §9.2). Deferred; the name is
   recorded durably per node instead (§10.2).

### 6.3 D-3 — No hostname verification

**Decision.** Peers are verified by identity (D-2), not by address. The
client does not check DNS or IP SANs against the dialed address and sends no
meaningful SNI.

Rationale: pod IPs and DNS names are the unstable part of a deployment;
hostname SANs are the most frequent cause of etcd peer TLS outages; and
"the process at this address holds the key for node `N` of `C`" is a
stronger statement than "it holds a key for this hostname". PostgreSQL's
`verify-full` binds to a hostname because it has no other name for the
server; this design has one.

Cost: the stock rustls server-name verifier cannot be used on the client.
The client verifier validates the chain, validity and key usage through
rustls and webpki and replaces only the name step with T-3 (§8.1).

## 7. Configuration

| Setting | Default | Meaning |
|---|---|---|
| `OPENDB_PEER_TLS_MODE` | `off` | `off`: plaintext only (T-9). `permissive`: accept plaintext and mTLS, dial mTLS first with plaintext fallback (§10.1). `strict`: request enforcement (§10.2). Any other value fails startup |
| `OPENDB_CLUSTER_NAME` | unset | Cluster name `C` (D-2). Required when the mode is not `off` |
| `OPENDB_PEER_TLS_CERT` / `_KEY` / `_CA` | unset | The three files of D-1. All three required when the mode is not `off`; validated if present in `off` |
| `OPENDB_PEER_TLS_RELOAD_SECS` | `30` | Polling period of the reload task (D-9). `0` disables polling; `SIGHUP` still reloads |
| `OPENDB_PEER_TLS_ENFORCE` | `confirmed` | `confirmed`: enforce after positive evidence from every member (§10.2). `immediate`: enforce at startup without evidence |
| `OPENDB_FORWARD_WRITES` | `off` | Existing switch. `on` is now accepted when the mode is `strict` (§11.2) |
| `OPENDB_RAFT_SNAPSHOTS` | `off` | Existing switch. `on` is now accepted when the mode is `strict` (§11.1) |

Validation follows the existing posture: parse and validate everything in
`main.rs` before creating the data directory or binding any socket. With the
mode not `off`, startup fails when a file is missing, unreadable, malformed,
too large (the 1 MiB cap of `pgwire/tls.rs`), the key is not owner-only, the
key does not match the leaf, the leaf fails the self-check of §6.2, or the
leaf is expired or not yet valid. Refusing an expired leaf at startup is
deliberate: such a node could not reach anyone, and a pod in a crash loop
with a clear message is a better signal than a silent partition.

The default stays `off` in the release that ships this design, so an
existing cluster upgrades with no configuration change. A Raft-mode node
started with `off` logs one warning and reports `peerTls.mode: "off"`.
Whether a later release should require an explicit choice is **OQ-3**.

Peer material is separate from pgwire material (etcd's split). The same
files may be named in both settings if the certificate suits both uses; the
design neither requires nor recommends it.

## 8. Transport

### 8.1 Where the code lives

- New module `crates/opendb-consensus/src/peer_tls.rs`: the identity grammar
  and parser, the two certificate verifiers, `PeerIdentity`, the
  `PeerTlsRuntime` handle (current material, mode, enforcement state,
  counters) and the dial and accept helpers every channel uses. Consensus
  never reads the environment or a file: like `SnapshotConfig`, the node
  passes a validated configuration and installs material through one call.
- `crates/opendb-node`: settings, file reading and the reload task. The PEM
  scanner and descriptor checks of `pgwire/tls.rs` and `pgwire/secret_file.rs`
  are reused, not copied (moved to a module both callers import).
- The frame helpers in `raft.rs` and `forward.rs` take `&mut TcpStream`
  today. They become generic over `AsyncRead + AsyncWrite + Unpin`, so the
  same code path serves plaintext and TLS and Rule T-9 holds by construction.

Dependency edges, no new crate (all already in `Cargo.lock`): `opendb-consensus`
gains `tokio-rustls 0.26` (`MIT OR Apache-2.0`), `rustls-pki-types 1`
(`MIT OR Apache-2.0`), `rustls-webpki 0.103` (`ISC`, for
`EndEntityCert::valid_uri_names()`) and `ring 0.17` (`Apache-2.0 AND ISC`,
for certificate fingerprints). `rustls 0.23` is `Apache-2.0 OR ISC OR MIT`.
Each lot that adds an edge declares the crate manifest as a scope exception
and records the license in its PR, as `BR09f-EX1` and `BR09f-EX2` did.

Server verifier: rustls's `WebPkiClientVerifier` built from the trust
bundle with the `ring` provider, client authentication mandatory. Client
verifier: a custom `ServerCertVerifier` that delegates chain building,
validity and signature checks to rustls and webpki and performs no name
check (`UNVERIFIED-2` names the exact helper). Identity (T-3) is then
checked by one function, `authorize_peer()`, on the handshake's peer
certificate, on both sides, before the first application byte is written or
read. Keeping it in one function outside the verifier callbacks makes the
refusal reason loggable and testable.

Both configurations set ALPN to `opendb-peer/1` on the Raft ingress and
`opendb-forward/1` on the forward ingress and refuse a handshake without
it, so peer material presented to the wrong listener fails early.

### 8.2 Listener

The Raft peer listener keeps its port. Dispatch looks at the first byte
without consuming it (`TcpStream::peek`):

| First byte | Meaning | `off` | `permissive` | enforcing |
|---|---|---|---|---|
| `0x16` | TLS handshake record | close | TLS accept | TLS accept |
| `0x00`, `0x01` | JSON frame length (snapshot spec §8.1) | as today | as today, counted | close, counted |
| `0x53` (`S`) | Binary snapshot prologue | as today | as today, counted | close, counted |
| other | Unknown | as today (frame-length failure) | close | close |

The three sets are disjoint, so the dispatch is unambiguous. Inside a TLS
connection the existing first-byte dispatch (JSON or `S`) runs unchanged on
the decrypted stream.

Bounds (T-2): at most 64 pending TLS handshakes; a handshake that does not
complete within 2 s is dropped; overflow drops the new connection. These are
constants at first, promoted to settings only with field data. Fact 2 (a
16 MiB allocation before any check) remains true for plaintext in `off` and
`permissive` and disappears once the node enforces.

The forward listener is new in shipping builds and is TLS-only from its
first release: there is no plaintext forward ingress to migrate (§11.2).

### 8.3 Dialer

One helper, `dial_peer(target_id, addr, deadline)`, replaces the four
`TcpStream::connect` sites (Raft `call`, `full_snapshot`, the capability
probe, the forward client). It returns a stream plus how it was obtained.

- `off`: plaintext.
- enforcing: TCP connect, TLS handshake, `authorize_peer(expected =
  target_id)`. Any failure is an error; there is no fallback.
- `permissive` (including `strict` not yet enforcing): mTLS first. If the
  TCP connection succeeds but the handshake or `authorize_peer` fails, the
  dialer opens a plaintext connection for this call, records the reason, and
  remembers "plaintext for this target" for 30 s before trying TLS again. A
  TCP connect failure is not retried in plaintext.

The fallback is safe to offer only because of Rule T-8: in `permissive`
nothing is claimed, plaintext is accepted anyway, and an attacker who forces
the fallback gains what the network already gave. It is what makes the
migration order-free (§10.1). An old binary that receives a TLS ClientHello
on its plaintext listener reads `0x16 0x03 ...` as a frame length above
16 MiB and closes at once, so the fallback costs one failed connection per
target per 30 s.

Every handshake is bounded by the smaller of the caller's deadline (the
openraft `RPCOption` time-to-live, the snapshot step bound, the forward
submission deadline, the probe timeout) and 2 s.

### 8.4 D-12 — One connection per call, full handshake, no resumption

**Decision.** v1 keeps the existing shape: a fresh connection per RPC, per
snapshot transfer, per probe and per forwarded unit. Each connection makes a
full TLS 1.3 handshake. Session resumption is disabled on both sides
(no tickets, no server session cache) and early data is disabled.

Rationale:

- The stateless-per-call client is a tested property (snapshot spec §8.1:
  a failed transfer never reuses its connection). Keeping it means TLS adds
  no connection-state machine to the replication path.
- Every connection re-verifies the chain against the *current* trust bundle
  and the current time. A removed CA or an expired leaf stops working on the
  next RPC, with no ticket lifetime to reason about (rustls's stateful
  resumption default is 24 h).
- No 0-RTT means no replayable request, which A-2 requires for Vote.

Cost, estimated and not measured (`UNVERIFIED-3`): with ECDSA P-256 leaves
a mutual handshake is one extra round trip and a few hundred microseconds of
CPU per side. At the default 50 ms heartbeat that is small; on the write
path it adds to every AppendEntries on top of the TCP connect the design
already pays. Lot 11b must publish the measured handshake cost and the
p50/p99 commit-latency change against plaintext on the 3-node bench, and
must show no additional election during a 10-minute loaded soak with the
default 150-300 ms election timeout. If the measured cost is not acceptable,
the pre-declared remedy is a persistent authenticated connection per peer
(etcd's and gRPC's shape) as its own Track item, not resumption. The
acceptance budget is **OQ-4**.

### 8.5 D-11 — Crypto choices

**Decision.**

- **Library:** rustls 0.23 through tokio-rustls, as pgwire already uses.
- **Provider:** `ring`, selected explicitly
  (`builder_with_provider(ring::default_provider())`), never the process
  default. `ring` is already in the tree for pgwire TLS and SCRAM, is
  permissively licensed and builds with the existing toolchain.
  `aws-lc-rs` was considered: it is permissively licensed
  (`ISC AND (Apache-2.0 OR ISC)`, with OpenSSL-licensed portions in
  `aws-lc-sys`), but it adds a C and CMake build to the pinned images, a
  second crypto implementation beside the one pgwire uses, and its
  distinguishing features (FIPS, hybrid post-quantum key exchange) are
  non-goals here. Provider selection lives in one function so a later
  change is one line plus a dependency decision.
- **Protocol:** TLS 1.3 only on peer channels
  (`builder_with_protocol_versions(&[&TLS13])`). Both ends are this binary,
  so there is no legacy peer to accommodate. pgwire keeps TLS 1.2 for
  clients; the two configurations are independent.
- **Suites and groups:** the provider's TLS 1.3 defaults, not configurable.
- **Leaf keys:** whatever webpki verifies with `ring` (ECDSA P-256 and
  P-384, Ed25519, RSA of at least 2048 bits). Documentation and the helper
  recommend ECDSA P-256.
- **FIPS:** non-goal. `/status` reports `peerTls.fips: false` so nobody
  infers otherwise.
- **Post-quantum key exchange:** non-goal in v1 (R-7).

## 9. Failure semantics (Rule T-5)

A transport failure is a partition, never a crash and never a storage error.

| Site | Failure | Mapped to | Effect |
|---|---|---|---|
| `TcpRaftNetwork::append_entries` / `vote` | TCP error, handshake I/O error or timeout | `RPCError::Network` | openraft retries on its own schedule |
| same | Handshake completed but the peer is refused (untrusted chain, expired, wrong cluster, wrong node), or local material unusable | `RPCError::Unreachable` | openraft backs off; no handshake storm against a peer that will keep failing (`UNVERIFIED-4`) |
| `TcpRaftNetwork::full_snapshot` | Any of the above | `StreamingError::Unreachable` (existing mapping for send failures) | Transfer abandoned, retried with a fresh transfer ID; never sets the snapshot D-3 flag |
| Capability and PeerHello probes | Any of the above | Probe result `unknown` | Never a capability `0`, never the snapshot D-3 flag, never a latch change |
| Forward client | Any failure before the unit is written, including every TLS and identity failure | `ForwardClientError::NotSent` | Definite: nothing was sent; the follower re-enters leader resolution or answers 57P03 |
| Forward client | Failure after the unit write started | `ForwardClientError::AfterSend` (unchanged) | 08007 for a commit unit, as today |
| Peer listener | Handshake failure, T-3 or T-4 refusal | Connection closed; counter and rate-limited event | No Raft call, no vote observation, no response frame |
| Forward listener | Same | Connection closed | No slot consumed, no handler call |
| Reload task | Unreadable, invalid or inconsistent new material | Previous material kept; `reload.lastError` set | Node keeps serving (T-6) |
| Enforcement latch | Write failure | `peerTls.latchError` set; node stays not enforcing; retried | D-10 features stay off; no fatal path |
| Enforcement latch | Present but unreadable or invalid at startup | Startup aborted before any bind or data-directory mutation | Operator repairs or deletes it while stopped (the snapshot-latch posture) |
| Local leaf expires while running | Handshakes fail on both sides | Network errors as above; `certificate.state: expired` | Node is partitioned until new files are reloaded; it does not exit |

Why none of this can become `Fatal` (to be re-proven in each lot's review):

1. The dialer is reachable only from `RaftNetworkV2` methods, the prober and
   the forward client. openraft treats every `RPCError` and `StreamingError`
   from those as a replication or election failure for one target.
2. The listener calls `raft.append_entries`, `raft.vote` and
   `install_full_snapshot` only after T-3 and T-4 passed. A refused
   connection reaches none of them.
3. `peer_auth_enforced()` feeds `snapshots_permitted()` (§11.1). The merged
   receiver carries its admission into `install_snapshot` as a token
   (snapshot spec DEV-3) precisely so a later gate change cannot fail an
   admitted install. Rule T-7 makes the new input monotonic in one process,
   so no admitted install can lose permission.
4. Each lot grep-proves the negative space, as lot 09f did for the latch:
   no reference to `peer_tls`, the enforcement latch or the TLS mode inside
   the `RaftLogStorage` and `RaftStateMachine` implementations, `purge`,
   `install_snapshot`, `build_snapshot` or `get_current_snapshot`.
5. No `unwrap`, `expect` or indexing on bytes that came from a peer
   certificate or handshake.

The only transport-related conditions allowed to stop a node are startup
validation failures, before anything is bound or written.

## 10. Migrating a live cluster

### 10.1 D-7 — Three modes, order-free first phase

**Decision.** `off`, then `permissive`, then `strict`, by rolling restart
one node at a time.

| Phase | Each node | Listener | Dialer | Claims |
|---|---|---|---|---|
| 0 | `off` (today, and old binaries) | plaintext | plaintext | none |
| 1 | `permissive` | plaintext and mTLS | mTLS first, plaintext fallback | none (T-8) |
| 2 | `strict`, not yet enforcing | as `permissive` | as `permissive` | none (T-8) |
| 3 | `strict`, enforcing | mTLS only | mTLS only | D-10 features available |

Phase 1 doubles as the binary upgrade. A phase-1 node interoperates with
every other phase and with pre-ODB-RAFT-11 binaries: it accepts whatever a
peer dials and falls back to whatever a peer accepts. There is therefore no
order in which restarting one node at a time can cut a node off, and no
step in phases 0-2 changes which messages Raft exchanges. Split brain is
excluded by Raft itself at every step: a transport refusal is a partition,
and partitions do not create two leaders in one term.

Alternative considered: two dial phases without fallback ("accept TLS
everywhere, then dial TLS everywhere"). It needs three rolling restarts and
loses quorum if the operator starts the second before finishing the first on
some node. The fallback removes the ordering hazard at no security cost,
because nothing is claimed before enforcement.

What `permissive` deliberately does not hide: a peer whose certificate is
refused is still reached, by fallback, but it is reported as `auth-failed`
on `/status`, and that report blocks enforcement (§10.2). A mis-issued
certificate is found in phase 1, where it costs nothing, not in phase 3.

### 10.2 D-8 — Enforcement is latched on positive evidence

The dangerous step is the one that starts refusing plaintext. If it were a
plain configuration flip, a node restarted with `strict` while one peer
still had a broken certificate would cut that peer off, and two such
restarts would lose quorum. The snapshot spec faced the same shape of
problem with the first purge and solved it with snapshot D-9: an operator
arm plus an automatic, durable latch that sets only on positive evidence.

**Decision.** `OPENDB_PEER_TLS_MODE=strict` is the operator arm. The node
*enforces* only once it holds the durable latch
`<data_dir>/root-range/peer-tls-enforced.json`.

```
peer_auth_enforced() = mode == strict && latch_present
```

The latch is written in exactly three situations:

1. **Fresh node.** `strict` on a data directory with no Raft state (genesis
   of a new cluster, or a 09g joiner): latched at startup, before any bind.
   A new node has no plaintext history to protect.
2. **Confirmed.** `strict` on an existing data directory with
   `OPENDB_PEER_TLS_ENFORCE=confirmed`: the node runs as phase 2 and latches
   when, for **every** other member of its non-empty effective membership
   (voters and learners, the union across a joint configuration), it holds
   a fresh successful PeerHello (§10.3) that (a) completed mTLS with that
   member's identity and (b) reported that member's mode as `permissive` or
   `strict`. Membership and freshness are rechecked immediately before the
   write. A membership of `{self}` latches without a probe. An empty
   membership cannot latch.
3. **Immediate.** `OPENDB_PEER_TLS_ENFORCE=immediate`: latched at startup
   regardless of evidence. This is the override for a member that is down
   for good and has not been removed yet; using it can cut off a peer that
   is not ready, and can never affect safety.

Why the evidence is sufficient: a successful mutual handshake from `A` to
`M` shows that `M` accepts TLS, that `M`'s leaf is valid for `(C, M)` under
`A`'s bundle and that `A`'s leaf is accepted under `M`'s bundle. Each node
uses one leaf for both roles and one bundle for both directions, so the
reverse direction succeeds on the same facts. `M`'s reported mode shows it
dials TLS first. After `A` latches, `M` therefore still reaches `A`.

Why silence fails closed: a missing, stale or failed PeerHello leaves the
node in phase 2, which is fully available. Unlike snapshot D-9, an override
exists (case 3), because here the cost of waiting is that security stays
off, and the cost of the override is bounded to the peer that did not
answer.

Latch file: `{enforced: true, cluster, node_id, enforced_at_unix_ms,
confirmed_members}`; written through a `.tmp` file, `sync_all`, rename and
directory sync; decoded strictly. At startup, before any bind or mutation:

- latch present and invalid, or naming another cluster or node ID: abort;
- latch present and the mode is not `strict`: abort, with a message naming
  the file (T-7). Leaving enforcement means stopping the node, deleting the
  latch and restarting with the other mode, on purpose;
- latch absent: not enforcing; the cases above apply.

Recording the cluster name here is also what catches a node restarted with
a different `OPENDB_CLUSTER_NAME`.

### 10.3 PeerHello

A read-only JSON method `PeerHello`, added to `RootRangeRaftRpcRequest`
beside `SnapshotCapability`. Request: `{}`. Response:
`{helloVersion: 1, cluster, nodeId, mode, enforced, binaryVersion}`.

- It is sent and answered **only on authenticated TLS connections**. A
  plaintext `PeerHello` closes the connection. Old binaries never see the
  method, because old binaries never complete a TLS handshake; the
  `SnapshotCapability` message is not touched, so snapshot D-9 probing
  between mixed versions is unchanged.
- The handler reads local state only: no vote observation, no store lock,
  no Raft call.
- A prober task on every node with the mode not `off` dials every other
  member every 10 s (fresh connection, 2 s bound, backoff toward failing
  peers). A result is fresh for 30 s and is bound to the membership it was
  taken under. The decoder tolerates unknown response fields so a later
  version can add some; `helloVersion` gates interpretation.
- Followers do not otherwise talk to each other in steady state. Without
  this probe a follower would have no evidence about another follower, and
  `/status` could not show the full mesh.

### 10.4 Procedure and rollback

1. Issue a certificate per node (D-2) from the cluster's CA. Verify each
   with `opendb-node cert inspect` or `openssl x509 -text`.
2. Rolling restart to `permissive` with the three files and the cluster
   name (this can be the binary upgrade). After each node, wait for it to
   catch up.
3. On every node, check `/status`: every entry of `peerTls.peers` is
   `tls-ok`, `certificate.state` is `ok`. Fix any `auth-failed` now.
4. Rolling restart to `strict`. `OPENDB_RAFT_SNAPSHOTS=on` and
   `OPENDB_FORWARD_WRITES=on` may be set in the same restart (§11). Each
   node reports `enforced: true` once its evidence is complete.
5. When every node reports `enforced: true`, the cluster is in phase 3.
   Snapshot D-9 finalization then proceeds on its own (§11.1).

Rollback: phases 1 and 2 roll back by configuration alone, in any order,
including to an old binary. Phase 3 rolls back per node by stopping it,
deleting the latch and restarting in `permissive`; the other nodes keep
enforcing and that node keeps reaching them over TLS. Leaving phase 3 after
snapshots were enabled is an availability hazard, not a safety one: the
node answers capability `0`, which pauses builds cluster-wide (snapshot spec
§9.2), and it can no longer install a snapshot if it falls behind a purge.
The runbook says so.

An attacker cannot hold a cluster in phase 2 by sending plaintext: the
latch condition counts positive TLS evidence, not the absence of plaintext.

## 11. Lifting snapshot D-10

Snapshot D-10 keeps two capabilities out of shipping builds "until
ODB-RAFT-11". This section is the exact replacement. One predicate,
`peer_auth_enforced()` (§10.2), governs both.

### 11.1 D-5 — Snapshots

```
snapshots_permitted()       = peer_auth_enforced()
                              || (fixture_build && OPENDB_TEST_RAFT_SNAPSHOTS == on)
snapshot_build_configured() = snapshots_permitted() && OPENDB_RAFT_SNAPSHOTS == on
```

Everything downstream of those two predicates in snapshot spec §10.1
(`snapshot_finalized`, `build_eligible`, `snapshot_build_enabled`) is
unchanged.

- **At startup** `validate_snapshot_gates()` accepts
  `OPENDB_RAFT_SNAPSHOTS=on` when the mode is `strict` (any build) or when
  the fixture test switch is on (fixture build, as today). Otherwise it
  refuses with a message that names `OPENDB_PEER_TLS_MODE=strict` instead
  of "until ODB-RAFT-11". `OPENDB_TEST_RAFT_SNAPSHOTS=on` stays refused in
  shipping builds.
- **At runtime** an enforcing node is install-capable by default, as
  snapshot spec §9.2 intended: it serves the binary receiver, answers
  capability `1`, and installs and purges. A `strict` node that is not yet
  enforcing answers capability `0` and keeps the pre-lot JSON refusal
  byte-for-byte.
- **Cluster-wide ordering needs no new mechanism.** Builds activate only
  when every voter has answered `1` (snapshot D-9), and a shipping-build
  voter answers `1` only when it enforces. So no snapshot is built, sent or
  purged against until every voter refuses plaintext. A snapshot therefore
  never travels in plaintext in a shipping build.
- `snapshots_permitted()` may now turn true while the process runs (when
  the latch is written). It never turns false in a process (T-7). The
  activation logic of snapshot spec §9.2 already reacts to a false-to-true
  transition of `snapshot_build_enabled()`; lot 11e adds the same reaction
  for the receiver and the capability answer.
- `snapshotTestMode` on `/status` keeps meaning "permitted through the
  fixture test switch" and is false in shipping builds. The new
  `peerTls.enforced` field is the production signal.
- `OPENDB_RAFT_SNAPSHOT_MAX_BYTES` stays, described as a disk guard rather
  than "the DoS guard until ODB-RAFT-11".

### 11.2 D-6 — Forwarding: layered, with the certificate as root of trust

**Decision.** The forward protocol keeps its `Hello` / `HelloAck` frames
and gains mTLS underneath. The fixture authenticator is not removed; it is
confined to what its name says.

- The `forward` module compiles in every build. What stays behind
  `test-forward-auth` is only the *fixture authenticator*: plaintext
  transport that trusts the `Hello{node_id}` claim against a configured
  set. The `compile_error!` and the build-script assertion that keep that
  feature out of release builds stay as they are.
- In shipping builds the forward ingress is TLS-only (ALPN
  `opendb-forward/1`), with T-1..T-4. `Hello.node_id` becomes a claim that
  must equal the certificate node ID. The member set is the leader's
  effective membership at Hello time, not `initial_peers`. The existing
  `origin_node_id == hello_node_id` check is kept and now rests on a
  proven identity.
- The client checks the server certificate against the leader ID it
  resolved, then checks `HelloAck.node_id` as today. Both must agree.
- `Hello` is kept, not replaced by the handshake, because it carries the
  unit-protocol version negotiation and anchors the leader-side budget
  clock `t_h` (forwarding note §3.7, §3.8). Those are application
  concerns; identity no longer is.
- `OPENDB_FORWARD_WRITES=on` is accepted at startup when the mode is
  `strict`. The listener binds at startup; the ingress refuses connections
  and a follower does not forward until `peer_auth_enforced()`. Before
  that, a follower behaves as with forwarding off: bounded unknown-leader
  retry, then 57P03 with the leader hint. A leader without forwarding
  enabled refuses the connection, which the follower sees as `NotSent`.
- Forward addresses for members that are not in the static peer map (09g
  joiners) are derived from the membership node address and the forward
  port, the rule `forward_peers()` already applies to `initial_peers`.
- All resource bounds of forwarding note §3.10 stay. The 2 s handshake
  bound now covers TLS plus `Hello`; the pending-handshake cap applies
  before TLS.

Alternative considered: delete `Hello` and derive everything from the
certificate. Rejected: it changes a reviewed wire protocol and its version
negotiation for no security gain. Alternative: keep the forward ingress
plaintext and rely on Raft-port mTLS. Rejected: forwarded units are client
SQL and are exactly what A-1..A-3 target.

### 11.3 What is allowed in shipping builds, and when

| Capability | Before this design | With the mode `off` or `permissive` | `strict`, not enforcing | Enforcing |
|---|---|---|---|---|
| mTLS between peers | none | none / opportunistic, no claims | opportunistic, no claims | required |
| `OPENDB_RAFT_SNAPSHOTS=on` at startup | refused | refused | accepted | accepted |
| Snapshot receiver, capability `1` | never | never | not yet | yes |
| Snapshot build and send | never | never | not yet | once every voter enforces and snapshot D-9 finalizes |
| `OPENDB_FORWARD_WRITES=on` at startup | refused | refused | accepted | accepted |
| Forwarding | never | never | not yet | yes, to a leader that also enabled it |
| Fixture switches (`OPENDB_TEST_*`) | refused | refused | refused | refused |

Snapshot D-10 is lifted by lot 11e (snapshots) and lot 11f (forwarding),
each by changing one validation function and one predicate. Until those
lots merge, shipping builds keep refusing exactly as today even if lots
11a-11d are in.

## 12. Rotation, deployment and the operator

### 12.1 D-9 — Rotation and reload without restart

**Decision.** A reload task in the node re-reads the three files every
`OPENDB_PEER_TLS_RELOAD_SECS` (default 30 s) and immediately on `SIGHUP`.
Polling compares file metadata, then a digest of the contents; no file
watcher dependency. Polling is the primary mechanism because it follows
both an in-place rewrite and the atomic symlink swap of a Kubernetes Secret
volume, and `SIGHUP` matches PostgreSQL and CockroachDB habits.

A reload (Rule T-6):

1. reads leaf, key and bundle and runs the full startup validation,
   including the self-check of §6.2 against the *new* bundle;
2. on success builds new server and client configurations and swaps them
   atomically; connections already open finish on the old material (they
   are short: one RPC, one transfer, one unit), new handshakes use the new;
3. on any failure changes nothing, records `reload.lastError`, emits an
   event and retries at the next tick. A half-written pair (new
   certificate, old key) is just a failed attempt.

CA rotation is the standard three steps, each a reload and none a restart:
add the new CA to every node's bundle; reissue every leaf from the new CA;
remove the old CA from every bundle. Step 3 is also how a leaked leaf is
cut off: with no resumption (D-12) the removal takes effect on the next
connection.

Revocation in v1 is short lifetimes, CA rotation and membership removal.
rustls can load revocation lists; exposing that
(`OPENDB_PEER_TLS_CRL_FILE`) is deferred, **OQ-5**.

Expiry alarms. For the local leaf and for every certificate in the bundle
the node knows `notBefore` and `notAfter` and reports a state:
`ok`; `expiring` when less than one fifth of the validity period remains;
`expired`; `not-yet-valid`. A transition emits an event, and a state other
than `ok` repeats hourly. The fraction rule works for both 24-hour and
multi-year certificates, where a fixed day count does not. The peers list
carries each peer's leaf `notAfter` as last seen, so one node's `/status`
shows the whole cluster's expiry. Reading the two dates needs a way to
parse the validity field that webpki does not expose (`UNVERIFIED-1`).

### 12.2 D-13 — Kubernetes: mounted Secret, staged copy, observing operator

**Decision.** Certificates reach a pod as files from a volume. The operator
issues nothing and gains no Secret permission.

- *Why the operator stays out.* `opendb-operator` is status-only and its
  Role grants `get/list/watch` on pods and the CRD (fact 8). Making it an
  issuer would give it a CA key or Secret write access across the
  namespace, a large privilege increase for something cert-manager, Vault
  and plain files already do.
- *Staging.* The key loader refuses a file that is group-readable or owned
  by another UID, and kubelet mounts Secrets root-owned (widened to
  group-read under `fsGroup`). The base manifest already solves this for
  the pgwire verifier with a one-shot init container that copies with
  `install -m 0400`. A one-shot copy never sees a rotation, so peer TLS
  uses the same stager as a **restartable init container** (a native
  sidecar) running a shell loop from the node image: every 10 s, if the
  mounted files changed, copy the set into a new directory in the
  memory-backed volume and switch a symlink with an atomic rename. The node
  reads through the symlink; its reload (D-9) does the rest. No new image,
  no Python, no new binary. The image's `/bin/sh` and `install` are already
  relied on by the existing stager.
- *Per-pod identity in a StatefulSet.* A StatefulSet cannot mount a
  different Secret per ordinal. Two supported paths:
  1. *Base (no extra component).* One Secret, `opendb-peer-tls`, with keys
     `ca.crt`, `node-<ordinal>.crt`, `node-<ordinal>.key`. Only the stager
     container mounts it and it copies only its own ordinal's pair; the node
     container never sees the other keys. Isolation between nodes then
     rests on the stager and on Secret RBAC, which the README states.
  2. *Recommended for production.* A per-pod issuer such as the
     cert-manager CSI driver with a namespace `Issuer` dedicated to the
     cluster's CA: the key is generated on the node and never stored in the
     API server, and renewal rewrites the files in place. Such issuers
     template the pod name, not the ordinal, which is why D-2 accepts
     `opendb://<cluster>/node/opendb-2`. Attribute names and behavior are
     `UNVERIFIED-5` until the lab runs them.
  A shared issuer across clusters is safe only because of the cluster name
  in the identity, and only if the issuer's policy stops one namespace
  requesting another cluster's name. The README recommends one `Issuer` per
  cluster instead.
- *Manifests.* The base gains a commented-out peer TLS stanza next to the
  pgwire TLS one (settings, sidecar, volumes), and `tools/check-manifests.ts`
  learns to refuse a manifest that embeds a key or certificate, as it does
  for verifiers.
- *Operator.* It already fetches each pod's `/status`. Lot 11g adds one
  `OpenDbCluster` condition, `PeerTransportSecure`: `True` when every
  running pod reports `enforced: true` and no certificate state other than
  `ok`; `False` with the reason (`NotEnforced`, `CertificateExpiring`,
  `CertificateExpired`, `PeerAuthFailed`); `Unknown` when a pod cannot be
  read. No new RBAC rule.

### 12.3 Plain hosts

The three files on disk, key owned by the service user with mode `0600` or
`0400`. Rotation is "replace the files"; the node reloads within the
polling period or on `systemctl reload` wired to `SIGHUP`. Writers should
replace by rename so a reload never sees a truncated file; if one does, T-6
makes it a failed attempt.

### 12.4 Without the helper

If OQ-1 is answered "no helper", the README carries the `openssl`
equivalent: an EC P-256 CA; per node an EC P-256 key and a request signed
with `subjectAltName = URI:opendb://<cluster>/node/<id>`,
`extendedKeyUsage = serverAuth, clientAuth`,
`keyUsage = digitalSignature`. The disposable lab generates its material
the same way from a pinned image that already contains `openssl`
(`UNVERIFIED-6` on which one), never from a script in another language.

## 13. Observability (D-14)

`/status` gains one block. `/ready` and `/live` are unchanged.

```
peerTls: {
  mode: "off" | "permissive" | "strict",
  enforced: bool,
  enforcedAtUnixMs: number | null,
  enforcementBlockedReason: null | "mode-not-strict" | "awaiting-peer-confirmation"
                            | "empty-membership" | "latch-error",
  enforcementBlockedBy: [nodeId],
  latchError: string | null,
  cluster: string | null,
  nodeId: number,
  fips: false,
  certificate: { identity, fingerprintSha256, notBeforeUnixMs, notAfterUnixMs,
                 expiresInSecs, state } | null,
  trustAnchors: [{ fingerprintSha256, notAfterUnixMs, state }],
  reload: { epoch, lastSuccessUnixMs, lastAttemptUnixMs, lastError, failures },
  inbound:  { tlsAccepted, plaintextAccepted, plaintextRejected,
              handshakeFailures, authFailures, lastPlaintextUnixMs },
  outbound: { tlsConnected, plaintextFallbacks, handshakeFailures, authFailures },
  peers: [{ nodeId, role: "voter" | "learner",
            state: "tls-ok" | "plaintext-fallback" | "auth-failed" | "unreachable" | "unknown",
            peerMode, peerEnforced, binaryVersion, certNotAfterUnixMs,
            observedAgeMs, lastError }]
}
```

- `enforcementBlockedReason` reports the first applicable reason, in the
  listed order, and is `null` when enforcing. `enforcementBlockedBy` lists
  the members without fresh positive evidence.
- `peers` lists the other members of the effective membership, sorted by
  `nodeId`. `auth-failed` means TCP and TLS reached the peer and the
  certificate or identity was refused; it is the state the migration
  procedure tells the operator to clear before phase 2.
- Counters are monotonic per process. `lastError` strings come from a fixed
  set of reason classes (`untrusted-chain`, `expired`, `not-yet-valid`,
  `wrong-cluster`, `wrong-node`, `sender-mismatch`, `missing-identity`,
  `bad-key-usage`, `handshake-timeout`, `io`), never from peer-supplied
  text.
- Nothing secret is reported: no key bytes, no file contents. File paths,
  fingerprints, identities and dates are not secret.

Structured `tracing` events, each with direction, peer address, the
expected and presented identities where known, and a reason class:

| Event | Level | When |
|---|---|---|
| `peer_tls.material.loaded` | info | Startup and every successful reload (epoch, fingerprint, `notAfter`) |
| `peer_tls.reload.failed` | warn | A reload attempt changed nothing |
| `peer_tls.certificate.state` | warn / error | A leaf or trust anchor leaves `ok`; repeated hourly |
| `peer_tls.handshake.failed` | warn, rate-limited per peer | Inbound or outbound handshake failure |
| `peer_tls.auth.rejected` | warn, rate-limited per peer | T-3 or T-4 refusal |
| `peer_tls.fallback.plaintext` | warn, rate-limited per peer | A `permissive` dial fell back |
| `peer_tls.plaintext.accepted` | info, rate-limited | A `permissive` listener served plaintext |
| `peer_tls.plaintext.rejected` | warn, rate-limited | An enforcing listener refused plaintext |
| `peer_tls.enforcement.latched` | info | The latch was written (with the reason: fresh, confirmed, immediate) |
| `peer_tls.enforcement.blocked` | info, once per change | The set of blocking members changed |

Rate limiting matters because every one of these can be triggered by an
unauthenticated sender. Perf counters follow the existing `PerfCounter`
pattern: `raft.peer_tls.handshake_client`, `raft.peer_tls.handshake_server`,
`raft.peer_tls.reload`.

## 14. Build plan (ODB-RAFT-11a..11g)

Conventions for every lot, as in the snapshot spec: one PR; a `BRANCH.md`
from `plan/BRANCH_TEMPLATE.md` with list-form scope; gates `make lint`,
`make test` (a crate target such as `make test-node` while iterating, full
`make test` before merge), `make check-no-python`, `make scope-check`
before each commit, `make check-attribution
ATTRIBUTION_RANGE=origin/main..HEAD`, and `make check` before merge;
commits through `make commit` with files staged by name. Every lot keeps
Rule T-9: with the mode `off`, peer behavior is byte-for-byte that of
`main`, and the existing suites pass unchanged. No lot adds a crate except
11g if OQ-1 says so; dependency *edges* to already-locked crates are
declared as scope exceptions with the license recorded (§8.1).

Tests need certificates for negative cases (expired, wrong cluster, wrong
node, wrong CA, missing key usage, two identities). Every validation
function takes the current time as a parameter, so a small committed set of
long-lived fixtures under `tests/` covers all of them, generated once with
recorded commands like the existing `tests/parity/fixtures/pgwire` set.
Fixture keys are public test keys and are named as such.

### 11a — Identity and verification library

- **Change.** `peer_tls.rs`: identity grammar and parser, `authorize_peer`,
  the server and client verifiers, material validation (self-check, key
  usage, validity with an injected clock), the validity reader of
  `UNVERIFIED-1`, fingerprints. Nothing calls it.
- **Files.** `crates/opendb-consensus/src/peer_tls.rs`, `lib.rs`,
  `crates/opendb-consensus/Cargo.toml` (exception: three edges), fixtures.
- **Acceptance.** Table-driven tests for every refusal reason of §13;
  accepted forms `2` and `opendb-2`; rejected forms (two `opendb://` URIs,
  port, query, uppercase cluster, leading zero); a loopback mutual
  handshake between two fixture identities with TLS 1.3 and ALPN asserted;
  a TLS 1.2-only client refused; a handshake without a client certificate
  refused; resumption and early data shown disabled; the validity reader
  agrees with the dates webpki reports in its own expiry errors; a fuzz-style
  corpus of truncated and oversized certificates never panics.
- **Gates.** Standard set.

### 11b — Transport plumbing, modes `off` and `permissive`

- **Change.** Frame helpers generic over the stream; `dial_peer` at the
  four client sites; listener first-byte dispatch (§8.2) with handshake
  bounds; T-4 checks on authenticated Raft frames; the §9 error mapping;
  node settings and startup validation; shared PEM loader; the startup
  warning for `off`. `strict` is parsed and refused with "not available
  before lot 11d".
- **Files.** `raft.rs`, `peer_tls.rs`, `root_range.rs` (configuration
  threading only), `crates/opendb-node/src/config.rs`, `main.rs`, the moved
  PEM and secret-file modules, `crates/opendb-node/Cargo.toml` if an edge
  moves.
- **Acceptance.** In-process 3-node clusters: all `permissive` replicate
  and elect over TLS (asserted from counters, zero plaintext); mixed
  `off` / `permissive` in every combination keep a leader and commit writes
  while nodes are restarted one at a time in both directions; a peer with a
  wrong-cluster certificate is reached by fallback and reported
  `auth-failed`; an authenticated connection whose Vote or AppendEntries
  names another node is closed with no response and no term change on the
  receiver; a stalled handshake and 65 concurrent half-open handshakes do
  not delay heartbeats beyond the election timeout; every row of the §9
  table for Raft sites, with the node alive and `RaftCore` running after
  each; the 09e and 09g suites pass in `off` and, in the fixture build with
  the snapshot test switch, in `permissive`. Published measurements for
  D-12 (handshake cost, commit latency p50/p99 against plaintext, soak
  election count).
- **Gates.** Standard set; the release-fixture rejection target still
  passes.

### 11c — Reload, expiry and observability

- **Change.** Reload task and `SIGHUP`; `PeerHello` and its prober; the
  `/status` block; events and perf counters.
- **Files.** `peer_tls.rs`, `raft.rs`, `crates/opendb-node/src/main.rs`,
  `health.rs`, `config.rs`.
- **Acceptance.** Leaf replaced on disk: new handshakes present the new
  fingerprint within one period with no restart and no failed RPC; a
  mismatched pair, an empty bundle and a leaf for another node are each
  refused with the old material still serving (T-6); the three-step CA
  rotation across a 3-node cluster with continuous writes and zero
  elections; a removed CA stops its leaves on the next connection; expiry
  states at injected times, including a 24-hour certificate; a plaintext
  `PeerHello` closes; `/status` JSON asserted field by field; no event or
  status string contains peer-supplied text.
- **Gates.** Standard set.

### 11d — `strict` and the enforcement latch

- **Change.** The latch file, its three write paths, startup validation,
  the enforcing listener and dialer, `OPENDB_PEER_TLS_ENFORCE`.
- **Files.** `peer_tls.rs`, `raft.rs`, `root_range.rs`, `config.rs`,
  `main.rs`, `health.rs`.
- **Acceptance.** The §10.4 procedure in-process from `off` to phase 3 with
  continuous writes, asserting a leader at every step and no lost
  acknowledged write; a `strict` node with one `auth-failed` peer never
  latches and keeps serving, and reports that peer in
  `enforcementBlockedBy`; a silent peer blocks the same way and `immediate`
  overrides it; a fresh `strict` node latches before binding; a crash at
  each point of the latch write leaves either no latch or a valid one; an
  invalid latch, a latch for another cluster and a latch with the mode not
  `strict` each abort startup before any bind or data-directory change; an
  enforcing node closes JSON and `S` plaintext first bytes without
  allocating; sending plaintext to a phase-2 node does not delay its latch;
  a joiner (09g) with a certificate for another cluster, or for another
  node ID, is refused at handshake in both directions and never receives a
  snapshot byte; the grep proof of §9 item 4.
- **Gates.** Standard set and `make check`.

### 11e — Lift snapshot D-10 for snapshots

- **Change.** The two predicates of §11.1, `validate_snapshot_gates()`
  messages, the runtime false-to-true reaction for the receiver and the
  capability answer, and the documentation: a revision note in the snapshot
  spec (§9.2, §10.1, snapshot D-10 marked lifted by this lot) and
  `docs/roadmap/raft-snapshots-upgrade-runbook.md`.
- **Files.** `raft.rs`, `root_range.rs`, `config.rs`, `main.rs`, the two
  documents.
- **Acceptance.** In a **shipping-profile** build: `OPENDB_RAFT_SNAPSHOTS=on`
  refused in `off` and `permissive`, accepted in `strict`; a `strict` node
  not yet enforcing answers capability `0` and the pre-lot JSON refusal; an
  enforcing 3-node cluster finalizes, builds, purges and catches up a
  lagging follower by snapshot, entirely over TLS (zero plaintext
  counters); no build occurs while one voter is still in phase 2; the
  fixture switches stay refused; the 09f and 09g suites pass with the
  fixture gate as before.
- **Gates.** Standard set and `make check`.

### 11f — Forwarding in shipping builds

- **Change.** §11.2: the module split, the mTLS forward ingress and client,
  membership-based admission, address derivation for dynamic members,
  `validate_forwarding_gates()`.
- **Files.** `forward.rs`, `lib.rs`, `not_leader_retry.rs` (comments and
  gate text), `root_range.rs`, `crates/opendb-node/src/database.rs`,
  `config.rs`, `main.rs`, `health.rs`; the forwarding note gets a revision
  paragraph.
- **Acceptance.** Shipping-profile build: `OPENDB_FORWARD_WRITES=on`
  refused unless `strict`; a follower forwards a write over mTLS and the
  client sees the leader's outcome; a `Hello` naming another node, a unit
  with another origin, a non-member certificate and a plaintext connection
  are each refused with no handler call; every TLS failure before the unit
  write is `NotSent`; a leader without forwarding gives 57P03 through the
  existing path; forwarding from a learner added by 09g works without it
  being in `initial_peers`; the forwarding note's deterministic acceptance
  list (§4 there) passes over TLS; the fixture build's existing forward
  tests pass unchanged; `test-release-fixture-rejection` passes.
- **Gates.** Standard set and `make check`.

### 11g — Kubernetes, operator condition, lab drill, helper

- **Change.** The base manifest stanza and sidecar stager, the README
  section, the `check-manifests` rule, the `PeerTransportSecure` condition,
  and an isolated k3s lab drill extending `tools/k3s-snapshot-lab.ts`. If
  OQ-1 is "yes": the `opendb-node cert` subcommand and the `rcgen` crate
  (license and full dependency tree recorded in the PR, `UNVERIFIED-7`).
- **Files.** `deploy/k8s/base/statefulset.yaml`, `deploy/k8s/README.md`,
  `tools/check-manifests.ts`, `tools/k3s-snapshot-lab.ts`,
  `crates/opendb-operator/src/crd.rs`, `main.rs`, `recovery.rs`; with the
  helper, `crates/opendb-node/src/main.rs`, a new module and the manifests
  (declared exceptions).
- **Acceptance.** Operator unit tests for the condition in each reason.
  Lab, under the fleet rule (one heavy Docker job at a time, isolated
  kubeconfig, never the real context): a 3-node plaintext cluster migrates
  through §10.4 to phase 3 under write load with a leader at every step;
  snapshots finalize and a wiped replica rejoins by snapshot over TLS; a
  Secret rotation reaches all pods without a pod restart; a pod given
  another cluster's certificate never joins. The lab is re-run after the
  last fix of the lot and the run is recorded, so the lot does not close on
  unit coverage alone. `make smoke-k3s` stays the non-destructive outer
  gate and keeps passing with the mode `off`.
- **Gates.** Standard set, `make check`, the lab run.

Order: **11a, 11b, 11c, 11d**, then 11e and 11f in either order, then 11g.
Snapshot D-10 is lifted when 11e and 11f merge; 11g is what makes it
deployable on Kubernetes.

Explicitly deferred: persistent peer connections (D-12 remedy), revocation
lists (OQ-5), a cluster UUID (D-2 alternative 4), SPIFFE identities, FIPS
and post-quantum key exchange (D-11), TLS on health and admin, promoting
the handshake bounds to settings.

## 15. Failure modes and risks

| ID | Failure | Behavior | Recovery |
|---|---|---|---|
| F-1 | Every leaf expires (rotation forgotten) | All peer handshakes fail; the cluster loses quorum; nodes keep running and keep reloading | Install new files; nodes reconnect within one reload period, no restart |
| F-2 | One node's leaf is invalid or for the wrong identity | Phase 1-2: reached by fallback, reported `auth-failed`, blocks enforcement. Phase 3: that node is partitioned, quorum holds | Reissue; reload |
| F-3 | Bundle updated on some nodes only during CA rotation | Handshakes fail between nodes whose bundles do not cover each other's issuer | Follow the three-step order; add-before-use makes each step safe |
| F-4 | Node restarted with `off` or an old binary after phase 3 | Its plaintext is refused by enforcing peers; it cannot rejoin | Restore the configuration. Old binaries cannot join an enforcing cluster, by design |
| F-5 | A member is down for good during phase 2 | Other nodes stay in phase 2 | Remove it from membership, or `OPENDB_PEER_TLS_ENFORCE=immediate` |
| F-6 | A node's clock is wrong | Peers' certificates look expired or not yet valid; node partitioned | Fix the clock. Issuers should backdate `notBefore` slightly |
| F-7 | Reload reads a half-written set | Attempt fails, old material stays (T-6) | Automatic at the next tick |
| F-8 | Latch write fails | Node stays in phase 2, `latchError` set, retried | Fix the disk condition |
| F-9 | Two clusters share a CA **and** a cluster name | The transport cannot tell them apart; the 09g bootstrap-set check is the only remaining guard | Operator error. The README requires a unique name and recommends a CA per cluster |
| F-10 | Handshake flood on the peer port | Pending cap and 2 s bound limit memory; legitimate handshakes may be delayed | Network policy; out of scope beyond the bound (§3) |

Risks:

- **R-1 (latency on the write path).** A handshake per AppendEntries adds a
  round trip and CPU to every commit (D-12). Mitigation: measured in 11b
  against a budget (OQ-4); remedy pre-declared.
- **R-2 (elections under load).** Handshakes on a starved host can push a
  heartbeat past the election timeout; this repository already has
  load-sensitive Raft tests (ODB-RAFT-12). Mitigation: the 11b soak, the
  2 s bound never applied to a heartbeat with a shorter deadline, and the
  same remedy as R-1.
- **R-3 (size of `raft.rs`).** The transport lives in a 27,000-line file.
  Mitigation: new logic goes to `peer_tls.rs`; `raft.rs` changes are call
  site replacements and the generic stream parameter.
- **R-4 (permissive mistaken for secure).** An operator stops at phase 1.
  Mitigation: T-8, `enforced: false` on `/status`, the operator condition
  `PeerTransportSecure: False (NotEnforced)`, D-10 features unavailable.
- **R-5 (identity leniency).** Accepting the pod-name form means
  `evil-2` and `opendb-2` are both node 2. This is not a new power: whoever
  can obtain a certificate for the cluster name from the cluster's issuer
  is already a member. Mitigation: a dedicated issuer per cluster; OQ-7
  asks whether to require the pod-name prefix to match.
- **R-6 (custom verifier).** The client verifier replaces rustls's name
  step. A mistake there is a silent authentication bypass. Mitigation: it
  delegates everything except the name to library code, 11a's negative
  tests cover each refusal, and the lot gets a security-focused review.
- **R-7 (classical key exchange).** Recorded peer traffic could be
  decrypted by a future quantum adversary. Accepted for v1; revisit with
  the provider decision (D-11).
- **R-8 (unverified Kubernetes staging).** The existing README already
  flags the stager as not yet run on a cluster; the sidecar variant
  inherits that. Mitigation: 11g's lab run is an acceptance item, not an
  option.

## 16. Verification index

Verified by reading sources at `a6113b1`:

- Peer listener, dispatch, per-call client, capability probe and frame
  bounds: `crates/opendb-consensus/src/raft.rs` (`serve_peer_rpc*`,
  `handle_peer_rpc`, `TcpRaftNetwork`, `probe_peer_snapshot_capability`,
  `read_json_frame_after_first_byte_bounded`). The first-byte argument of
  §8.2 follows from the last function: a length above 16 MiB is refused
  before allocation, and `0x16` as a first byte always exceeds it.
- Leader ID type: `leader_id_adv::LeaderId<u64, OpenDbRaftNodeId>`, so a
  vote carries a node ID to check under T-4.
- Forward ingress, fixture authenticator and client error classes:
  `forward.rs`; feature gating in `lib.rs`, `build.rs`, `main.rs`.
- Gates and settings: `config.rs` (`validate_forwarding_gates`,
  `validate_snapshot_gates`, `parse_node_id`, `forward_peers`).
- pgwire TLS and secret-file checks: `pgwire/tls.rs`, `pgwire/secret_file.rs`.
- Deployment: `deploy/k8s/base/*.yaml`, `deploy/k8s/README.md`,
  `deploy/docker/Dockerfile.node` (Debian slim base); operator scope in
  `crates/opendb-operator/src/{main,crd}.rs` and `rbac.yaml`.
- Locked libraries and their declared licenses, from `Cargo.lock` and the
  crates' manifests: rustls 0.23.46 (`Apache-2.0 OR ISC OR MIT`),
  rustls-webpki 0.103.17 (`ISC`), tokio-rustls 0.26.4 and rustls-pki-types
  1.14.1 (`MIT OR Apache-2.0`), ring 0.17.14 (`Apache-2.0 AND ISC`).
- In those sources: `EndEntityCert::valid_uri_names()` exists;
  `WebPkiClientVerifier::builder_with_provider` and `with_crls` exist;
  rustls's server keeps the client certificate chain in resumption state
  and gives stateful tickets a 24-hour lifetime; `ring` reports no FIPS
  mode; webpki's validity field is not public.

Not verified; each is assigned to a lot:

- **UNVERIFIED-1 (11a).** How to read `notBefore` / `notAfter`. Preferred: a
  bounded reader of the validity field only, cross-checked against the
  dates in webpki's `CertExpired` / `CertNotValidYet` errors. Fallback: a
  parser crate, which would be a new dependency and an owner decision.
- **UNVERIFIED-2 (11a).** The exact rustls 0.23 public helper for
  client-side chain verification without a name check.
- **UNVERIFIED-3 (11b).** Handshake cost. The figures in D-12 are
  estimates.
- **UNVERIFIED-4 (11b).** That openraft 0.10.2 backs off on
  `RPCError::Unreachable` for append and vote the way the existing code
  assumes for oversized payloads.
- **UNVERIFIED-5 (11g).** cert-manager CSI driver attribute names and
  pod-name templating; native sidecar support in the lab's k3s version;
  Secret update propagation through the stager.
- **UNVERIFIED-6 (11g).** Which pinned image supplies `openssl` for lab
  material.
- **UNVERIFIED-7 (11g, if OQ-1 is yes).** The `rcgen` version, its
  dependency tree and each license (`rcgen` itself is believed
  `MIT OR Apache-2.0`).
- **State of the art (§4).** Flag names and behaviors of etcd, CockroachDB,
  TiKV/PD and PostgreSQL are stated from the author's knowledge of their
  documentation and were not re-fetched in this session. A reviewer should
  spot-check the rotation and revocation rows.
- Nothing in this document has been run: there is no measurement, no test
  result and no lab result behind any statement above.

## 17. Decisions

Each names the recommended option. Build lots do not start on a decision's
surface before the owner answers.

- **D-1 PKI model.** Operator-provided files from any issuer; dedicated CA
  per cluster documented; no built-in CA, no auto TLS (§6.1).
- **D-2 Identity.** One URI SAN `opendb://<cluster>/node/<node>`; cluster
  and node proven by certificate; no allow-list (§6.2).
- **D-3 No hostname verification.** Identity, not address (§6.3).
- **D-4 Mutual authentication on every peer channel**, with sender
  consistency inside the channel (T-1, T-3, T-4; table in §6.2).
- **D-5 Snapshot gate.** `snapshots_permitted()` becomes
  `peer_auth_enforced()` or the fixture switch; snapshot D-9 provides the
  cluster-wide ordering (§11.1).
- **D-6 Forwarding.** Layered: mTLS underneath, `Hello` kept and bound to
  the certificate, fixture authenticator confined to the fixture build
  (§11.2).
- **D-7 Migration.** `off`, `permissive` with plaintext fallback, `strict`
  (§10.1).
- **D-8 Enforcement latch.** `strict` is an arm; refusal of plaintext
  starts on positive evidence from every member, durably, with an
  `immediate` override (§10.2).
- **D-9 Rotation.** Polling plus `SIGHUP` reload of leaf, key and bundle,
  all-or-nothing; revocation by lifetime and CA rotation; fraction-based
  expiry alarms (§12.1).
- **D-10 Failure semantics.** Transport failures are retryable network
  errors or closed connections; nothing reaches a fatal openraft path
  (T-5, §9). (Not to be confused with snapshot D-10, which §11 lifts.)
- **D-11 Crypto.** rustls, `ring` provider, TLS 1.3 only, FIPS and
  post-quantum as non-goals (§8.5).
- **D-12 Connections.** One per call, full handshake, no resumption, no
  early data; measured, with persistent connections as the declared remedy
  (§8.4).
- **D-13 Kubernetes and operator.** Mounted Secret or per-pod issuer,
  restartable stager, operator observes only (§12.2).
- **D-14 Observability.** One `peerTls` status block, fixed reason classes,
  rate-limited events (§13).

## 18. Open questions for the owner

- **OQ-1 First-party certificate helper.** Ship `opendb-node cert` with the
  new crate `rcgen` (`MIT OR Apache-2.0`) in the node binary (recommended:
  yes, in lot 11g, for self-deploy ergonomics, as CockroachDB does), or
  document `openssl` only and add no crate? Blocks only the helper part of
  11g.
- **OQ-2 Cluster-wide certificate.** Accept `opendb://<cluster>/node/*` so
  small deployments can use one certificate for all nodes, as etcd and
  CockroachDB deployments commonly do (recommended: no; it gives up T-4)?
  Blocks 11a.
- **OQ-3 Default mode.** Keep `off` as the silent default after this ships
  (recommended for the first release), and in a later release require an
  explicit `OPENDB_PEER_TLS_MODE` for any Raft-mode node, as CockroachDB
  requires `--insecure`? Blocks nothing now.
- **OQ-4 Latency budget for D-12.** What added commit latency is acceptable
  before persistent connections become mandatory? Proposed starting point:
  at most 1 ms added at p50 and 20% at p99 on the 3-node loopback bench,
  and zero additional elections in a 10-minute loaded soak. These are
  guesses of the same kind as snapshot D-8. Blocks the close of 11b.
- **OQ-5 Revocation lists.** Is "short lifetimes plus CA rotation" enough
  for v1 (recommended), or is a CRL file required before shipping builds
  may enforce? Blocks nothing if "enough".
- **OQ-6 Mesh attestation.** Should `OPENDB_PEER_NETWORK_AUTHENTICATED=on`
  ever lift snapshot D-10 without node-level mTLS, for deployments behind
  an authenticating mesh (recommended: no, and remove the unused
  constant)? Blocks 11e and 11f only if "yes".
- **OQ-7 Pod-name identities.** Accept any `<prefix>-<ordinal>` as node
  `<ordinal>` (recommended, simplest, R-5), or add a setting for the
  expected prefix and refuse others? Blocks 11a.
