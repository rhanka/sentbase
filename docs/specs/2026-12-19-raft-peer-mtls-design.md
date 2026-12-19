# Authenticated, encrypted peer transport (ODB-RAFT-11)

Date: 2026-12-19 (revision r2, 2026-12-19, see [Review r1 disposition](#19-review-r1-disposition))
Status: Design proposal, revision r2. No lot is built. Decisions D-1..D-19
are the author's recommendations; the owner decides, and OQ-1..OQ-11 need an
explicit answer before the lot that depends on them starts. This branch
changes documentation only.
Base: `origin/main` at `a6113b1` (lots 09a-09g of ODB-RAFT-09 merged).
Pinned libraries read for this revision: `openraft 0.10.2`, `rustls 0.23.46`,
`rustls-webpki 0.103.17`, `tokio-rustls 0.26.4`, `rustls-pki-types 1.14.1`,
`ring 0.17.14` (all already in `Cargo.lock`).
Companion documents: `docs/specs/2026-12-16-raft-snapshots-design.md` ("the
snapshot spec"; its decisions are cited as "snapshot D-n", its rules as
"Rule S-n") and `docs/notes/raft-not-leader-forwarding-v2-2026-12-11.md`
("the forwarding note").

Revision r2 folds in a cross-family design review of r1 (`460ef03`):
VERDICT CHANGES with 2 P0, 9 P1 and 4 P2. Every finding was re-checked
against the repository and the pinned library sources before it changed this
text; §19 lists each finding, its verdict and where r2 addresses it. The two
P0 findings changed the design, not only its wording: r1 let a plaintext
stream outlive the cutover, and r1 claimed cluster-wide properties from a
per-node latch.

Decisions are numbered D-1..D-19, rules T-1..T-11. §16 lists what was
verified by reading sources and what is `UNVERIFIED`.

## 1. Problem and goal

Nodes of one opendb cluster talk to each other over two TCP ingresses, and
neither authenticates its peer or protects its bytes:

| # | Fact on `main` (`a6113b1`) | Evidence |
|---|---|---|
| 1 | The Raft peer listener spawns one task per accepted socket, with no bound on tasks or idle time, reads one frame and dispatches AppendEntries, Vote, InstallSnapshot or SnapshotCapability into the Raft core with no peer identity | `serve_peer_rpc_with_listener()` / `handle_peer_rpc()` in `crates/opendb-consensus/src/raft.rs` |
| 2 | The frame length is bounded before allocation, but the bound is 16 MiB and it is applied before any authentication, so any TCP peer can make the listener allocate up to 16 MiB per connection | `read_json_frame_after_first_byte_bounded()`, `MAX_RAFT_RPC_FRAME_LEN` |
| 3 | The Raft client opens a fresh plaintext `TcpStream` per RPC, per snapshot transfer and per capability probe. Append and vote ignore their `RPCOption`, and `write_json_frame` never flushes | `TcpRaftNetwork::call()`, `full_snapshot()`, `probe_peer_snapshot_capability()`, `write_json_frame()` |
| 4 | Forwarding transport exists only in `test-forward-auth` fixture builds. Its authenticator trusts the `Hello{node_id}` claim against the configured member set, and its budget clock assumes a shared fixture clock | `#[cfg(feature = "test-forward-auth")] pub mod forward` in `lib.rs`; `ForwardServer::handle_connection()` in `forward.rs` |
| 5 | Shipping builds refuse `OPENDB_FORWARD_WRITES=on`, `OPENDB_RAFT_SNAPSHOTS=on` and both test switches "until ODB-RAFT-11" | `validate_forwarding_gates()` / `validate_snapshot_gates()` in `crates/opendb-node/src/config.rs`; snapshot D-6/D-10 |
| 6 | There is no authenticated cluster identity. openraft's `cluster_name` is the constant `opendb-root-range`, and "same cluster" is approximated by the bootstrap replica ID set, which the base Kubernetes manifest fixes at `{0,1,2}` | `root_range_raft_config()`; `bootstrap_replica_node_ids` checks; `deploy/k8s/base/statefulset.yaml` |
| 7 | TLS exists for pgwire only: server-side, no client certificate, rustls with the `ring` provider, material loaded once at startup | `crates/opendb-node/src/pgwire/tls.rs`, `secret_file.rs` |
| 8 | The operator is status-only: it reads pods and `/status` and patches `OpenDbCluster`. It reads no Secret. Its `/status` decoder denies unknown fields, while the node already emits fields it does not know | `crates/opendb-operator/src/{main,recovery}.rs`, `deploy/k8s/base/rbac.yaml`, `crates/opendb-node/src/health.rs` |

Goal: every byte exchanged between two nodes travels on a mutually
authenticated, encrypted channel on which each side has proven it is node
`N` of cluster `C`; a live plaintext cluster can reach that state without
losing quorum under stated preconditions; and once the whole fleet enforces
it, the features gated by snapshot D-10 become available in shipping builds.

Channels in scope: Raft JSON RPCs (AppendEntries, Vote, the refused legacy
InstallSnapshot); binary snapshot transfer (snapshot spec §8.1); the
`SnapshotCapability` advertisement (snapshot D-9); follower write forwarding
(forwarding note §3.7).

What a guarantee covers (new in r2, D-15). **Local enforcement gives local
channel properties**: this node accepts and dials only authenticated
streams. **Cluster-wide properties** (no unauthenticated party influenced
replicated state or acknowledgments) hold only when all of these do: the
cluster started from uncontaminated state, node identities are unique,
every member durably enforces, and the peer network was isolated from
untrusted writers and observers for as long as any member accepted
plaintext. This design provides the first; it makes the second observable
and gates features on it; it cannot prove the "isolated until then" part,
which is an operator precondition (§10.1).

## 2. Non-goals

- No Byzantine fault tolerance. A member holding a valid certificate and key
  is trusted to follow the protocol (§3).
- No protection of a plaintext or mixed cluster against an on-path attacker.
  Phases 0-2 of the migration (§10) claim nothing.
- No encryption at rest.
- No change to pgwire client authentication or pgwire TLS. No TLS on the
  health or admin HTTP listeners.
- No built-in certificate authority, automatic issuance or join tokens (D-1).
- No hostname or IP verification of peers (D-3), no Common Name semantics.
- No FIPS mode and no post-quantum key exchange in v1 (D-11).
- No connection pooling or multiplexing of Raft RPCs in v1 (D-12).
- No replicated cluster UUID (D-2).
- No operator-driven issuance or rotation; the operator observes, and its
  observation never authorizes a security transition (D-13).
- No in-place downgrade of a live member after cutover (D-15).
- No Python anywhere.

## 3. Threat model

In scope once the fleet enforces (D-15):

| ID | Adversary | Example | Defense |
|---|---|---|---|
| A-1 | Passive observer on the peer network | Reads replicated rows, forwarded SQL, snapshot bytes | TLS 1.3 encryption (D-11) |
| A-2 | Active on-path attacker | Injects or alters AppendEntries, forges a snapshot, replays a vote | TLS 1.3 integrity; no 0-RTT; mutual authentication (T-1) |
| A-3 | Unauthorized process that can reach a peer port | Another tenant's pod sends Vote frames or a state-replacing snapshot | Client certificate required before any application byte (T-1, T-2) |
| A-4 | Node of another opendb cluster | A joiner wired to the wrong peer list; two clusters sharing an issuer | Cluster name bound in the certificate, checked on both sides, never bypassed by fallback (D-2, T-3, D-7) |
| A-5 | Member speaking as another member | A learner sends Vote as node 1; a follower forwards a unit with another origin | Sender consistency (T-4); one canonical identity per node (D-2) |
| A-6 | Holder of a superseded credential | Decommissioned node, leaked old key | **Bounded, not immediate**: the credential stays trusted until it expires or every trust path to it is removed (D-9). Maximum leaf lifetime, expiry at use, no resumption, bounded connection lifetime |
| A-7 | Unauthenticated resource exhaustion on the peer port | Idle sockets, 16 MiB allocations | Admission bounded from `accept`; no application allocation before authentication once enforcing (T-2) |

Out of scope, stated so nobody assumes otherwise:

- **A compromised member.** Raft is crash-fault tolerant. A voter whose key
  is stolen can break safety with or without this design. Per-node identity
  limits what a non-voter certificate can do and makes misuse attributable.
- **A compromised CA key, issuer policy or host root.** Whoever can obtain a
  certificate for an exact cluster and node ID is that node. Permission to
  obtain *a* cluster certificate must not imply permission to obtain *any*
  node ID; that is the issuer's job (§6.1), and the node cannot check it.
- **Tampering during plaintext phases.** An on-path party active while any
  member accepted plaintext may have affected Raft state or acknowledgments.
  No later handshake can validate prior history. Evidence of it is a
  recovery incident, not something enforcement repairs.
- **Volumetric denial of service.** T-2 bounds memory and pending work. A
  sender who saturates the admission pool can delay legitimate handshakes
  past the election timeout (F-10).
- **Traffic analysis**, **harvest-now-decrypt-later** (R-7), and **wall-clock
  attacks** (a wrong clock costs connectivity, never safety, F-6).

## 4. State of the art

Corrected in r2 from the review's cited sources (etcd 3.6 documentation and
`client/pkg/transport/listener.go`; CockroachDB `rotate-certificates`,
`cockroach-cert` and transport-layer-security reference pages; PingCAP
`enable-tls-between-components` and `tiup-component-cluster-tls`; PostgreSQL
`ssl-tcp`, `libpq-ssl` and `protocol-replication`). Those pages were not
re-fetched by the author in this session (§16).

| Topic | etcd 3.6 | CockroachDB | TiKV / PD | PostgreSQL physical replication | opendb (this spec) |
|---|---|---|---|---|---|
| Peer material | Separate peer credentials: `--peer-cert-file`, `--peer-key-file`, `--peer-trusted-ca-file` | Node certificate and key in `--certs-dir`; one shared principal, which does not require copying one private key | Distinct key pairs per component; TiKV `ca-path` / `cert-path` / `key-path`, PD `cacert-path` | Server `ssl_cert_file` / `ssl_key_file`; standby `sslcert` / `sslkey` / `sslrootcert` | `OPENDB_PEER_TLS_CERT` / `_KEY` / `_CA`, separate from pgwire material (D-1) |
| Mutual auth | Setting a trusted CA also requires client certificates; `--peer-client-cert-auth` | Always, unless `--insecure` | When the CA is set | Needs a client CA and a matching `hostssl` rule with `clientcert=verify-full` | Always inside TLS (T-1) |
| Who is the peer | SAN check; optional CN and hostname restrictions | CN `node` plus address SANs | Optional CN list, which can name roles rather than members | CN mapped to a role; hostname under `verify-full` | URI SAN naming cluster and node, checked against the intended target (D-2, D-3) |
| Wrong-cluster guard | Cluster ID on peer requests | Cluster ID check | Cluster ID from PD | Distinct system identifier from `IDENTIFY_SYSTEM` | Cluster name in the certificate (T-3); bootstrap-set check kept behind it |
| Rotation | Leaf re-read on new connections; CA pools built at configuration time | Node **and CA** reload on `SIGHUP` | Material re-read on new connections | Server files reloaded on reload; existing replication streams are not renegotiated | Polling plus `SIGHUP`, leaf and bundle, one consistent generation (D-9) |
| Plaintext to TLS | Peer URL change needs a member update **and restart**; not by itself a verified zero-downtime migration | Not documented as an in-place migration from `--insecure` | TiUP limits TLS toggling to a single-PD-node cluster | `hostssl` / `hostnossl`; `sslmode=prefer` is a compatibility option that permits plaintext | `off`, `permissive`, `strict`, with an evidence-based latch and an isolation precondition (D-7, D-8, D-15) |
| Revocation | Peer CRL file | CRLs unsupported; OCSP setting off by default; the certificate CLI defaults to long lifetimes, so short lifetimes are a strategy, not a default | No CRL documented | CRL files and directories, server and libpq | Bounded lifetime, expiry at use, CA rotation; CRL conditional on the owner's cutoff (D-9, OQ-5) |

What this design takes: mutual TLS as the only secure mode and no-restart
rotation of leaf and CA (CockroachDB); peer material separate from
client-facing material, and no "encrypted but unauthenticated" mode (etcd's
`--peer-auto-tls` is the counter-example); the both-accepted migration
vocabulary, with PostgreSQL's own caveat that the permissive setting is a
compatibility option (snapshot D-10 already recorded the same lesson).

What it declines: allow-lists of member names as the identity mechanism. A
CN list that names roles need not change with membership, but it then cannot
say *which* node is speaking, which T-4 needs.

No comparable system documents a verified, automatic, zero-downtime
plaintext-to-mTLS migration. The mechanism of §10 is therefore this
project's own, and is specified and tested as such.

## 5. Design rules

Every lot in §14 preserves these; acceptance tests name them.

- **Rule T-1 (mutual, always).** A TLS peer connection is accepted only with
  a client certificate that satisfies the peer profile (§6.3) under the
  node's current trust bundle, and a client continues only if the server
  certificate does. No server-only TLS, no "encrypt without verifying".
- **Rule T-2 (bounded from accept, nothing before authentication).** A
  connection holds a bounded admission permit from `accept` until it is
  authorized or closed, under one deadline that includes byte
  classification (§8.2). On a TLS connection no application frame is read,
  no buffer sized from peer input is allocated and no Raft or store call is
  made before the handshake completed and T-3 passed.
- **Rule T-3 (same cluster, expected node).** After every handshake each
  side derives the peer identity `(C, N)` from the verified leaf. The server
  requires `C` to equal its own cluster name. The client requires that and
  `N` equal to the node it intended to dial. A mismatch closes the
  connection before any application byte is sent or read, and is never
  followed by a plaintext attempt (D-7).
- **Rule T-4 (sender consistency).** On an authenticated stream, anything
  that names its sender must name the certificate's node, checked before any
  effect: the leader or candidate ID of a request vote **before any vote
  observation** (including the legacy InstallSnapshot dummy append and the
  binary snapshot header); the `PeerHello` response cluster and node; the
  forward `Hello`, `HelloAck`, unit origin and response request ID. All
  chunks and acknowledgments of a transfer are bound to the one authorized
  stream. Historical log IDs, membership entries and higher votes inside
  *replies* may legitimately name another node and are not checked.
- **Rule T-5 (transport failure is a network error).** No TLS, certificate,
  identity, reload or latch failure reaches openraft except as
  `RPCError::Network` / `RPCError::Unreachable` on a `RaftNetworkV2` method,
  or `StreamingError::Unreachable` / `Closed` on `full_snapshot`.
  `StreamingError::StorageError` and storage notifications are never built
  for a transport condition, and no such failure is returned through
  `RaftLogStorage`, `RaftStateMachine`, `build_snapshot()`,
  `install_snapshot()`, `get_current_snapshot()` or `purge()` (§9). Extends
  Rule S-8.
- **Rule T-6 (reload never degrades).** A reload installs one complete,
  validated, mutually consistent generation or changes nothing.
- **Rule T-7 (enforcement is monotonic).** Once a node enforces (§10.3) it
  never accepts or dials plaintext again in this data directory without a
  stopped-node operator action. In one process `peer_auth_enforced()` only
  moves from false to true.
- **Rule T-8 (permissive claims nothing).** While a node is not enforcing,
  no feature gated by snapshot D-10 is available on it, and a TLS connection
  it makes grants nothing a plaintext connection would not.
- **Rule T-9 (`off` is wire-compatible).** With `OPENDB_PEER_TLS_MODE=off`
  the bytes on every peer channel are those of `main`. Admission bounds,
  whole-exchange deadlines and flushes (T-2, T-11) apply in every mode and
  are not wire changes. Every lot keeps `off` working.
- **Rule T-10 (provenance is a property of the stream).** Every accepted or
  dialed stream carries an immutable record: `Plaintext` or
  `Tls{peer identity, material generation}`, plus the enforcement
  generation it was admitted under. Whether a stream is authenticated is
  read from that record and **never inferred from the current mode**. In a
  shipping build, snapshot receive and send, capability evidence,
  `PeerHello` and forwarding require a `Tls` stream authorized for that
  channel. Plaintext snapshot permission exists only through the fixture
  switch in a fixture build, and is a separate predicate.
- **Rule T-11 (one budget per exchange, flush before waiting).** Every
  exchange runs under one absolute deadline covering resolve, connect,
  handshake, any permitted retry, write, flush and read. A writer flushes
  before it waits for a reply and before it closes. Server reads and writes
  are bounded.

## 6. PKI and identity

### 6.1 D-1 — PKI model: operator-provided files

**Decision.** The node consumes three PEM files and issues nothing:
`OPENDB_PEER_TLS_CERT` (chain, leaf first), `OPENDB_PEER_TLS_KEY` (one
unencrypted block, read through `secret_file::open_owner_only`) and
`OPENDB_PEER_TLS_CA` (one to sixteen CA certificates, used for both
directions, never the system store).

Any issuer that produces those files works. The documented deployment is
one dedicated CA per cluster. Whatever the issuer, it must authorize a
request for the **exact** cluster name and node ID to the workload that is
that node; namespace separation alone does not establish this. A peer key
must not be the pgwire key: the two have different audiences and lifetimes,
and startup refuses a peer key file that is the same file as the pgwire one.

Alternatives considered: a built-in CA (rejected: a CA key in a data
directory, a new enrollment protocol); self-signed auto TLS (rejected: no
authentication); cert-manager as the model (rejected as the model, kept as
a provisioning path, §12.2); an operator-attested network through
`OPENDB_PEER_NETWORK_AUTHENTICATED`, a constant declared in
`not_leader_retry.rs` with no Rust consumer (rejected, OQ-6).

Self-deploy ergonomics. r1 recommended a first-party signer,
`opendb-node cert`, built on `rcgen`. r2 withdraws that recommendation
(OQ-1): the review is right that "one new crate" was only the direct edge
(`rcgen`, `time` and `yasna` are all absent from `Cargo.lock`), and a signer
in the node binary means CA key handling in a server process. v1 ships
documented `openssl` issuance and inspection (§12.4). An offline helper can
be reconsidered later as its own decision.

### 6.2 D-2 — Node identity: one canonical URI SAN

**Decision.** A peer leaf carries exactly one subject alternative name of
type URI in the `opendb` scheme, in one of two canonical ASCII forms:

```
opendb://<cluster-name>/node/<decimal>
opendb://<cluster-name>/node/<prefix>-<decimal>     (only with the prefix setting)
```

- `<cluster-name>` equals `OPENDB_CLUSTER_NAME` byte for byte: a lowercase
  DNS-1123 subdomain (at most 253 bytes, valid labels).
- `<decimal>` is a canonical `u64`: digits only, no sign, no leading zero
  (except `0`), no overflow.
- The second form is accepted only when the node sets
  `OPENDB_PEER_TLS_NODE_NAME_PREFIX`, and only with exactly that prefix (the
  StatefulSet name). It exists because per-pod issuers template the pod
  name. r1 accepted any `<prefix>-<ordinal>`, which let two workloads
  resolve to one voter; r2 does not (OQ-7).
- Refused: zero or several `opendb` URIs, a second identity that fails to
  parse, the scheme in another case, percent-escapes, a port, user info, a
  query, a fragment, a trailing slash, non-ASCII bytes, another prefix.
  Other SAN types and the subject CN are ignored.

`--node-id` itself keeps its lenient grammar (`parse_node_id()` accepts
leading zeros and any pod-name prefix). The certificate grammar is stricter
on purpose: the node compares the *numeric* ID from its settings with the
canonical identity in its leaf.

How a peer proves it is node `N` of cluster `C`: it completes a TLS 1.3
handshake (proof of key possession through CertificateVerify, never
replaced by an assertion) with a leaf that satisfies §6.3 under the
verifier's bundle; the leaf's identity names `C` and `N`; the verifier's
reference identity comes from its own trusted configuration (its cluster
name, and the Raft ID it dialed), never from the peer.

A node checks itself at startup and on every reload, and binds its identity
durably: `<data_dir>/root-range/peer-identity.json` records
`{cluster, node_id}` the first time the mode is not `off`. It is validated
before any mutation at every later start and is **not** removed by the
enforcement reset procedure (§10.5), so a data directory cannot be
restarted under another cluster name or node ID.

Authorization after authentication, per channel:

| Channel | Server requires | Client requires |
|---|---|---|
| AppendEntries, legacy InstallSnapshot | T-3; `rpc.vote.leader_id.node_id == N` before the append or the dummy append | Server is the dialed target |
| Vote | T-3; `rpc.vote.leader_id.node_id == N` before `raft.vote` | Server is the dialed target |
| Binary snapshot stream | T-3; header `vote.leader_id.node_id == N` before the vote observation; all later chunks on the same stream; then the receiver checks of snapshot spec §8.2 | Server is the dialed target; acknowledgments read from the same stream |
| SnapshotCapability, PeerHello | T-3: any member of `C` may ask | Server is the dialed target; for PeerHello the response `cluster` and `nodeId` equal the channel identity |
| Forward `Hello` and unit | T-3; `Hello.node_id == N`; `N` in the leader's effective membership at Hello and again before dispatch; `origin_node_id == N` | Server is the dialed target and `HelloAck.node_id` equals it and the intended leader; the response carries the request ID sent |

A forwarded unit whose origin does not match is detected after a slot was
acquired. In a shipping build the slot is released at once, no handler is
called and the connection is closed without an outcome frame. The fixture
build keeps its existing `57P03` outcome so its tests do not change.

Raft RPCs are not filtered by current membership: a server must answer a
leader or candidate it does not yet know as a member (a node lagging a
membership change; an empty joiner). Membership decides who counts; the
transport decides who is speaking.

Interactions:

- *Wrong-cluster refusal* moves to the first handshake, in both directions,
  and works for equal bootstrap sets. The bootstrap-set check of snapshot
  spec §8.4 stays behind it. This holds only between nodes that use TLS: a
  join performed with the mode `off` keeps today's behavior and is outside
  the guarantee.
- *09g join.* In a shipping build with the mode not `off`, a leader calls
  `add_learner` only if it enforces and holds a fresh authenticated
  `PeerHello` from the joiner reporting `enforced: true` (D-16). A strict
  joiner alone would not stop a permissive leader from sending its entries
  elsewhere, so both ends are required. The existing fresh-capability checks
  before a learner send and before promotion stay, including for a learner
  whose promotion is pending, and membership is rechecked around promotion.
- *Identity reuse.* A voter whose data directory was wiped is not a new
  node. It must not restart under its old ID as an empty voter: the
  supported path is membership removal followed by a 09g join as a learner
  (with the same or a new ID), after the previous process is fenced. This is
  a Raft requirement that certificates do not relax; the runbook states it.
- *Snapshot D-9.* The three capability call sites (`promote` check,
  `full_snapshot` learner check, the prober) pass the expected node ID and
  the TLS runtime, so a capability `1` is attributable (§11.1).

Alternatives considered: allow-lists (§4); one certificate for all nodes or
a wildcard `node/*` (rejected: it cannot establish the expected target or
the sender; OQ-2); SPIFFE IDs (not adopted in v1; the form is compatible in
shape); a cluster UUID generated at genesis (deferred: a certificate cannot
carry a value that does not exist yet, and the root range has no control
record to replicate it in).

### 6.3 D-17 — Certificate profile and what verifies it

r1 said "the leaf must allow both usages" and left the proof to the stock
verifiers. The pinned sources do not support that: webpki's
`KeyUsage::server_auth()` and `client_auth()` are *required if present*, so
a leaf with no extended key usage passes; `valid_uri_names()` silently
drops entries that fail to parse or are not UTF-8, so it cannot prove the
absence of a malformed second identity; `anchor_from_trusted_cert()` checks
neither CA basic constraints nor validity; and the validity field is not
public.

**Decision.** One function, `authorize_peer()`, runs on both sides after the
handshake and before the first application byte, and the same checks run on
local material at load:

| Check | Local leaf | Remote leaf | Trust anchors | Mechanism |
|---|---|---|---|---|
| Chain, signatures, validity at `now` | yes | yes | n/a | rustls / webpki path building |
| Extended key usage contains `serverAuth` **and** `clientAuth`, explicitly | yes | yes | n/a | Two `verify_for_usage` calls with `KeyUsage::required(..)` (present in webpki 0.103.17) |
| Exactly one well-formed `opendb` identity, canonical form | yes | yes | n/a | Strict SAN decoding that reports errors (below) |
| Key usage allows digital signature | yes | yes | n/a | Strict decoding |
| `notAfter - notBefore` at most the maximum leaf lifetime (§12.1) | yes | yes | n/a | Strict decoding |
| Is a CA (`basicConstraints cA`), `keyCertSign`, currently valid | n/a | n/a | yes, at load and reload | Strict decoding |
| Identity equals own settings / expected target | yes | yes | n/a | T-3 |

The remote-leaf cost is two extra path verifications per connection; it is
part of what lot 11c measures (D-12).

"Strict decoding" needs SAN entries with errors, key usage, basic
constraints and validity, none of which the locked APIs expose. Two ways to
get them, and the choice is the owner's (**OQ-8**, blocks 11a):

1. *A reviewed parser crate* (recommended): `x509-parser`
   (believed `MIT OR Apache-2.0`; its tree, including `asn1-rs`,
   `der-parser`, `nom` and `time`, is not in `Cargo.lock` and is
   `UNVERIFIED-7`). It would parse only local material and remote leaves
   that webpki has already verified, so it never sees unauthenticated bytes.
2. *A bounded in-tree decoder* for the four fields: no new crate, but
   hand-written DER in the authentication path.

The CA profile the documentation requires: `basicConstraints` critical with
`cA` true, `keyCertSign`, and preferably a path length and a URI name
constraint for `opendb://<cluster>/`. An expired or not-yet-valid anchor in
the bundle is reported and ignored for path building; a bundle with no
usable anchor is refused (T-6).

### 6.4 D-3 — No hostname verification

**Decision.** Peers are verified by identity, not by address: no DNS or IP
SAN check, SNI disabled explicitly. This is sound because the reference
identity comes from trusted local configuration and the intended Raft ID,
the issuer enforces the assignment, and both peers prove key possession.

Construction (UNVERIFIED-2 of r1 is resolved): the client installs a custom
`ServerCertVerifier` whose `verify_server_cert` calls
`rustls::client::verify_server_cert_signed_by_trust_anchor` with a
`rustls::server::ParsedCertificate`, the root store, the presented
intermediates, the supplied time and the provider's algorithms. That helper
omits the name and revocation checks and nothing else. The signature
callbacks delegate to the provider's `verify_tls13_signature` (and its TLS
1.2 counterpart, unreachable because 1.2 is disabled) and advertise the
provider's schemes. The server uses a `ClientCertVerifier` built the same
way with client authentication mandatory. Identity and profile are then
checked by `authorize_peer()`; a failure there sends no application byte.

## 7. Configuration

| Setting | Default | Meaning |
|---|---|---|
| `OPENDB_PEER_TLS_MODE` | `off` (see OQ-3) | `off`: plaintext only. `permissive`: accept plaintext and mTLS, dial mTLS first, plaintext only toward peers that do not speak TLS (§8.3). `strict`: request enforcement (§10.3) |
| `OPENDB_CLUSTER_NAME` | unset | Cluster name `C`. Required when the mode is not `off` |
| `OPENDB_PEER_TLS_CERT` / `_KEY` / `_CA` | unset | The three files. Required when the mode is not `off`; validated if present in `off` |
| `OPENDB_PEER_TLS_NODE_NAME_PREFIX` | unset | Exact pod-name prefix accepted in identities (§6.2) |
| `OPENDB_PEER_TLS_MAX_LEAF_LIFETIME_DAYS` | `90` (OQ-5) | Longest accepted leaf validity period, local and remote |
| `OPENDB_PEER_TLS_RELOAD_SECS` | `30` | Reload polling period. `0` disables polling; `SIGHUP` still reloads |
| `OPENDB_PEER_TLS_ENFORCE` | `confirmed` | `confirmed` or `immediate` (§10.3). `immediate` is accepted only with the mode `strict` |
| `OPENDB_FORWARD_WRITES`, `OPENDB_RAFT_SNAPSHOTS` | `off` | Existing switches; `on` accepted when the mode is `strict` (§11) |

Everything is validated in `main.rs` before the data directory is created
or changed and before any bind: the settings, the three files, the profile
of §6.3, `peer-identity.json`, and both latches (the enforcement latch and
the snapshot latch). That validation also runs before a change to
standalone mode. A leaf that is expired or not yet valid refuses startup
when the mode is not `off`.

## 8. Transport

### 8.1 Where the code lives

- New module `crates/opendb-consensus/src/peer_tls.rs`: identity grammar,
  `authorize_peer`, verifiers, `PeerIdentity`, stream provenance (T-10), the
  `PeerTlsRuntime` handle (material generation, mode, enforcement state,
  counters), and the dial and accept helpers. Consensus never reads the
  environment or a file; the node installs validated material through one
  call, as it passes `SnapshotConfig` today.
- `crates/opendb-node`: settings, file reading, the reload task. The PEM
  scanner and descriptor checks of `pgwire/tls.rs` and `secret_file.rs` are
  moved to a module both callers import.
- The frame helpers in `raft.rs` and `forward.rs` become generic over
  `AsyncRead + AsyncWrite + Unpin` **and gain an explicit flush and a
  deadline** (T-11). Making them generic alone would be wrong: tokio-rustls
  buffers ciphertext like a `BufWriter`, and `write_json_frame` ends at
  `write_all` today, so a request could be stranded at the read turnaround
  or a reply discarded on drop.

Dependency edges to crates already in `Cargo.lock` (four, corrected from
r1): `opendb-consensus` gains `tokio-rustls 0.26` with default features
disabled and only `ring` (so the edge brings no second provider),
`rustls-pki-types 1`, `rustls-webpki 0.103` and `ring 0.17`. Licenses are in
§16. Each lot that adds an edge declares the crate manifest and the lock
entry as scope exceptions, regenerates the Cargo SBOM (`make sbom`) and
passes `make check-admission`, because the admission tooling hashes
manifests and lock inputs even when no package version changes.

Configuration construction, both ends:
`builder_with_provider(Arc::new(ring::default_provider()))
.with_protocol_versions(&[&TLS13])`. r1 named
`builder_with_protocol_versions`, which in rustls 0.23.46 takes the
process-default provider; that is not what this design wants. Resumption is
disabled on both sides (no tickets, no server session storage, client
resumption disabled), early data is disabled, SNI is disabled, and ALPN is
`opendb-peer/1` on the Raft ingress and `opendb-forward/1` on the forward
ingress. **Both** ends assert the negotiated protocol after the handshake
and close when it is absent or different.

### 8.2 Listener

Admission (T-2), in every mode:

1. The accept loop takes a permit from a bounded pending pool **before**
   spawning the connection task or peeking. With no permit the socket is
   closed at once.
2. One deadline starts at accept and covers first-byte classification, the
   TLS handshake and `authorize_peer`. Expiry closes the socket.
3. After authorization (or after classification, for plaintext) the
   connection moves to a bounded serving pool with a first-frame idle bound,
   bounded concurrent frame reads and an aggregate cap on bytes being read.
   Every exit releases its permits. Pre-authentication telemetry has bounded
   cardinality (§13).
4. The forward ingress keeps its own pools (32 pending, 16 unit slots,
   forwarding note §3.10); nothing is shared with the Raft ingress.

The pool sizes and the deadline are constants at first (proposed: 128
pending, 500 ms accept-to-authorization, 2 s first-frame idle). What this
buys is bounded memory and tasks. It does not guarantee that healthy peers
are served during a flood: a full pending pool drops legitimate handshakes,
and 500 ms already exceeds the 150-300 ms election timeout. The heartbeat
guarantee is therefore stated for non-saturating load only, and F-10
records the rest.

Dispatch on the first byte, without consuming it:

| First byte | Meaning | `off` | not enforcing | enforcing |
|---|---|---|---|---|
| `0x16` | TLS handshake record | close | TLS accept | TLS accept |
| `0x00`, `0x01` | JSON frame length | as today | as today, provenance `Plaintext` | close, counted |
| `0x53` (`S`) | Binary snapshot prologue | as today | as today, provenance `Plaintext` | close, counted |
| other | Unknown | close | close | close |

The sets are disjoint: a legal JSON length is at most `0x0100_0000`, and
`0x16` as a first byte always exceeds it. Inside TLS the existing dispatch
runs on the decrypted stream. The 16 MiB plaintext allocation of fact 2
stays reachable until the node enforces; the serving-pool byte cap bounds
its aggregate.

### 8.3 Dialer

`dial_peer(target_id, addr, channel, deadline)` replaces the three connect
sites in `raft.rs` (`call`, `full_snapshot`, the capability helper, which
gains the target ID it lacks today). The fourth site, the forward client in
`forward.rs`, is converted in lot 11i and is TLS-only.

- `off`: plaintext.
- Enforcing: TCP, TLS, `authorize_peer(expected = target_id)`. No fallback.
- Not enforcing (`permissive`, or `strict` before the latch): TLS first.
  Plaintext is used for this call **only** if the TCP connection succeeded
  and the peer closed or reset it before sending any TLS record, which is
  how a peer that does not speak TLS behaves (an old binary reads the
  ClientHello as a frame length above 16 MiB and closes). There is **no
  plaintext attempt** after a chain, validity, profile, ALPN, identity or
  sender refusal: a peer that speaks TLS and is refused stays refused.

The "does not speak TLS" memory is per target, lasts at most 30 s, is
cleared immediately by any authenticated success with that target, and is
never consulted for a probe that grants authority (`PeerHello`, capability):
those are TLS-only in every mode. On a `strict` node it is discarded for
good, for a target, at the first authenticated success, and entirely at
cutover (§10.3).

r1 fell back after an identity refusal, on the argument that `permissive`
claims nothing. The review is right that this defeated wrong-cluster
refusal during migration (A-4) and hid a mis-issued certificate behind
working traffic. The cost of r2's rule is that a node rolled to
`permissive` with a certificate its peers refuse is cut off at once instead
of being flagged. One node at a time, that keeps quorum, and it is found in
phase 1.

The review also asked for plaintext dialing to be limited to an explicit
operator list of legacy targets. r2 does not adopt that as the default
(OQ-9): an on-path party that can forge "does not speak TLS" can equally
write plaintext to a non-enforcing listener, which accepts it by
definition, and phases 0-2 already require an isolated network (D-15); the
list would need an edit on every node at every peer restart.

### 8.4 D-12 — One connection per call, full handshake, no resumption

**Decision.** v1 keeps a fresh connection per RPC, transfer, probe and
forwarded unit, each with a full TLS 1.3 handshake.

Rationale: the stateless-per-call client is a tested property (snapshot
spec §8.1); every connection re-verifies against the current bundle and
time; no 0-RTT means no replayable request.

Deadlines (T-11). Append and vote take one absolute budget from
`RPCOption::soft_ttl()` and apply it to the whole exchange, including the
one permitted plaintext retry. Without it a stalled peer would hold a
heartbeat call open indefinitely: openraft's heartbeat sender counts the
failure at its interval but keeps polling the late call. `full_snapshot`
keeps its step, overall and cancellation bounds; capability and
`PeerHello` probes keep their timeouts; forwarding counts TLS and `Hello`
inside the submission budget (§11.2).

Cost is estimated, not measured (`UNVERIFIED-3`): one extra round trip and
some hundreds of microseconds of CPU per side for the handshake, plus the
two profile verifications of §6.3. Lot 11c measures it under OQ-4. If it
misses, the remedy is a persistent authenticated connection per peer as its
own Track item, with a connection lifetime bound (§12.1); a miss blocks the
release until a measured remedy exists.

### 8.5 D-11 — Crypto choices

**Decision.** rustls 0.23 through tokio-rustls; the `ring` provider, chosen
explicitly; TLS 1.3 only on peer channels; the provider's default suites
and groups; leaf keys of any type webpki verifies with `ring`, ECDSA P-256
recommended; FIPS and post-quantum key exchange are non-goals, and
`/status` reports `fips: false`.

`aws-lc-rs` was considered and not chosen: permissively licensed, but it
adds a C and CMake build to the pinned images and a second crypto
implementation, and its distinguishing features are non-goals here.
Provider selection lives in one function.

## 9. Failure semantics (D-10, Rule T-5)

A transport failure is a partition, never a crash and never a storage
error. The retry behavior below is what the pinned openraft does, read in
`replication/backoff_state.rs`, `replication/mod.rs`,
`replication/snapshot_transmitter.rs`, `core/heartbeat/heartbeat_send.rs`
and `errors/streaming_error.rs` (UNVERIFIED-4 of r1 is resolved, and r1's
"no handshake storm" claim is withdrawn).

| Site | Failure | Mapped to | What openraft then does |
|---|---|---|---|
| `append_entries` (replication) | Transient: resolve, connect, I/O, deadline | `RPCError::Network` | Adds 2 to the error rank; backoff starts above rank 20 |
| same | Persistent: refused chain, validity, profile, ALPN or identity, **including a refusal during the handshake**; unusable local material | `RPCError::Unreachable` | Adds 100 to the rank, so backoff starts at once |
| `vote`, heartbeat | Either class | Same variants | No backoff exists on these paths: a failed vote is simply not counted and each election sends fresh requests; a heartbeat is retried at its interval. The dialer therefore keeps its own per-target refusal memory (at most 1 s) and answers `Unreachable` from it without dialing |
| `full_snapshot` | Transport or authentication failure | `StreamingError::Unreachable` | Snapshot transmitter backs off, then retries with a fresh transfer ID |
| `full_snapshot` | Cancellation | `StreamingError::Closed` | Transmission ends quietly |
| `full_snapshot` | (never) | `StreamingError::StorageError` | **Must not be built for transport**: it becomes a storage notification and `Fatal` |
| Capability and `PeerHello` probes | Any failure | `unknown` | No capability `0`, no latch change. The snapshot D-3 flag is set only by a decoded qualifying refusal, as today |
| Forward client | Any failure before the unit write starts, including TLS, identity, `Hello` and version mismatch | `NotSent` / `IncompatibleVersion` (0A000) | Definite; nothing was sent |
| Forward client | Failure after the unit write started, including a failed flush | `AfterSend` | 08007 for an unresolved commit unit, no replay; definite failure for a dry run |
| Peer or forward listener | Handshake failure, T-3 or T-4 refusal, deadline | Connection closed; counter; rate-limited event | No Raft call, no vote observation, no response frame, permits released |
| Reload | Unreadable, invalid or inconsistent generation | Previous generation kept | Node keeps serving (T-6) |
| Enforcement latch | See §10.3 | Never a storage callback | Startup failure, or stay not enforcing |
| Local leaf expires while running | The node stops offering it (§12.1); handshakes fail both ways | Network errors | Partitioned until a reload; it does not exit |

Why none of this becomes `Fatal`, and how each lot must show it:

1. The dialer is called only from `RaftNetworkV2` methods, the probers and
   the forward client.
2. The listener reaches `raft.append_entries`, `raft.vote` and
   `install_full_snapshot` only after T-3 and T-4.
3. An install admitted on an authorized stream carries its admission as a
   token into `install_snapshot` (snapshot spec DEV-3) and completes, with
   its queued purge, even if the acknowledgment cannot be delivered or the
   stream's material generation is later revoked. Storage never rechecks
   TLS.
4. Each lot **audits every error conversion** on the changed paths: which
   `From` impls and `?` sites can carry a transport error, and where they
   end. A grep for `peer_tls` inside the storage and state-machine
   implementations, `purge`, `install_snapshot`, `build_snapshot` and
   `get_current_snapshot` is kept as a second check; alone it cannot prove
   an indirect path absent, which r1 implied.
5. No `unwrap`, `expect` or indexing on bytes from a certificate or a
   handshake.

The only transport-related conditions allowed to stop a node are startup
validation failures, before anything is bound or written.

## 10. Migrating a live cluster

### 10.1 D-15 — What the migration does and does not guarantee

**Decision.** The migration preserves availability. It does not retroactively
secure anything.

- Phases 0-2 require the peer network to be isolated from untrusted writers
  and observers. So does any later recovery step that lets a member accept
  plaintext. Where that cannot be assured, the supported alternative is a
  **coordinated strict cutover**: stop all nodes, verify the state is
  trusted, start all of them with `strict` and `OPENDB_PEER_TLS_ENFORCE=immediate`.
  Which of the two a deployment may use is an owner policy question
  (**OQ-10**).
- A phase-3 voter still trusts a leader that is in phase 1 or 2 and accepts
  unauthenticated traffic. Local enforcement therefore says nothing about
  the cluster. The cluster-wide statement needs every member enforcing,
  which the node tracks as `peer_fleet_enforced()` (§10.4) and which gates
  the features of §11.
- An enforcing cluster cannot be rolled back member by member while live.
  Reopening one member to plaintext reintroduces the boundary for the whole
  cluster, whatever its neighbors do.
- A pre-ODB-RAFT-11 binary ignores the latch file. Nothing in a data
  directory stops an old binary or a restored directory from starting in
  plaintext. Keeping them out is operational: the enforcing members refuse
  their plaintext, and the runbook requires a restored node to be verified
  and re-admitted as in §6.2.

### 10.2 D-7 — Three modes

| Phase | Each node | Listener | Dialer | Claims |
|---|---|---|---|---|
| 0 | `off` (today, and old binaries) | plaintext | plaintext | none |
| 1 | `permissive` | plaintext and mTLS | mTLS first; plaintext only to peers that do not speak TLS | none (T-8) |
| 2 | `strict`, latch not written | as phase 1 | as phase 1 | none (T-8) |
| 3 | `strict`, enforcing | mTLS only | mTLS only | local channel properties |
| 3+ | every member enforcing | mTLS only | mTLS only | cluster-wide, under D-15; D-10 features available |

Phase 1 doubles as the binary upgrade and interoperates with old binaries.
Restarting one node at a time, with certificates that validate, cuts no
node off in phases 0-2. A node whose certificate is refused is cut off
immediately (§8.3), which costs one node and is the signal to stop.

Split brain is not possible at any step: a refused connection is a
partition. What r1 called "never affects safety" is narrowed: transport
refusals never do; plaintext accepted during phases 0-2 is covered by the
isolation precondition, not by this design.

Membership is frozen for the duration of a migration (runbook rule). The
node enforces the part it can: any membership change invalidates the
evidence of §10.3, so the latch cannot be written across one.

### 10.3 D-8 — Enforcement latch: evidence, cutover and durability

`OPENDB_PEER_TLS_MODE=strict` is the operator arm. The node enforces once it
holds `<data_dir>/root-range/peer-tls-enforced.json`:

```
peer_auth_enforced() = mode == strict && latch_present && cutover_complete
```

**Evidence (confirmed path).** For every other member `M` of the non-empty
effective membership (the union of joint configurations, voters and
learners), within a freshness window measured on the monotonic clock, the
node holds both:

- an **outbound** `PeerHello` that it dialed to `M`'s membership address,
  over a `Tls` stream authorized as `M`, whose response carries
  `helloVersion` 1, this cluster, node `M`, and a mode of `permissive` or
  `strict`; and
- an **inbound** `PeerHello` received on a `Tls` stream authorized as `M`.

Both must have been taken under the same full membership log ID and the
same local material generation. r1 required only the outbound half and
argued the reverse direction followed from symmetry; that ignored
asymmetric routing and `M`'s own dial state. Evidence is invalidated by a
newer failure for the same member, a membership change, a reload, or a
change in `M`'s reported process generation (a restart); late results for
an older request are discarded; unknown membership blocks. `{self}` needs
no probe; an empty membership cannot latch.

**Cutover (P0 of the review).** Writing a file is not enough: a stream
classified as plaintext in phase 2 may be anywhere in its life when the
latch appears. The transition is one serialized procedure, holding a
cutover lock that plaintext admission also takes:

1. Recheck membership and evidence. Stop admitting plaintext: new plaintext
   first bytes are closed from here on.
2. Advance the enforcement generation. Discard every "does not speak TLS"
   memory. From here the dialer never opens plaintext.
3. Fence outstanding plaintext work. Each plaintext stream is checked
   against the generation at every point where it would have an effect:
   before a vote observation, before a submission to the Raft core, before
   staging or admitting a snapshot, before accepting a reply as evidence,
   before writing a reply, before reading a response on a plaintext dial.
   A stale stream is closed at that point. Streams are given a short drain
   deadline and then closed. An operation already submitted to the Raft
   core finishes on its own; its reply is dropped.
4. Write the latch: temp file, `sync_all`, rename, directory sync.
5. Only then publish `peer_auth_enforced()` and let the features of §11 see
   it.

Because of T-10, step 5 enables nothing for a plaintext stream even if one
survived: the snapshot receiver, capability credit, `PeerHello` and
forwarding check the stream's own provenance.

**Write paths and their failure handling.**

| Path | When | If durability cannot be established |
|---|---|---|
| Fresh | `strict` on a genuinely empty data directory, genesis or 09g join | The node **stays unbound** and retries or fails startup. It never runs permissive (an empty joiner has no membership to confirm against later) |
| Immediate | `OPENDB_PEER_TLS_ENFORCE=immediate` | Same as fresh |
| Confirmed | Live migration, evidence complete | Before the rename: plaintext admission is reopened, the node stays in phase 2, `latchError` is set, retried. After the rename but before the directory sync succeeds: the outcome is ambiguous, so plaintext stays fenced while the sync is retried, features stay off, and a restart recovers as enforcing |

"Genuinely empty" means no `raft-state.json`, no `commit.wal`, no snapshot
file, no latch, no `peer-identity.json` and no temp file of any of them. A
directory that has some of these and not others (a partial restore) is
refused at startup, not treated as fresh. Creating the directory and its
parent is made durable before the latch is written. The latch is a regular
file of bounded size, decoded strictly; stale temp files are removed at
startup after validation.

Latch contents: `{enforced, cluster, node_id, enforced_at_unix_ms,
membership_log_id, confirmed_members, fleet_confirmed}`. At startup, before
any bind or mutation: invalid, or naming another cluster or node, aborts;
present with the mode not `strict` aborts with a message naming the file;
absent means not enforcing.

**`immediate`.** It bypasses confirmation only: never identity, never the
durable latch, never snapshot D-9. It can cut off a member that was not
ready and can therefore lose quorum. The runbook requires the operator to
have verified a reachable TLS majority of **each** voting configuration
first, and prefers removing a permanently absent member through normal
membership change (D-16).

### 10.4 Fleet confirmation

```
peer_fleet_enforced() = peer_auth_enforced() && latch.fleet_confirmed
                        && no fresh authenticated PeerHello reports enforced == false
```

`fleet_confirmed` is written to the latch once the node holds, for every
other member, the bidirectional evidence of §10.3 with `enforced: true`
reported. It is carried across membership changes by the admission rule of
§6.2 (an enforcing leader admits only an enforcing joiner), and it is
suspended, not cleared, while any member reports `enforced: false`: that is
an explicit regression signal, treated as an incident (`/status` and an
error event), and it pauses the features of §11 on the node that saw it. A
member that is merely silent does not suspend it, so one node being down
does not turn features off cluster-wide.

### 10.5 PeerHello, procedure and rollback

`PeerHello` is a read-only JSON method beside `SnapshotCapability`. Request
`{}`. Response `{helloVersion: 1, cluster, nodeId, mode, enforced,
fleetEnforced, processGeneration, binaryVersion}`. It is sent and answered
only on authorized `Tls` streams, in every mode except `off`; a plaintext
one is closed. Old binaries never see it. The `SnapshotCapability` message
is untouched. Every node probes every other member every 10 s on a fresh
connection with backoff toward failing peers; the decoder tolerates unknown
response fields and `helloVersion` gates interpretation.

Procedure (rolling path, isolated network, membership frozen):

1. Issue a certificate per node; inspect each (§12.4).
2. Rolling restart to `permissive`, one node at a time, waiting for each to
   catch up and for `/status` to show every peer `tls-ok` in both
   directions. Stop at the first `auth-failed`.
3. Rolling restart to `strict` with **no feature switch changed**. Each node
   latches when its evidence is complete.
4. Wait until every node reports `enforced: true` and `fleetEnforced: true`.
5. In a separate rolling restart, set `OPENDB_RAFT_SNAPSHOTS=on` and, where
   wanted, `OPENDB_FORWARD_WRITES=on`. r1 allowed this in step 3; r2
   separates it so a feature is never armed while the fleet property is
   still unknown. The runtime predicates of §11 hold regardless.

Rollback. Phases 1 and 2 roll back by configuration, one node at a time. A
`strict` node that has retired its plaintext memory for a target does not
dial that target in plaintext again until it restarts, so rolling a peer
back to `off` while a neighbor is in phase 2 isolates that edge until the
neighbor is restarted too; the rollback order is therefore "restart every
node". An operator must not roll a peer back to `off` while a neighbor has
already latched: that peer is cut off (F-4).

Phase 3 has no live rollback. Leaving it is a **stopped-cluster**
procedure: stop every node, delete the enforcement latches (not
`peer-identity.json`), restart all in `permissive` on an isolated network.
The cluster is then back under the D-15 precondition, the snapshot latch's
authenticated provenance no longer holds (§11.1), and the D-10 features are
refused at startup again. The runbook does not make any rollback depend on
an old binary understanding a new file.

## 11. Lifting snapshot D-10

r1 described both lifts as "one predicate and one validation function".
That understated them; the review's reading of the merged code is correct
and is reflected below.

### 11.1 D-5 — Snapshots

**The operator arm must survive a pending start.** In the merged code
`SnapshotConfig::validate()` refuses `build_configured` without
`snapshots_permitted`; `SnapshotRuntimePolicy::from_config()` masks the arm
with the permission; and `root_range_raft_config()` selects
`SnapshotPolicy::Never` unless both are true **at construction**. With r1's
derived predicate, a node started in `strict` before its latch would be
built with `Never` and zero thresholds, and nothing can change an already
constructed openraft policy. It would never take a log-count snapshot.

**Decision.**

```
production_permitted() = peer_auth_enforced()                    (runtime, monotonic)
fixture_permitted()    = fixture_build && OPENDB_TEST_RAFT_SNAPSHOTS == on
snapshots_permitted()  = production_permitted() || fixture_permitted()
build_armed            = OPENDB_RAFT_SNAPSHOTS == on             (validated at startup, kept separately)
snapshot_build_configured() = build_armed && snapshots_permitted()
```

- `SnapshotConfig` carries `build_armed` independently of the permission.
  `validate()` accepts an armed node whose mode is `strict`. An armed node
  is constructed with `SnapshotPolicy::LogsSinceLast(N)` and its real byte
  threshold whether or not it is permitted yet.
- New builds (Case 3) and sends are gated at runtime on the effective
  permission, snapshot D-9 **and `peer_fleet_enforced()`**. The rest of
  snapshot spec §10.1 keeps its meaning.
- When the permission turns true, it is published coherently to the
  receiver, the prober, the watchdog and `/status`, and the activation step
  of snapshot spec §9.2 runs: pending log and byte work is reconstructed
  and the B6 forwarder is woken.
- Recovery, the force path, `get_current_snapshot`, a token-admitted install
  and a purge covered by a durable selection stay independent of all of
  this (Rule S-8). No latch read or migration happens in a storage callback.
- The receiver serves only `Tls` streams in a shipping build (T-10). A
  permitted node still answers capability **`0`** on a stream that could
  not carry a snapshot to it: any plaintext stream in a shipping build.
- `snapshotTestMode` on `/status` is derived from fixture use only.

**Provenance of snapshot D-9 confirmations.**
`snapshot-cluster-version.json` records which voters answered `1`, not how
the answer arrived. A record written by a fixture build, or restored from
before a cutover, is not evidence of authenticated capability; and once
finalized, silence preserves confirmations, so a rollback to plaintext
shows up as `unknown`, not as a received `0`.

- The record gains a field, `confirmation_provenance: "peer-mtls"`, set
  when every confirmation in it was obtained on an authorized `Tls` stream
  by an enforcing node. The strict decoder accepts both shapes.
- In a shipping build, a record without that provenance does not count as
  finalized for building or sending. The node requires a fresh
  authenticated `1` from every voter, then rewrites the record with the
  field. Revocations and the membership continuity rules of snapshot spec
  §9.2 apply unchanged afterwards.
- r1 claimed that a member leaving enforcement "pauses builds cluster-wide".
  That does not follow: a received `0` suppresses decisions on the node
  that observed it and does not cancel a purge already queued, and silence
  suppresses nothing. The supported statement is narrower: silent
  downgrade and ID reuse are forbidden operationally (§10.5, §6.2), and
  `peer_fleet_enforced()` pauses new builds and sends on any node that
  receives an explicit `enforced: false`.
- Resetting is supported and documented: with the node stopped, delete
  `snapshot-cluster-version.json`; the prober finalizes again from fresh
  authenticated answers (the repair path snapshot spec F-16 already names).

### 11.2 D-6 and D-18 — Forwarding

**Layering (D-6).** The forward protocol keeps `Hello` / `HelloAck` and
gains mTLS underneath; the fixture authenticator stays behind
`test-forward-auth`. Today that feature gates the whole transport module
(the shared write-unit and retry logic already compile in every build), so
lot 11i moves the transport into every build and leaves only the plaintext
claim-trusting authenticator behind the feature. The `compile_error!` and
build-script assertions stay.

In a shipping build the forward ingress is TLS-only (ALPN
`opendb-forward/1`) under T-1..T-4 and T-10. `Hello` is kept because it
carries the unit-protocol version and anchors the leader-side budget; a
version mismatch stays definite (0A000). Addresses are resolved from the
current membership node address plus the forward port, with the explicit
`OPENDB_FORWARD_PEERS` map still taking precedence. Leader and member
authorization are re-validated before dispatch if membership changed after
`Hello`.

**Clock contract (D-18).** The forwarding note requires production
transport to establish a conservative lower bound on the leader-to-follower
monotonic clock-rate ratio before the protocol is enabled; the merged
`forward.rs` assumes a ratio of 1 on a shared fixture clock, and
`clamp_remote_budgets()` only clamps durations. TLS establishes no rate
bound, so a leader whose clock runs slow could act on a unit after the
origin's deadline. r1 missed this. Lot 11i cannot start before the owner
fixes the supported bound and the behavior across a process suspend
(**OQ-11**). With a bound `r` (proposed 0.99):

- remaining budgets are rounded down and scaled by `r` before they are sent;
- the leader anchors at the instant **before** it writes `HelloAck`, clamps
  to its own configured maximum and enforces `S' <= S` and `D' <= D`;
- TLS and `Hello` are inside the submission budget;
- the outcomes of the note are preserved: `NotSent` before the write,
  definite failure for a dry run, 08007 without replay for an unresolved
  commit once the write (including its flush) started.

Without a decided bound, production forwarding stays refused.

**Gating.** `OPENDB_FORWARD_WRITES=on` is accepted at startup when the mode
is `strict`. A follower forwards, and a leader serves a unit, only while
`peer_fleet_enforced()` holds on that node. This follows the review:
forwarded SQL is replicated onward by the leader, so its confidentiality
would otherwise extend only to the single forward hop. Before that, a
follower behaves as with forwarding off (bounded retry, then 57P03).

### 11.3 What is allowed in shipping builds, and when

| Capability | `off` / `permissive` | `strict`, not enforcing | Enforcing | Fleet enforcing |
|---|---|---|---|---|
| mTLS between peers | none / opportunistic | opportunistic | required locally | required everywhere |
| `OPENDB_RAFT_SNAPSHOTS=on` at startup | refused | accepted (armed) | accepted | accepted |
| Snapshot receive on a `Tls` stream, capability `1` | never | not yet | yes | yes |
| Snapshot build and send | never | never | never | once snapshot D-9 finalizes with authenticated provenance |
| `OPENDB_FORWARD_WRITES=on` at startup | refused | accepted | accepted | accepted |
| Forwarding | never | never | never | yes, with the D-18 clock bound decided |
| Fixture switches (`OPENDB_TEST_*`) | refused | refused | refused | refused |

Snapshot D-10 is declared lifted only after lots 11h and 11i have each
merged **and** the joint test of lot 11j has passed with both features
armed. Until then shipping builds refuse exactly as today.

## 12. Rotation, deployment and the operator

### 12.1 D-9 — Rotation, reload and the end of trust

**Reload.** A single task serializes polling (default 30 s) and `SIGHUP`.
One attempt:

1. reads the three files as **one generation**: it records the identity of
   each opened file, reads through the open descriptors, then re-checks that
   the paths still name those files; if not, it discards the read and
   retries. A Kubernetes symlink swap between two opens could otherwise mix
   two individually valid generations;
2. compares contents, not only metadata;
3. runs the full validation of §6.3 and the self-check;
4. on success publishes both configurations and the new material generation
   together, atomically; an attempt that completes after a newer one is
   discarded;
5. on any failure changes nothing (T-6).

Reloading continues while the node is isolated, which is what lets a
cluster whose leaves all expired recover by file replacement alone.

**The end of trust (A-6).** r1 said an old credential "stops working on the
next RPC". That is true only when its trust path is removed. Same-CA
renewal leaves the old leaf valid until it expires; membership removal
revokes nothing and, by §6.2, does not block Raft RPCs. The design
therefore bounds trust by time and states the bound:

- **Maximum leaf lifetime** (default 90 days, OQ-5): longer leaves are
  refused, local and remote. This is the worst-case life of a leaked key
  when no CA is rotated.
- **Expiry at use.** A node stops offering its own leaf once it is expired
  by its own clock, in addition to its peers refusing it.
- **Bounded connections.** Every authenticated connection has a first-frame
  idle bound (§8.2) and a lifetime bound: one exchange for RPCs, the
  snapshot transfer timeout (300 s by default) for transfers, the write
  deadline for forwarding. Removing a trust path therefore ends trust within
  one reload period plus that bound; a transfer already admitted to the core
  completes independently.
- **New work stops on revoked generations**: after a reload, a stream whose
  material generation is no longer valid under the new bundle is not given
  new work.
- **Clock skew.** The documentation states a supported skew (proposed
  60 s) and recommends issuers backdate `notBefore` by at least that.
- **Emergency cutoff.** The fastest supported revocation is removing the
  issuing CA from every bundle, and its duration is the time to distribute
  a bundle plus the bound above. If the owner needs a shorter cutoff than
  that, or per-leaf revocation without reissuing the fleet, a reloadable
  CRL on both sides is required **before** shipping builds may enforce
  (OQ-5). rustls supports it (`with_crls` on the client verifier builder);
  the custom server-certificate path would need the equivalent.

**CA rotation** is three steps, each a reload: add the new CA to every
bundle; reissue every leaf; remove the old CA. Before advancing a step, the
operator checks on **every** node that `/status` shows the expected bundle
and leaf fingerprints. Intermediates and anchors are monitored like leaves.

**Expiry alarms.** For the local leaf, each intermediate and each anchor:
`ok`; `expiring` when less than one fifth of the validity remains;
`expired`; `not-yet-valid`. Transitions emit events; a state other than
`ok` repeats hourly.

### 12.2 D-13 — Kubernetes and the operator

**Decision.** Certificates reach a pod as files; the operator issues
nothing, gains no Secret permission, and its view is advisory.

*Rollout.* The base StatefulSet uses the default `RollingUpdate` strategy
and `/ready` is true only on the leader, so a restarted follower stays
unready and a rolling update waits on it indefinitely; `Parallel` pod
management does not give a one-at-a-time procedure either. The migration
therefore uses an **`OnDelete` rollout driven by the operator's hands or a
tested script**: delete one pod, wait for independent evidence that it
caught up, is in the membership and has authenticated connectivity in both
directions (its own and its peers' `/status`), then the next; non-leaders
first, the leader last. Leader-only SQL routing through `/ready` is
preserved.

*Staging.* The key loader refuses a group-readable or foreign-owned file
and kubelet mounts Secrets root-owned. Peer TLS uses the existing stager
pattern as a restartable init container running a shell loop from the node
image: when the mounted set changes, copy it into a new generation
directory in the memory-backed volume and switch a symlink by atomic
rename, keeping at most two generations. The node container mounts the
staged volume read-only and does not start until the first complete
generation exists.

*Per-pod identity.*

1. *Production:* per-workload key issuance, for example the cert-manager CSI
   driver with an `Issuer` dedicated to the cluster. Its documentation
   confirms URI SAN templating with the pod name, which is why the exact
   prefix form exists (§6.2). The issuer policy must bind each pod to its
   own identity.
2. *Base, no extra component:* one Secret with a pair per ordinal, mounted
   only in the stager, which copies only its own pair. **This is a shared
   compromise domain**: whoever can read that Secret holds every node's
   key. The README says so and does not present it as production isolation.

*Operator.* Two things, in this order:

- First, make the status reader compatible (lot 11d). `PodRecoveryStatus`
  denies unknown fields and decodes the whole body, while the node already
  emits `walHealthy`, `snapshot` and `snapshotCluster`. Adding `peerTls`
  alone would not fix that existing mismatch. The reader becomes a bounded,
  additive envelope (unknown fields ignored, size capped), with a contract
  test that feeds it the node's real serialized `/status`.
- Then the condition `PeerTransportSecure`, advisory only. `True` requires
  coverage of every expected member, a matching cluster name, fresh
  authenticated connectivity and valid material on each. `Unknown` for
  missing, stale, unobserved or inconsistent coverage, **including zero
  pods** (r1's "every running pod" was true with voters missing). `False`
  with a reason otherwise. The operator reads plain HTTP; nothing it
  reports can authorize a transition, and the node never consumes it.

Manifests gain a commented-out peer TLS stanza, and `tools/check-manifests.ts`
refuses an embedded key or certificate.

### 12.3 Plain hosts

Three files, the key owned by the service user with mode `0600` or `0400`.
Replace by rename; the node reloads within the period or on `SIGHUP`.

### 12.4 Issuance without a helper

The README carries the `openssl` commands: an EC P-256 CA with the profile
of §6.3; per node an EC P-256 key and a certificate with
`subjectAltName = URI:opendb://<cluster>/node/<id>`,
`extendedKeyUsage = serverAuth, clientAuth`, `keyUsage = digitalSignature`
and a validity within the maximum; and `openssl x509 -noout -text` to
inspect. The lab generates its material the same way from a pinned image
(`UNVERIFIED-6`), never from a script in another language.

## 13. Observability (D-14)

`/status` gains one block; `/ready` and `/live` are unchanged.

```
peerTls: {
  mode, enforced, fleetEnforced, enforcedAtUnixMs,
  enforcementBlockedReason: null | "mode-not-strict" | "unknown-membership"
      | "awaiting-peer-confirmation" | "cutover-in-progress" | "latch-error",
  enforcementBlockedBy: [nodeId], fleetRegressionBy: [nodeId], latchError,
  cluster, nodeId, fips: false, materialGeneration, enforcementGeneration,
  certificate: { identity, fingerprintSha256, notBeforeUnixMs, notAfterUnixMs,
                 expiresInSecs, state } | null,
  intermediates: [{ fingerprintSha256, notAfterUnixMs, state }],
  trustAnchors:  [{ fingerprintSha256, notAfterUnixMs, state }],
  reload: { lastSuccessUnixMs, lastAttemptUnixMs, lastError, failures },
  admission: { pendingInUse, pendingMax, servingInUse, servingMax, rejected },
  inbound:  { tlsAccepted, plaintextAccepted, plaintextRejected, plaintextFenced,
              handshakeFailures, authFailures, deadlineExpired },
  outbound: { tlsConnected, plaintextLegacy, handshakeFailures, authFailures },
  peers: [{ nodeId, role, outbound, inbound, peerMode, peerEnforced,
            peerProcessGeneration, binaryVersion, certNotAfterUnixMs,
            observedAgeMs, lastError }]
}
```

- `peers[].outbound` and `inbound` are each `tls-ok`, `legacy-plaintext`,
  `auth-failed`, `unreachable` or `unknown`. Both directions are shown
  because the latch needs both.
- `lastError` and every event reason come from a fixed set of classes
  (`untrusted-chain`, `expired`, `not-yet-valid`, `lifetime-too-long`,
  `wrong-cluster`, `wrong-node`, `sender-mismatch`, `missing-identity`,
  `ambiguous-identity`, `bad-key-usage`, `bad-alpn`, `deadline`, `io`),
  never from peer-supplied text.
- Counters and events about unauthenticated senders are keyed by reason
  class only, never by remote address, so their cardinality is bounded.
- Nothing secret is reported.

Events: `peer_tls.material.loaded`, `.reload.failed`, `.certificate.state`,
`.handshake.failed`, `.auth.rejected`, `.legacy.plaintext` (a dial used
plaintext), `.plaintext.accepted`, `.plaintext.rejected`,
`.plaintext.fenced` (a stream closed by the cutover),
`.enforcement.latched`, `.enforcement.blocked`, `.fleet.confirmed`,
`.fleet.regression` (error level). Everything an unauthenticated sender can
trigger is rate-limited globally. Perf counters:
`raft.peer_tls.handshake_client`, `.handshake_server`, `.authorize`,
`.reload`.

## 14. Build plan (ODB-RAFT-11a..11k)

Conventions for every lot: one PR; a `BRANCH.md` from
`plan/BRANCH_TEMPLATE.md`; gates `make lint`, `make test`,
`make check-no-python`, `make scope-check` before each commit,
`make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`, and
`make check` before merge; commits through `make commit` with files staged
by name. `make check` does not run `make test-test-forward` or
`make test-release-forward-gates`; lots that touch gates or the fixture run
them explicitly, with `make test-release-fixture-rejection`. A lot that
adds a dependency edge also runs `make sbom` and `make check-admission`.
Every lot keeps Rule T-9. Validation functions take the current time as a
parameter, so a small committed set of long-lived fixture certificates
covers the negative cases; fixture keys are public test keys.

r1 had seven lots. The review showed several were too large to gate. r2 has
eleven, each with one runnable gate.

### 11a — Identity and certificate profile library

- **Needs.** OQ-2, OQ-7, OQ-8 (the parser decision fixes this lot's scope).
- **Change.** `peer_tls.rs`: identity grammar, `authorize_peer`, the two
  verifiers (§6.4), the profile checks of §6.3, fingerprints. Nothing calls
  it.
- **Files.** `crates/opendb-consensus/src/peer_tls.rs`, `lib.rs`, the
  consensus manifest and lock entry (exceptions), the SBOM, fixtures.
- **Acceptance.** Each refusal class of §13. Canonical forms accepted;
  leading zero, overflow, other scheme case, escapes, port, wrong prefix,
  prefix without the setting, invalid DNS label, duplicate identity and a
  malformed second URI refused. Separate single-role leaves (server-only,
  client-only) and a leaf with no extended key usage refused. An anchor
  that is not a CA, and an expired anchor, handled as §6.3 says. A loopback
  mutual handshake with TLS 1.3 and ALPN asserted on both ends; a missing
  ALPN extension, a wrong channel ALPN, a TLS 1.2-only peer and a missing
  client certificate refused; a failed identity check sends no application
  byte; a forged CertificateVerify is refused. Resumption, tickets and
  early data shown disabled. Truncated and oversized inputs never panic.
- **Gates.** Standard set, `make sbom`, `make check-admission`.

### 11b — Framing, deadlines, flush and admission (no TLS)

- **Change.** Frame helpers generic over the stream with explicit flush and
  deadline; whole-exchange budget from `RPCOption::soft_ttl()` on append and
  vote; the admission pools and deadline of §8.2; stream provenance type
  with only `Plaintext` produced.
- **Files.** `raft.rs`, `peer_tls.rs`.
- **Acceptance.** A short-writing buffered test stream delivers request and
  reply only because of the flush; a failed flush and a stalled response
  end within the budget with `RPCError::Network`; the next RPC succeeds.
  Idle-before-first-byte, partial header, saturation of the pending pool,
  cancellation: permits always released, resource high-water marks
  asserted, service recovers after load. Byte-identical frames against
  `main` (T-9). Existing suites unchanged.
- **Gates.** Standard set.

### 11c — TLS listener and dialer, mode `permissive`

- **Needs.** OQ-3, OQ-4, OQ-9.
- **Change.** `dial_peer` at the three `raft.rs` sites, listener dispatch,
  T-3 and T-4 on Raft frames, the §9 mapping, the dialer refusal memory,
  node settings and startup validation, the shared PEM loader,
  `peer-identity.json`. `strict` is refused until lot 11g.
- **Files.** `raft.rs`, `peer_tls.rs`, `root_range.rs`,
  `crates/opendb-node/src/{config,main}.rs`, the moved loader modules.
- **Acceptance.** Three `permissive` nodes replicate and elect over TLS with
  zero plaintext. Mixed clusters including **real pre-ODB-RAFT-11
  binaries**, restarted one at a time in both directions: bounded failover,
  majority progress, no conflicting committed entry, every acknowledged
  write preserved. A peer with a wrong-cluster or wrong-node certificate is
  **refused with no plaintext attempt**. A Vote, AppendEntries, legacy
  InstallSnapshot or snapshot header naming another node is closed before
  any vote observation, with no term change; a legitimate higher vote in a
  reply is still accepted. Handshake rejection, bad ALPN, mid-chunk
  disconnect, lost final acknowledgment and cancellation: next RPC and next
  transfer succeed, no snapshot D-3 change, committed progress continues,
  the core runs. The error-conversion audit of §9. Measurements for D-12 on
  a repeatable target (below).
- **Gates.** Standard set, `make test-test-forward`,
  `make test-release-fixture-rejection`.

The measurement target is a declared `make` target added under a scope
exception, with a fixed workload, build profile, topology, sample size,
repeated baselines, CPU allowance and injected network delay. It reports
handshake cost, commit latency p50/p99 against plaintext, heartbeat tail
latency, handshake failures, throughput and (from 11i) forward deadlines.
Steady state is a zero-extra-election soak; failover is measured
separately, using full leader IDs, since openraft's leader ID type allows
successive leaders within a term and leadership transfer is not implemented
here (`transfer_leader` answers `Unreachable`).

### 11d — Operator status compatibility

- **Change.** The additive status envelope and the node-to-operator contract
  test (§12.2). No new condition yet.
- **Files.** `crates/opendb-operator/src/recovery.rs`, `main.rs`, a contract
  test reading the node's serialized `/status`.
- **Acceptance.** The operator decodes today's real `/status` body,
  including `walHealthy`, `snapshot` and `snapshotCluster`; an oversized
  body is refused; unknown fields are ignored.
- **Gates.** Standard set.

### 11e — Reload, PeerHello and the status block

- **Needs.** OQ-5.
- **Change.** The reload task, `SIGHUP`, generation-consistent reads,
  expiry at use, connection lifetime bounds, `PeerHello` and its prober
  (both directions recorded), the `peerTls` block, events, counters.
- **Files.** `peer_tls.rs`, `raft.rs`, `crates/opendb-node/src/{main,health,config}.rs`.
- **Acceptance.** Same-key renewal; a mismatched pair, an empty bundle and a
  leaf for another node each refused with the old generation serving; a
  symlink swap between opens never yields a mixed generation; a stale
  reload completion is discarded; unchanged metadata with changed contents
  is still noticed. The three-step CA rotation under continuous writes with
  per-node fingerprint evidence at each step. CA removal during a transfer:
  an admitted install completes, new work on the old generation is refused.
  Expiry on a quiet connection; a leaf longer than the maximum refused;
  recovery after all leaves expire, by file replacement only. A plaintext
  `PeerHello` closes. `/status` asserted field by field; no status or event
  string carries peer-supplied text.
- **Gates.** Standard set.

### 11f — Enforcement latch: file, startup, crash safety

- **Change.** The latch file, `peer-identity.json` validation, the fresh and
  immediate write paths, startup validation of both latches. No live
  transition.
- **Files.** `peer_tls.rs`, `root_range.rs`, `config.rs`, `main.rs`.
- **Acceptance.** A crash at every point of the write leaves no latch or a
  valid one; a failed directory sync after rename is recovered as
  enforcing. Fresh `strict` and `immediate` never bind when the latch
  cannot be made durable. A partial restore is refused. Invalid latch,
  another cluster, another node ID, the mode not `strict`, an oversized or
  non-regular file, stale temp files: each handled before any bind or
  mutation, including before a standalone-mode start. Equal bootstrap sets
  with different cluster names refused at handshake; wrong target ID
  refused; a wrong bootstrap set with valid credentials still refused by the
  existing check; a legitimate new learner admitted through promotion.
- **Gates.** Standard set, `make check`.

### 11g — Live cutover

- **Needs.** OQ-10.
- **Change.** Bidirectional evidence, the cutover procedure and fences of
  §10.3, `fleet_confirmed`, the `add_learner` admission rule, the enforcing
  listener and dialer.
- **Files.** `peer_tls.rs`, `raft.rs`, `root_range.rs`, `health.rs`.
- **Acceptance.** The P0-1 race suite: pause a plaintext stream at
  classification, at a partial frame, in the append-gate wait, at a
  fallback reconnect and at a response read; cross the latch; resume;
  assert no plaintext snapshot, vote observation, new core submission,
  accepted reply, capability credit or outbound plaintext after
  publication. A completed admission followed by an acknowledgment failure:
  the install and its queued purge still complete. The §10.5 procedure
  in-process with bounded failover, majority progress, no conflicting
  committed entry and every acknowledged write preserved. Asymmetric
  routing, a stale successful probe, a peer rolled back to `off`, an active
  plaintext memory, joint membership, an unavailable voter, a concurrent
  reload and a membership change during confirmation: the latch is not
  written. `immediate` overrides and its quorum-loss case is demonstrated
  and documented. A mixed-mode leader change. A stopped-cluster rollback
  drill, including how a restored node is kept out until verified.
- **Gates.** Standard set, `make check`.

### 11h — Lift snapshot D-10 for snapshots

- **Change.** §11.1 in full: the separate arm, policy preconfiguration,
  runtime activation, latch provenance, the three capability call sites,
  `validate_snapshot_gates()`, the snapshot spec revision note and the
  runbook. Assertions that expect the old refusal wording are updated
  deliberately.
- **Files.** `raft.rs`, `root_range.rs`, `config.rs`, `main.rs`, `health.rs`,
  the two documents.
- **Acceptance.** Release-mode positive and negative matrices. An armed
  node started before its latch takes a log-count snapshot after
  activation, with thresholds crossed before and twice after it and byte
  triggers disabled, and again after a restart. A record without
  provenance does not activate builds until every voter is reconfirmed over
  TLS. Explicit `0` versus silence; stale probes; a joint change; a failed
  transfer; a rotation mid-install. Assertions are on actual compaction and
  live core progress, not on status fields alone. No build while any member
  is not enforcing. Fixture suites unchanged.
- **Gates.** Standard set, `make check`, `make test-test-forward`,
  `make test-release-forward-gates`, `make test-release-fixture-rejection`.

### 11i — Lift snapshot D-10 for forwarding

- **Needs.** OQ-11. Does not start without it.
- **Change.** §11.2 in full, including the fourth dial site and the clock
  contract in code (`not_leader_retry.rs` and `forward.rs`), not in
  comments.
- **Files.** `forward.rs`, `lib.rs`, `not_leader_retry.rs`, `root_range.rs`,
  `crates/opendb-node/src/{database,config,main,health}.rs`, the forwarding
  note.
- **Acceptance.** Release-mode matrices. Skewed virtual clocks, slow
  transit, deadline-bound enqueue and a disconnect after admission, all in
  the shipping path: a unit is never executed after its origin deadline.
  `Hello` naming another node, a foreign origin (slot released, no handler,
  closed), a non-member, a member removed between `Hello` and dispatch, and
  plaintext: each refused. Version mismatch is 0A000; pre-write failures are
  `NotSent`; an unresolved commit after the write started is 08007 with no
  replay. Forwarding from a 09g learner outside `initial_peers`. The
  forwarding note's acceptance list over TLS. Fixture tests unchanged.
- **Gates.** As 11h.

### 11j — Joint test, Kubernetes deployment and lab

- **Change.** One joint in-process test with both features armed through
  migration, leader change, learner promotion and reload. The base manifest
  stanza, the stager, the `OnDelete` procedure, the README, the
  `check-manifests` rule, the `PeerTransportSecure` condition. A declared
  `make` target for the isolated lab drill, separate from the destructive
  disposable-cluster drill and from `make smoke-k3s`, which alone does not
  exercise it.
- **Files.** `deploy/k8s/base/statefulset.yaml`, `deploy/k8s/README.md`,
  `tools/check-manifests.ts`, `tools/k3s-snapshot-lab.ts` or a sibling,
  `crates/opendb-operator/src/{crd,main,recovery}.rs`, `Makefile`
  (exception).
- **Acceptance.** The lab runs the **shipping image and the base stager**,
  with the real UID, shell tools, volumes and production flags. The
  existing lab renders its own manifest with test switches on a debug
  fixture image and cannot certify either. Under the fleet rule, on an
  isolated kubeconfig: nonleader-first `OnDelete` migration to fleet
  enforcement under write load; leader replacement; full CA overlap
  rotation without a pod restart; failed staging leaves the node unstarted;
  a pod with another cluster's certificate never joins; snapshots finalize
  and a wiped replica rejoins by snapshot over TLS through the supported
  remove-and-join path. Operator condition tests for every reason,
  including zero pods and missing members. The run is repeated after the
  last fix of the lot and recorded with the final build, the pinned tool
  images and the results.
- **Gates.** Standard set, `make check`, the lab target.

### 11k — Optional offline helper

Only if OQ-1 is later answered "yes". Separate PR, full dependency tree and
licenses recorded.

Order: **11a, 11b, 11c**; 11d at any point before 11e; **11e, 11f, 11g**;
then 11h and 11i independently; then 11j. Snapshot D-10 is lifted at the
close of 11j.

Explicitly deferred: persistent peer connections (D-12 remedy), a cluster
UUID, SPIFFE identities, FIPS and post-quantum key exchange, TLS on health
and admin, promoting the admission constants to settings.

## 15. Failure modes and risks

| ID | Failure | Behavior | Recovery |
|---|---|---|---|
| F-1 | Every leaf expires | Handshakes fail; quorum lost; nodes keep running and reloading | Install new files; reconnect within one reload period |
| F-2 | One node's leaf is refused by its peers | That node is cut off at once, in any phase; no plaintext attempt. Quorum holds if it is the only one. In phase 2 it blocks the latch on every other node | Reissue; reload. Stop the rolling restart |
| F-3 | Bundles updated on some nodes only | Handshakes fail between nodes whose bundles do not cover each other | Check fingerprints on every node before each rotation step |
| F-4 | A node restarted with `off`, an old binary or a restored directory after cutover | Enforcing peers refuse its plaintext; it cannot rejoin. It is not prevented from *starting* | Operational fencing (D-15); verify and re-admit |
| F-5 | A member is down for good during phase 2 | Other nodes stay in phase 2 | Remove it by membership change; `immediate` only with a verified TLS majority |
| F-6 | A node's clock is outside the supported skew | Certificates look expired or not yet valid; node partitioned | Fix the clock |
| F-7 | Reload reads a mixed or half-written set | Attempt discarded (T-6) | Next tick |
| F-8 | Latch write fails | Fresh or immediate: node does not bind. Confirmed, before rename: stays in phase 2. After rename: plaintext stays fenced, sync retried | Fix the disk condition; restart recovers as enforcing if the rename happened |
| F-9 | Two clusters share a CA and a cluster name | The transport cannot tell them apart | Operator error; unique name and a CA per cluster |
| F-10 | Flood on the peer port | Memory and tasks bounded; legitimate handshakes may be dropped and elections may follow | Network policy; out of scope beyond the bound |
| F-11 | A member reports `enforced: false` after fleet confirmation | Features paused on nodes that saw it; error event | Incident: find out why a member left enforcement |
| F-12 | `immediate` used while a peer was not ready | That peer is cut off; with two such peers quorum is lost | Bring the peers to TLS; this is the documented cost of the override |

Risks:

- **R-1 (latency on the write path).** Handshake and two profile
  verifications per AppendEntries. Measured in 11c under OQ-4; a miss blocks
  release.
- **R-2 (elections under load).** A starved host can push a heartbeat past
  the election timeout; the repository already has load-sensitive Raft tests
  (ODB-RAFT-12). Same measurement and remedy.
- **R-3 (size of `raft.rs`).** New logic goes to `peer_tls.rs`; `raft.rs`
  changes are call-site replacements and the stream parameter.
- **R-4 (permissive mistaken for secure).** T-8, `enforced: false`,
  `fleetEnforced: false`, features unavailable.
- **R-5 (cutover complexity).** The fences of §10.3 touch every point where
  a plaintext stream has an effect. A missed fence is a P0. Mitigation:
  T-10 makes each feature check provenance itself, so a missed fence leaks
  no D-10 capability; the 11g race suite covers the rest.
- **R-6 (custom verifier).** It replaces rustls's name step. Mitigation:
  everything else is delegated to library code; 11a's negative tests;
  security-focused review of that lot.
- **R-7 (classical key exchange).** Accepted for v1.
- **R-8 (unverified Kubernetes staging).** The existing README already flags
  the stager as not run on a cluster. 11j's lab run is an acceptance item.
- **R-9 (lot count).** Eleven lots before D-10 is lifted. The alternative,
  fewer and larger lots, is what the review rejected as ungateable.

## 16. Verification index

Verified by reading the repository at `a6113b1`:

- Listener, dispatch, per-call client, capability helper, frame bounds, and
  that `write_json_frame` ends at `write_all` and append/vote ignore
  `_option`: `crates/opendb-consensus/src/raft.rs`.
- The receiver reads a live, process-wide `snapshots_permitted()` at binary
  dispatch and again before admission (the basis of the review's P0-1).
- `SnapshotConfig::validate()`, `SnapshotRuntimePolicy::from_config()` and
  `root_range_raft_config()` behave as §11.1 says; the snapshot latch struct
  has no provenance field and its decoder denies unknown fields; the three
  capability call sites take only an address.
- Leader ID type `leader_id_adv::LeaderId<u64, OpenDbRaftNodeId>`.
- Forward ingress, fixture authenticator, shared-clock assumption and error
  classes: `forward.rs`; the clock-rate requirement: forwarding note §3.8.
- Gates and settings: `config.rs`; `/ready` is leader-only: `main.rs`.
- `PodRecoveryStatus` denies unknown fields; the node's `/status` emits
  `walHealthy`, `snapshot` and `snapshotCluster`: operator `recovery.rs`,
  node `health.rs`. The lab builds its own image and manifest:
  `tools/k3s-snapshot-lab.ts`.
- Make targets named in §14 exist: `test-test-forward`,
  `test-release-forward-gates`, `test-release-fixture-rejection`, `sbom`,
  `check-admission`.

Verified by reading the pinned library sources:

- Licenses: rustls 0.23.46 `Apache-2.0 OR ISC OR MIT`; rustls-webpki
  0.103.17 `ISC`; tokio-rustls 0.26.4 and rustls-pki-types 1.14.1
  `MIT OR Apache-2.0`; ring 0.17.14 `Apache-2.0 AND ISC`.
- webpki: `valid_uri_names()` filters out entries that fail to parse or
  decode; `KeyUsage::server_auth()` / `client_auth()` are required-if-present
  and `KeyUsage::required()` exists; `anchor_from_trusted_cert()` performs no
  CA or validity check; the validity field is not public.
- rustls: `builder_with_protocol_versions` uses the process-default
  provider; `verify_server_cert_signed_by_trust_anchor` omits revocation
  and name checks; the server keeps a client chain in resumption state and
  gives stateful tickets 24 hours; `with_crls` exists on the client verifier
  builder.
- tokio-rustls: written data is not guaranteed to reach the socket without
  a flush.
- openraft: replication backoff starts above an error rank of 20;
  `Unreachable` and `Network` are both valid for append and vote; the
  snapshot transmitter backs off on `Unreachable` and notifies storage on
  `StorageError`; `StreamingError::Closed` is cancellation; the heartbeat
  sender keeps polling a late call. The exact rank weights (100 and 2) and
  the election path are taken from the review's citations and were not
  re-read line by line.

Not verified; each is assigned to a lot:

- **UNVERIFIED-1 (11a).** Superseded by OQ-8: how validity, key usage, basic
  constraints and strict SAN entries are decoded.
- **UNVERIFIED-3 (11c).** Handshake and verification cost.
- **UNVERIFIED-5 (11j).** Native sidecar support in the lab's k3s version;
  Secret update propagation through the stager; issuer policy binding a pod
  to its identity.
- **UNVERIFIED-6 (11j).** Which pinned image supplies `openssl` for the lab.
- **UNVERIFIED-7 (11a, if OQ-8 picks the crate).** The `x509-parser`
  version, its tree and each license.
- **UNVERIFIED-8 (11i).** Monotonic clock behavior across a process or VM
  suspend on the supported platforms.
- **State of the art (§4).** Taken from the review's citations; the pages
  were not fetched by the author.
- Nothing in this document has been run: no build, test, measurement or lab
  result stands behind any statement above.

(UNVERIFIED-2 and UNVERIFIED-4 of r1 are resolved, in §6.4 and §9.)

## 17. Decisions

Each names the recommended option. Build lots do not start on a decision's
surface before the owner answers.

- **D-1 PKI model.** Operator-provided files; a dedicated CA per cluster;
  issuer authorizes the exact cluster and node; no signer in the node
  (§6.1).
- **D-2 Identity.** One canonical URI SAN; exact configured prefix only; a
  durable identity record; a wiped voter is not a new node (§6.2).
- **D-3 No hostname verification** (§6.4).
- **D-4 Mutual authentication on every peer channel**, with sender
  consistency before any effect (T-1, T-3, T-4).
- **D-5 Snapshot gate.** Separate operator arm; runtime permission;
  authenticated provenance for snapshot D-9 (§11.1).
- **D-6 Forwarding layering.** mTLS underneath, `Hello` kept and bound to
  the certificate (§11.2).
- **D-7 Migration.** Three modes; plaintext only toward peers that do not
  speak TLS; never after a refusal (§8.3, §10.2).
- **D-8 Enforcement latch.** Bidirectional evidence, serialized cutover with
  fences, defined durability failures, `immediate` override (§10.3).
- **D-9 Rotation and end of trust.** Generation-consistent reload; trust
  bounded by leaf lifetime, expiry at use and connection lifetime (§12.1).
- **D-10 Failure semantics.** Network errors or closed connections only;
  never a storage error (§9). Not snapshot D-10.
- **D-11 Crypto.** rustls, explicit `ring`, TLS 1.3 only (§8.5).
- **D-12 Connections.** One per call, full handshake, no resumption; one
  budget per exchange (§8.4).
- **D-13 Kubernetes and operator.** Files from a volume, `OnDelete`
  rollout, advisory operator condition (§12.2).
- **D-14 Observability.** One `peerTls` block, both directions per peer,
  bounded cardinality (§13).
- **D-15 Scope of the guarantee (new).** Local enforcement is local;
  cluster-wide properties need fleet enforcement and an isolated network
  during plaintext phases; no live per-member downgrade (§1, §10.1).
- **D-16 Membership during and after migration (new).** Frozen during
  migration; an enforcing leader admits only an enforcing joiner;
  `immediate` needs a verified TLS majority of each voting configuration
  (§6.2, §10.3).
- **D-17 Certificate profile (new).** Explicit dual usage, strict identity
  decoding, CA profile, maximum lifetime, checked by `authorize_peer`
  (§6.3).
- **D-18 Forwarding clock contract (new).** A decided rate bound, scaled and
  rounded-down budgets, anchor before `HelloAck` (§11.2).
- **D-19 Stream provenance (new).** Authentication is read from the stream,
  never from the mode (T-10).

## 18. Open questions for the owner

Recommendations changed by the review are marked.

- **OQ-1 Certificate helper.** *Changed.* Defer the first-party signer;
  ship documented `openssl` issuance and inspection (recommended). Blocks
  nothing.
- **OQ-2 Cluster-wide or wildcard certificate.** Reject (recommended; it
  cannot establish target or sender). Blocks 11a.
- **OQ-3 Default mode.** *Changed.* Keep `off` with a warning for existing
  data directories; require an explicit `OPENDB_PEER_TLS_MODE` on a fresh
  Raft-mode data directory; name a release in which `off` must be explicit
  everywhere (recommended). Blocks 11c.
- **OQ-4 Latency budget.** At most 1 ms added at p50 and 20% at p99, zero
  extra elections in the steady-state soak, as provisional gates on the
  fixed measurement target of §14; a miss blocks release pending a measured
  remedy. Are those the numbers? Blocks the close of 11c.
- **OQ-5 Trust cutoff.** *Reframed.* What is the required time to cut off a
  leaked credential? With the proposed defaults it is "CA removal on every
  node plus about five minutes", and 90 days if no CA is rotated. If the
  required cutoff is shorter, or must not require reissuing the fleet, a
  reloadable CRL is mandatory before enforcement ships. Also: is 90 days
  the right maximum leaf lifetime? Blocks 11a (verifier shape) and 11e.
- **OQ-6 Mesh attestation.** Reject a mesh boolean as proof and remove the
  unused `OPENDB_PEER_NETWORK_AUTHENTICATED` constant after checking
  consumers (recommended). Blocks nothing if rejected.
- **OQ-7 Pod-name identities.** *Changed.* Canonical numbers, or an exact
  configured prefix plus issuer policy; no arbitrary prefix (recommended).
  Blocks 11a.
- **OQ-8 Certificate parser (new).** Admit `x509-parser` (believed
  `MIT OR Apache-2.0`, tree not yet reviewed), used only on local material
  and already-verified leaves (recommended), or write a bounded in-tree
  decoder for four fields with no new crate? Blocks 11a.
- **OQ-9 Legacy plaintext targets (new).** Detect "does not speak TLS"
  automatically (recommended, §8.3), or require an explicit per-node list
  of legacy targets as the review proposed? Blocks 11c.
- **OQ-10 Migration policy (new).** Is the rolling migration, which needs an
  isolated peer network throughout phases 0-2, acceptable for sentbase
  deployments (recommended: yes, with the precondition written in the
  runbook), or must production use only the coordinated strict cutover with
  downtime? And who may authorize a stopped-cluster rollback? Blocks 11g.
- **OQ-11 Forwarding clock bound (new).** Which leader-to-follower monotonic
  clock-rate bound is supported (proposed 0.99), and what happens across a
  process or VM suspend (proposed: a suspended leader's budgets are treated
  as expired)? Without an answer production forwarding stays refused.
  Blocks 11i.

## 19. Review r1 disposition

Cross-family review of r1 at `460ef03`. Each finding was checked against
the repository and the pinned sources before a verdict; the checks are in
§16.

| Finding | Verdict | Evidence checked | What changed, where |
|---|---|---|---|
| P0-1 Plaintext path not closed atomically | Accepted | `handle_peer_rpc` and the receiver read a live process-wide permission; r1 bound nothing to the stream | T-10 and D-19 (provenance); serialized cutover with fences (§10.3); production and fixture permission separated, capability `0` on non-carrying streams (§11.1); race suite in 11g |
| P0-2 Local enforcement is not cluster integrity | Accepted | Follows from Raft: an enforcing voter trusts a permissive leader | D-15 (§1, §10.1); `peer_fleet_enforced()` gating both features (§10.4, §11); feature arming separated from the strict restart (§10.5); no live per-member rollback; F-4 reworded; mixed leader change and rollback drill in 11g |
| P1-1 Fallback and bidirectional readiness | Accepted, one part declined | r1 §8.3 did fall back after identity refusal | No plaintext after any refusal; memory cleared on success and never used for authority probes (§8.3); bidirectional evidence bound to membership log ID and material generation (§10.3); join rule, membership freeze, `immediate` prerequisites (D-16); 11c test now asserts refusal. **Declined:** an explicit operator list of legacy targets as the default, for the reason in §8.3; raised as OQ-9 |
| P1-2 Fresh strict joiner must not run permissive | Accepted | r1's blanket "stay in phase 2" rule applied to an empty joiner with no membership | Per-path failure table, "genuinely empty" definition, post-rename ambiguity (§10.3); `peer-identity.json` independent of the latch, wiped-voter rule (§6.2); lot 11f |
| P1-3 Operator arm and D-9 provenance | Accepted | `validate()`, `from_config()` and `root_range_raft_config()` discard the arm at construction; the latch has no provenance; three capability callers take an address only | Separate `build_armed`, preconfigured policy, coherent activation, provenance field and reconfirmation, withdrawn "cluster-wide pause" claim (§11.1); lot 11h |
| P1-4 Unambiguous identity and full profile | Accepted | webpki sources as listed in §16; `parse_node_id()` accepts leading zeros | Canonical grammar and exact prefix (§6.2); D-17 profile table using `KeyUsage::required` (§6.3); no pgwire key reuse (§6.1); parser decision as OQ-8; OQ-2 and OQ-7 recommendations |
| P1-5 Actual end of trust | Accepted | Same-CA renewal leaves the old leaf valid; first-frame wait is unbounded today; transfer timeout is 300 s | A-6 reworded (§3); maximum lifetime, expiry at use, connection bounds, generation-consistent reload, per-node fingerprint evidence, conditional CRL (§12.1); OQ-5 reframed |
| P1-6 Bound work from accept | Accepted | Task-per-accept with no bound; r1's 65-connection test contradicted its own overflow rule | Admission from accept, one deadline, serving pools, bounded telemetry (§8.2, T-2); T-9 restated as wire compatibility; heartbeat guarantee scoped to non-saturating load (F-10); lot 11b |
| P1-7 Whole-RPC bound, flush, Fatal proof | Accepted | `write_json_frame` has no flush; `_option` ignored; tokio-rustls buffering; openraft sources in §16 | T-11; §8.1 and §8.4; §9 rewritten with per-path retry semantics, no `StorageError` for transport, conversion audit instead of grep alone |
| P1-8 Forwarding clock contract | Accepted | Forwarding note §3.8 requires the bound; `forward.rs` assumes a shared clock | D-18 (§11.2); OQ-11; lot 11i cannot start without it and changes code, not comments |
| P1-9 Kubernetes rollout and condition | Accepted | `/ready` is leader-only; operator decoder denies unknown fields while the node emits more; the lab uses its own image and manifest | `OnDelete` procedure, staging rules, shared-compromise statement, envelope first then an advisory condition with `Unknown` on incomplete coverage (§12.2); lots 11d and 11j |
| P2-1 Comparison corrections | Accepted | Not re-fetched; adopted from the review's citations and marked so | §4 rewritten; unmeasured and universal claims removed |
| P2-2 rustls construction and sender matrix | Accepted | `builder_with_protocol_versions` source; `verify_server_cert_signed_by_trust_anchor` source | §8.1 construction, ALPN on both ends, SNI disabled; §6.4 resolves UNVERIFIED-2; T-4 extended; bad-origin behavior defined (§6.2); build-plan reference fixed |
| P2-3 Lot sizing and gates | Accepted | Make targets confirmed; SBOM tooling not re-read | Eleven lots (§14); four edges; SBOM and admission gates; real old binaries; failover and safety criteria replace "a leader at every step"; release matrices and extra targets; joint test before declaring D-10 lifted |
| P2-4 Owner decisions | Accepted | — | OQ-1, OQ-3, OQ-5, OQ-7 recommendations changed; OQ-8..OQ-11 added; D-15..D-19 added |
