# Authenticated, encrypted peer transport (ODB-RAFT-11)

Date: 2026-12-19 (revision r5, 2026-12-19; see [Review r4 disposition](#22-review-r4-disposition))
Status: Design proposal, revision r5. No lot is built. Owner decisions of
2026-12-19 are recorded in §17 (identity, parser crate, leaf lifetime and
revocation, migration policy). OQ-4 and OQ-13 (2026-12-19), OQ-11 (2026-12-21)
and OQ-12a for the first deployments (2026-12-26, 11k Q7) are decided and
recorded in §18. Decisions D-1..D-22 not marked "decided by the owner" are
the author's recommendations. OQ-1, OQ-3, OQ-6, OQ-9 and OQ-12b are open
(§18). This branch changes documentation only.
Base: `origin/main` at `a6113b1` (lots 09a-09g of ODB-RAFT-09 merged).
Pinned libraries read: `openraft 0.10.2`, `rustls 0.23.46`,
`rustls-webpki 0.103.17`, `tokio-rustls 0.26.4`, `rustls-pki-types 1.14.1`,
`ring 0.17.14` (all already in `Cargo.lock`).
Companion documents: `docs/specs/2026-12-16-raft-snapshots-design.md` ("the
snapshot spec"; its decisions are "snapshot D-n", its rules "Rule S-n") and
`docs/notes/raft-not-leader-forwarding-v2-2026-12-11.md` ("the forwarding
note").

Revision history. r1 (`460ef03`), r2 (`0bea051`) and r3 (`7e20a8e`) were
each reviewed cross-family with verdict CHANGES, as was r4 (`65af19e`, one
residual P1); r5 folds that in. §19-§22 give the dispositions. Every
finding was checked against the
repository and the pinned sources before it changed this text.

Rules are T-1..T-11. §16 lists what was verified by reading sources and
what is `UNVERIFIED`.

## 1. Problem and goal

Nodes of one opendb cluster talk over two TCP ingresses; neither
authenticates its peer or protects its bytes:

| # | Fact on `main` (`a6113b1`) | Evidence |
|---|---|---|
| 1 | The Raft peer listener spawns one task per accepted socket, unbounded in number and idle time, reads one frame and dispatches into the Raft core with no peer identity | `serve_peer_rpc_with_listener()` / `handle_peer_rpc()` in `crates/opendb-consensus/src/raft.rs` |
| 2 | The frame length is bounded before allocation, at 16 MiB, before any authentication | `read_json_frame_after_first_byte_bounded()`, `MAX_RAFT_RPC_FRAME_LEN` |
| 3 | The Raft client opens a fresh plaintext `TcpStream` per RPC, transfer and probe. Append and vote ignore their `RPCOption`; `write_json_frame` never flushes | `TcpRaftNetwork::call()`, `full_snapshot()`, `probe_peer_snapshot_capability()`, `write_json_frame()` |
| 4 | Forwarding transport exists only in `test-forward-auth` fixture builds; it trusts the `Hello{node_id}` claim and assumes a shared clock | `lib.rs`, `forward.rs` |
| 5 | Shipping builds refuse `OPENDB_FORWARD_WRITES=on`, `OPENDB_RAFT_SNAPSHOTS=on` and both test switches "until ODB-RAFT-11" | `validate_forwarding_gates()` / `validate_snapshot_gates()` in `crates/opendb-node/src/config.rs`; snapshot D-6/D-10 |
| 6 | No authenticated cluster identity: openraft's `cluster_name` is a constant, and "same cluster" is the bootstrap ID set, `{0,1,2}` in the base manifest | `root_range_raft_config()`; `deploy/k8s/base/statefulset.yaml` |
| 7 | TLS exists for pgwire only: server-side, no client certificate, rustls with `ring`, loaded once | `crates/opendb-node/src/pgwire/tls.rs`, `secret_file.rs` |
| 8 | The operator is status-only and reads no Secret. Its `/status` decoder denies unknown fields while the node already emits fields it does not know; it reads the body unbounded | `crates/opendb-operator/src/{main,recovery}.rs`, `crates/opendb-node/src/health.rs` |
| 9 | No node, operator or lab code calls the membership wrappers (`add_learner`, `change_membership`). A non-join start always calls `initialize_cluster()` | `root_range.rs`, `crates/opendb-node/src/main.rs`, `tools/k3s-snapshot-lab.ts` |

Goal: every byte exchanged between two nodes travels on a mutually
authenticated, encrypted channel on which each side has proven it is node
`N` of cluster `C`; a live plaintext cluster can reach that state without
losing quorum under stated preconditions; and once the fleet enforces it,
the features gated by snapshot D-10 can be enabled in shipping builds.

Channels in scope: Raft JSON RPCs; binary snapshot transfer (snapshot spec
§8.1); the `SnapshotCapability` advertisement (snapshot D-9); follower
write forwarding (forwarding note §3.7).

What a guarantee covers (D-15). **Local enforcement gives local channel
properties**: this node accepts and dials only authenticated streams. Two
capabilities need only that: receiving a snapshot on an authorized stream,
and answering capability `1`. **Everything else that snapshot D-10 gates**
(building, sending, both ends of forwarding) needs the fleet property:
trusted starting state, unique node identities, every member durably
enforcing, and a peer network isolated from untrusted writers and observers
for as long as any member accepted plaintext. The node tracks the "every
member enforcing" part (§10.4); the rest is an operator precondition.

## 2. Non-goals

- No Byzantine fault tolerance (§3).
- No protection of a plaintext or mixed cluster against an on-path attacker.
- No encryption at rest. No change to pgwire authentication or pgwire TLS.
  No TLS on health or admin listeners.
- No built-in CA, automatic issuance, join tokens or signer in the node.
- No hostname verification, no Common Name semantics, no wildcard or
  cluster-wide certificate (owner decision).
- No certificate revocation list (owner decision); no FIPS mode; no
  post-quantum key exchange.
- No connection pooling in v1. No replicated cluster UUID.
- No operator-driven issuance; the operator's view never authorizes a
  transition.
- No live per-member downgrade once any node has latched.
- **No membership administration surface.** This design specifies how the
  transport treats membership operations; it does not add the control path
  that performs them in a shipping deployment (fact 9, OQ-12).
- No Python.

## 3. Threat model

In scope once the fleet enforces:

| ID | Adversary | Defense |
|---|---|---|
| A-1 | Passive observer on the peer network | TLS 1.3 (D-11) |
| A-2 | Active on-path attacker (inject, alter, replay) | TLS 1.3 integrity, no 0-RTT, mutual authentication (T-1) |
| A-3 | Unauthorized process that can reach a peer port | Client certificate before any application byte is dispatched (T-1, T-2) |
| A-4 | Node of another opendb cluster | Cluster name in the certificate, checked on both sides, never bypassed by a plaintext retry (D-2, T-3, D-7) |
| A-5 | Member speaking as another member | Sender consistency (T-4); one canonical identity per node |
| A-6 | Holder of a superseded credential | **Bounded, not immediate** (D-9): trusted until expiry or removal of every trust path; the supported clock skew (60 s) is the uncertainty of that instant in real time |
| A-7 | Unauthenticated resource exhaustion | Admission bounded from `accept` (T-2) |

Out of scope: a compromised member (Raft is crash-fault tolerant); a
compromised CA key, issuer policy or host root (whoever can obtain a
certificate for an exact cluster and node ID is that node, and the node
cannot check the issuer's policy); tampering while any member accepted
plaintext (no later handshake validates prior history; evidence of it is a
recovery incident); volumetric denial of service (F-10); traffic analysis;
harvest-now-decrypt-later (accepted for v1); wall-clock attacks (a wrong clock costs
connectivity, and can extend acceptance of an expired leaf by its error).

## 4. State of the art

From the documentation pages cited by the r1 review for etcd v3.6,
CockroachDB, TiKV / PD and PostgreSQL, which the author did not fetch
(§16).

| Topic | etcd 3.6 | CockroachDB | TiKV / PD | PostgreSQL physical replication | opendb (this spec) |
|---|---|---|---|---|---|
| Peer material | Separate peer certificate, key and trusted CA | Node certificate and key in `--certs-dir`; one shared principal | Distinct key pairs per component | Server and standby certificate settings | Three files, separate from pgwire (D-1) |
| Mutual auth | A trusted CA also requires client certificates | Always, unless `--insecure` | When the CA is set | A client CA plus a `hostssl` rule with `clientcert=verify-ca` or `verify-full` | Always inside TLS (T-1) |
| Who is the peer | SAN check; optional CN and hostname restrictions | CN `node` plus address SANs | Optional CN list, which can name roles | CN mapped to a role; hostname under `sslmode=verify-full` | URI SAN naming cluster and node, checked against the intended target (D-2, D-3) |
| Wrong-cluster guard | Cluster ID on peer requests | Cluster ID check | Cluster ID from PD | System identifier from `IDENTIFY_SYSTEM` | Cluster name in the certificate (T-3) |
| Rotation | Leaf re-read on new connections; CA pools built at configuration time | Node and CA reload on `SIGHUP` | Re-read on new connections | Reload on signal; existing streams not renegotiated | Polling plus `SIGHUP`, one generation (D-9) |
| Plaintext to TLS | Peer URL change needs a member update and restart | No in-place migration documented | TiUP limits toggling to a single-PD cluster | `sslmode=prefer` is a compatibility option | `off`, `permissive`, `strict` with a latch and an isolation precondition (D-7, D-8, D-15) |
| Revocation | Peer CRL file | CRLs unsupported; OCSP off by default; long CLI default lifetimes | None documented | CRL files and directories | 90-day leaves, CA rotation, no CRL (owner decision, D-9) |

Taken: mutual TLS as the only secure mode, no-restart rotation, peer
material separate from client-facing material, no "encrypted but
unauthenticated" mode. Declined: member allow-lists as the identity
mechanism, which cannot say which node is speaking.

None of the cited pages documents a verified, automatic, zero-downtime
plaintext-to-mTLS migration. §10 is this project's own mechanism and is
specified and tested as such.

## 5. Design rules

- **T-1 (mutual, always).** A TLS peer connection proceeds only when each
  side's certificate satisfies the peer profile (§6.3) under the other's
  current trust bundle. No server-only TLS, no unverified encryption.
- **T-2 (bounded from accept; no dispatch before authorization).** A
  connection holds a bounded admission permit from `accept` until
  authorized or closed, under one deadline (§8.2). On a TLS connection the
  authorizing side dispatches no application frame, allocates no buffer
  sized from peer input and makes no Raft or store call before the
  handshake completed and T-3 passed. This is a guarantee about the side
  that rejects: in TLS 1.3 a client may already have written when the
  server refuses its certificate, and those bytes are discarded unread.
- **T-3 (same cluster, expected node).** After every handshake each side
  derives `(C, N)` from the verified leaf. The server requires its own
  cluster. The client requires that and the node it intended to dial, and
  writes nothing before that check. A mismatch is never followed by a
  plaintext attempt.
- **T-4 (sender consistency).** On an authenticated stream, anything that
  names its sender must name the certificate's node, checked before any
  effect: the leader or candidate ID of a request vote before any vote
  observation (including the legacy InstallSnapshot dummy append and the
  binary snapshot header); `PeerHello` request and response metadata; the
  forward `Hello`, `HelloAck`, unit origin and response request ID. A
  transfer's chunks and acknowledgments stay on its one authorized stream.
  Historical log IDs, membership entries and higher votes in replies may
  name another node.
- **T-5 (transport failure is a network error).** No TLS, certificate,
  identity, reload or latch failure reaches openraft except as
  `RPCError::Network` / `Unreachable` on a `RaftNetworkV2` method, or
  `StreamingError::Unreachable` / `Closed` on `full_snapshot`.
  `StreamingError::StorageError` is never built for a transport condition,
  and nothing of the kind is returned through `RaftLogStorage`,
  `RaftStateMachine`, `build_snapshot()`, `install_snapshot()`,
  `get_current_snapshot()` or `purge()`. Extends Rule S-8.
- **T-6 (reload never degrades by error).** A reload installs one complete,
  validated generation or changes nothing. The passage of time is not an
  error: material that expires is withdrawn from use whether or not a
  replacement exists (§12.1).
- **T-7 (enforcement is monotonic).** Once a node enforces it never accepts
  or dials plaintext again in this data directory without a stopped-cluster
  procedure. In one process `peer_auth_enforced()` only turns true.
- **T-8 (permissive claims nothing).** A node that is not enforcing has no
  D-10 feature, and a TLS connection it makes grants nothing a plaintext
  one would not.
- **T-9 (`off` is wire-compatible).** With the mode `off` the bytes on every
  peer channel are those of `main`. Admission bounds, exchange deadlines and
  flushes apply in every mode and are not wire changes.
- **T-10 (authorization is a property of the stream).** Every stream
  carries an immutable record through every wrapper: `Plaintext`, or
  `Tls{peer identity, channel, material generation}`. Whether a stream may
  do something is read from that record, never from the current mode or a
  live process-wide permission. In a shipping build, snapshot receive and
  send, capability credit, `PeerHello` and forwarding require a `Tls`
  record for that channel. Plaintext snapshot permission exists only in a
  fixture build through the fixture switch, on a separate code path that
  can never create production evidence.
- **T-11 (one budget per exchange; flush before waiting).** Every exchange
  runs under one absolute deadline taken once at call entry and covering
  encode, resolve, connect, handshake, the one permitted retry, write,
  flush, read and decode (§8.4). A writer flushes before waiting for a
  reply and before closing. Server reads and writes are bounded.

## 6. PKI and identity

### 6.1 D-1 — PKI model: operator-provided files

**Decision.** The node consumes three PEM files from one directory
(§12.1) and issues nothing: `OPENDB_PEER_TLS_CERT` (chain, leaf first),
`OPENDB_PEER_TLS_KEY` (one unencrypted block, owner-only) and
`OPENDB_PEER_TLS_CA` (one to sixteen CA certificates, both directions,
never the system store).

The documented deployment is one dedicated CA per cluster. The issuer must
authorize a request for the exact cluster name and node ID to the workload
that is that node. The peer key must not be the pgwire key: startup compares
the public keys and refuses equality.

Alternatives rejected: a built-in CA; self-signed auto TLS; cert-manager as
the model (kept as a provisioning path); an operator-attested network
(OQ-6); a signer in the node binary (OQ-1: v1 documents `openssl`).

### 6.2 D-2 — Node identity (decided by the owner, 2026-12-19)

**Decision.** One certificate per node. A leaf carries exactly one URI
subject alternative name in the `opendb` scheme, in a canonical ASCII form:

```
opendb://<cluster-name>/node/<decimal>
opendb://<cluster-name>/node/<prefix>-<decimal>   (only with OPENDB_PEER_TLS_NODE_NAME_PREFIX)
```

- `<cluster-name>` equals `OPENDB_CLUSTER_NAME` byte for byte: a lowercase
  DNS-1123 subdomain.
- `<decimal>` is a canonical `u64`: no sign, no leading zero, no overflow.
- The prefix form is accepted only with exactly the configured prefix,
  itself a valid DNS label. Both spellings must be bound to the same issuer
  assignment.
- Refused: no or several `opendb` URIs, a second identity that fails to
  parse, other scheme case, escapes, port, user info, query, fragment,
  trailing slash, non-ASCII, any other prefix. No wildcard, no cluster-wide
  certificate. Other SAN types and the CN are ignored.

`--node-id` keeps its lenient grammar; the certificate grammar is stricter
and is compared with the numeric ID.

A peer proves it is node `N` of cluster `C` by completing a TLS 1.3
handshake (key possession through CertificateVerify) with a leaf that
satisfies §6.3; the verifier's reference identity comes from its own
configuration and the Raft ID it dialed, never from the peer.

Authorization after authentication:

| Channel | Server requires | Client requires |
|---|---|---|
| AppendEntries, legacy InstallSnapshot, Vote | T-3; request vote names `N`, before any core call | Server is the dialed target |
| Binary snapshot stream | T-3; header vote names `N` before the vote observation; then snapshot spec §8.2 | Server is the dialed target |
| SnapshotCapability, PeerHello | T-3; PeerHello request metadata names `N` | Server is the dialed target; PeerHello response names it |
| Forward `Hello` and unit | T-3; `Hello.node_id == N`; `N` in the leader's effective membership, and this node still leader, at Hello and again before dispatch; `origin_node_id == N` | Server is the dialed target, `HelloAck.node_id` equals it and the intended leader; response carries the request ID |

A forwarded unit with a foreign origin is found after a slot was acquired:
in a shipping build the slot is released, no handler runs and the
connection closes with no outcome frame (the fixture build keeps `57P03`).

Raft RPCs are not filtered by membership: a server must answer a leader or
candidate it does not yet know as a member.

Interactions:

- *Wrong-cluster refusal* moves to the first handshake and works for equal
  bootstrap sets, between nodes that use TLS. A join with the mode `off`
  keeps today's behavior.
- *09g join (D-22).* In a shipping build with the mode not `off`, a leader
  calls `add_learner` only if it enforces and holds fresh *candidate
  evidence* that the joiner enforces. A candidate is not a member and an
  empty joiner has no membership, so the member probes of §10.3 cannot
  produce it. The route is: the leader dials `PeerHello` to the proposed
  (ID, address), which it has before openraft sees them; a node that
  receives an authorized `PeerHello` from a same-cluster node it holds no
  evidence for dials that node back at the `advertisedAddr` of the
  request, expecting exactly that identity (T-3), so a wrong address only
  fails. This needs no log and no bootstrap entry for the leader. Candidate
  evidence is keyed by (ID, address), kept apart from fleet evidence, and
  authorizes nothing but this admission. After admission both sides
  refresh it under the new membership by the same route until the learner
  has installed state, even if the candidate evidence is still fresh; that
  refreshed evidence is what §10.4 needs before a snapshot is sent to it.
  Reverse probes are rate-bounded and deduplicated per caller. No reverse
  path, no admission. The existing
  capability checks before a learner send and before promotion stay.
- *Identity reuse (D-20).* Reusing the node ID of a voter whose data was
  lost is **not supported in v1**. A wiped voter is removed and a new node
  joins under a new ID. Nothing in the node detects a wipe: an empty
  directory under genesis settings calls `initialize_cluster()` today
  (fact 9), with or without this design. That hazard is pre-existing; the
  runbook forbids it, and closing it belongs with the membership
  administration surface (OQ-12).
- *Snapshot D-9.* The three capability call sites pass the expected node ID
  and the TLS runtime (§11.1).

### 6.3 D-17 — Certificate profile

The stock verifiers do not establish the profile: webpki's role usages are
required-if-present; `valid_uri_names()` drops entries that fail to parse;
`anchor_from_trusted_cert()` checks neither CA constraints nor validity;
the validity field is not public.

**Decision (parser decided by the owner, 2026-12-19).** The `x509-parser`
crate is admitted for strict decoding. Its version, full dependency tree
and licenses are reviewed in lot 11a before the edge is added
(`UNVERIFIED-7`). It parses only local material and the presented
certificates of a remote chain that webpki has already verified (the leaf
for the profile, the intermediates for their `notAfter` only, which webpki
keeps private). `authorize_peer()` runs on both sides after
the handshake, and the same checks run on local material at load:

| Check | Applies to | Mechanism |
|---|---|---|
| Chain, signatures, validity at `now`, role usage | Local and remote leaf | rustls / webpki path building with the ordinary role-specific usage |
| Extended key usage lists `serverAuth` **and** `clientAuth` | Leaf only | Strict decoding of the leaf |
| Exactly one well-formed canonical identity | Leaf | Strict decoding of the SAN extension, errors reported |
| Key usage allows digital signature | Leaf | Strict decoding |
| Validity period at most 90 days | Leaf | Strict decoding |
| Private key corresponds to the leaf | Local leaf | Positive check at load |
| `cA` true, `keyCertSign`, valid at `now` | Each configured anchor, at load, reload and on the time tick | Strict decoding |

The dual usage is checked on the leaf only: webpki's usage validator runs
on every certificate of a path and would reject an ordinary intermediate
without extended key usage. No URI name constraint is put on the CA:
webpki 0.103.17 fails closed on them. The exact assignment is enforced by
issuer policy and `authorize_peer()`. The documented CA profile is
`basicConstraints` critical with `cA` true, and `keyCertSign`.

### 6.4 D-3 — No hostname verification

**Decision.** Peers are verified by identity, not address: no DNS or IP SAN
check, SNI disabled. The client installs a custom `ServerCertVerifier`
that calls `rustls::client::verify_server_cert_signed_by_trust_anchor`
(which omits only the name and revocation checks) and delegates the
signature callbacks to the provider. The server uses rustls's client
verifier with client authentication mandatory. Identity and profile are
then checked by `authorize_peer()`.

## 7. Configuration

| Setting | Default | Meaning |
|---|---|---|
| `OPENDB_PEER_TLS_MODE` | `off` (OQ-3) | `off`, `permissive` or `strict` (§10.2) |
| `OPENDB_CLUSTER_NAME` | unset | Cluster name. Required when the mode is not `off` |
| `OPENDB_PEER_TLS_CERT` / `_KEY` / `_CA` | unset | The three files, in one directory. Required when the mode is not `off` |
| `OPENDB_PEER_TLS_NODE_NAME_PREFIX` | unset | Exact pod-name prefix accepted in identities |
| `OPENDB_PEER_TLS_RELOAD_SECS` | `30` | File polling period, 1 to 300. `0` disables file polling only; the time tick and `SIGHUP` remain |
| `OPENDB_PEER_TLS_ENFORCE` | `confirmed` | `confirmed` or `immediate`; `immediate` only with `strict` |
| `OPENDB_PEER_TLS_ACK_REGRESSION` | unset | Acknowledges one recorded fleet regression by its ID (§10.4) |
| `OPENDB_FORWARD_WRITES`, `OPENDB_RAFT_SNAPSHOTS` | `off` | Existing switches; see §11 for when `on` is accepted |

The maximum leaf lifetime is 90 days and is not a setting (owner decision).

`opendb-node --peer-tls-check` validates settings and material, prints the
identity, the leaf and bundle fingerprints and the validity dates, and
exits. It is the preflight for a coordinated start, where stopped peers
cannot answer probes, and the inspection tool of §12.3.

Everything is validated in `main.rs` before the data directory is created
or changed and before any bind, including the startup classification of
§10.6.

## 8. Transport

### 8.1 Where the code lives

- New module `crates/opendb-consensus/src/peer_tls.rs`: identity grammar,
  `authorize_peer`, verifiers, stream records (T-10), the `PeerTlsRuntime`
  handle, dial and accept helpers, and the latch and identity files under
  `root-range/` (consensus already owns the snapshot latch there).
  Consensus never reads settings or certificate files.
- `crates/opendb-node`: settings, certificate file reading, the reload
  task. The PEM scanner and descriptor checks of `pgwire/tls.rs` and
  `secret_file.rs` move to a module both callers import, keeping their
  bounds and owner checks.
- Frame helpers become generic over the stream and gain an explicit flush
  and deadline. tokio-rustls buffers ciphertext like a `BufWriter`, and
  `write_json_frame` ends at `write_all` today.

Dependency edges to crates already locked: `opendb-consensus` gains
`tokio-rustls` (default features off, `ring` only), `rustls-pki-types`,
`rustls-webpki` and `ring`. New crate: `x509-parser` and its tree (§6.3).
Each lot that touches a manifest declares it and the lock entry as scope
exceptions, runs `make sbom` and passes `make check-admission`.

Construction, both ends:
`builder_with_provider(Arc::new(ring::default_provider()))
.with_protocol_versions(&[&TLS13])`, kept explicit even though Cargo
unifies the node's `tls12` feature. Client resumption, server session
storage and ticket issuance are each disabled explicitly; early data and
SNI are disabled; ALPN is `opendb-peer/1` or `opendb-forward/1`, and both
ends assert the negotiated value.

### 8.2 Listener

Admission (T-2), in every mode: a permit from a bounded pending pool is
taken before the task is spawned or the socket peeked; one deadline runs
from accept through classification, handshake and `authorize_peer`; an
admitted connection then moves to a bounded serving pool with a first-frame
idle bound and a cap on aggregate bytes held from read through dispatch.
Every exit releases its permits. The forward ingress keeps its own pools.
Lot 11b fixes the concrete limits. This bounds memory and tasks; it does
not keep healthy peers served during a flood (F-10).

Dispatch on the first byte, without consuming it:

| First byte | `off` | not enforcing | enforcing |
|---|---|---|---|
| `0x16` (TLS handshake) | close | TLS accept | TLS accept |
| `0x00`, `0x01` (JSON length) | as today | as today, record `Plaintext` | close |
| `0x53` (binary snapshot) | as today | as today, record `Plaintext` | close |
| other | close | close | close |

### 8.3 Dialer

`dial_peer(target_id, addr, channel, deadline)` replaces the three connect
sites in `raft.rs`; the forward client is converted in lot 11i and is
TLS-only.

- `off`: plaintext. Enforcing: TLS and `authorize_peer`; no retry in
  plaintext.
- Not enforcing: TLS first. **One** plaintext retry on a fresh socket,
  inside the original deadline, is permitted only when the first attempt
  ended with a close or reset **after zero bytes were received**, counted
  below the TLS layer. A partial record, a TLS alert, a timeout, a local
  failure, and every chain, validity, profile, ALPN, identity or
  application refusal exclude it.

A zero-byte close is ambiguous: a TLS-capable peer whose pending pool is
full closes the same way. The retry is therefore a compatibility measure
with these limits, and nothing more is claimed for it:

- its memory is scoped to (target ID, address, local material generation),
  lasts at most 30 s, and is cleared by any authenticated success with that
  target, which also invalidates a concurrent late retry;
- it is never used for a probe that grants authority (`PeerHello`,
  capability) in a shipping build; fixture builds keep their plaintext
  probes, which create no production evidence (T-10);
- on a `strict` node it is discarded per target at the first authenticated
  success and entirely at cutover (§10.3).

A node whose certificate is refused by a TLS-speaking peer gets no
plaintext retry toward it, but may still reach peers that do not speak TLS
(F-2). Whether an explicit operator list of legacy targets is also offered
is OQ-9.

### 8.4 D-12 — One connection per call; the exchange budget

**Decision.** A fresh connection and a full TLS 1.3 handshake per RPC,
transfer, probe and forwarded unit; no resumption, no early data.

**Budget (T-11).** openraft's `soft_ttl()` is three quarters of its option:
37.5 ms for replication and heartbeat and 112.5 ms for vote at the default
timers, and 150 ms per snapshot step. A flat budget of that size would make
a legal append impossible: one command may be 15 MiB and a batch 16 MiB,
and 15 MiB alone needs about 126 ms on a 1 Gbit/s link. A single entry
cannot be split, so the budget is size-aware:

```
deadline = entry + soft_ttl + ceil(request_bytes / B_min)
```

`B_min` is the supported minimum sustained **application** throughput of
one exchange: request bytes through batch measurement, encoding, TLS, the
wire, the peer's disk and the acknowledgment. It is proposed at 8 MiB/s on
a supported link of at least 100 Mbit/s (12,500,000 B/s, about
11.9 MiB/s), which leaves a third as headroom; lot 11b measures whether
that headroom is enough (`UNVERIFIED-9`). A heartbeat is bound by
`soft_ttl` alone; a 16 MiB batch gets 2 s more. Within the total, an
exchange that moves no byte for `soft_ttl` ends. This applies in `off`
too: lot 11b gates plaintext and lot 11c gates TLS on near-limit single
entries and catch-up batches at the envelope with default options reaching
a durable acknowledgment, with replication continuing. Snapshot transfer
keeps its step, overall and cancellation bounds; probes keep theirs;
forwarding counts TLS and `Hello` inside its submission budget.

The handshake cost is estimated, not measured (`UNVERIFIED-3`); lot 11c
measures it under OQ-4, and a miss blocks release pending a measured remedy
(a persistent authenticated connection per peer, with a lifetime bound).

### 8.5 D-11 — Crypto choices

**Decision.** rustls through tokio-rustls; the `ring` provider chosen
explicitly (`aws-lc-rs` would add a C build and a second crypto stack);
TLS 1.3 only on peer channels; provider default suites; leaf keys of any
type webpki verifies with `ring`, ECDSA P-256 recommended.

## 9. Failure semantics (D-10, Rule T-5)

Retry behavior is that of the pinned openraft (§16).

| Site | Failure | Mapped to | Then |
|---|---|---|---|
| `append_entries` | Transient: resolve, connect, I/O, deadline, a silent remote close that cannot be classified | `RPCError::Network` | Rank +2; backoff above 20 |
| same | Classified persistent refusal (chain, validity, profile, ALPN, identity; unusable local material), typed TLS errors preserved through read and flush | `RPCError::Unreachable` | Rank +100; backoff at once |
| `vote`, heartbeat | Either class | Same variants | No backoff on these paths. The dialer answers `Unreachable` from a per-target memory of **classified persistent** refusals (at most 1 s), invalidated by a success or a change of target address or material |
| `full_snapshot` | Transport or authentication failure | `StreamingError::Unreachable` | Transmitter backs off, retries with a fresh transfer ID |
| `full_snapshot` | Cancellation | `StreamingError::Closed` | Ends quietly |
| Probes | Any failure | `unknown` | No capability `0`, no latch change; snapshot D-3 only on a decoded qualifying refusal |
| Forward client | Failure before the unit write starts | `NotSent`, or 0A000 on version mismatch | Definite |
| Forward client | Failure once the write, including its flush, started | `AfterSend` | 08007 for an unresolved commit, no replay; definite for a dry run |
| Listener, **before dispatch** | Handshake failure, T-3 or T-4 refusal, admission deadline | Connection closed | No Raft call, no vote observation, no response |
| Listener, **after dispatch** | Deadline or lost acknowledgment after a request was submitted | Connection closed | The submitted operation completes independently: a snapshot stream has already observed its vote before staging, and an admitted install and its queued purge finish |
| Reload | Invalid or inconsistent generation | Previous generation kept | Node keeps serving |
| Local leaf or every anchor expires | Material withdrawn from use | Network errors | Partitioned until a reload; the node does not exit |

Why none of this becomes `Fatal`: the dialer is called only from network
methods, probers and the forward client; the listener reaches the core only
after T-3 and T-4; an admitted install carries its admission as a token;
`StorageError` is never built for transport. Each lot audits every error
conversion on the paths it changes.

## 10. Migrating a live cluster

### 10.1 D-15 — What the migration guarantees (policy decided by the owner, 2026-12-19)

**Decision.** The supported path is the rolling migration, on a peer
network isolated from untrusted writers and observers throughout phases
0-2, including while some nodes have latched and others have not. A
stopped-cluster rollback happens only on an explicit owner decision.

- The migration preserves availability. It secures nothing retroactively.
- Once **any** node has latched, no live member may be reopened to
  plaintext.
- A pre-ODB-RAFT-11 binary ignores every file of this design. Keeping old
  binaries and restored directories out is operational: enforcing members
  refuse their plaintext, and the runbook covers verification before
  re-admission.
- A coordinated strict start (all nodes stopped, then started with
  `strict` and `immediate`) remains available for a new cluster or by owner
  decision. Its preflight is `--peer-tls-check` on every node, comparing
  bundle fingerprints, since stopped peers cannot answer probes.

### 10.2 D-7 — Three modes

| Phase | Each node | Listener | Dialer | Claims |
|---|---|---|---|---|
| 0 | `off`, and old binaries | plaintext | plaintext | none |
| 1 | `permissive` | plaintext and mTLS | mTLS first; one plaintext retry on a zero-byte close | none |
| 2 | `strict`, not latched | as phase 1 | as phase 1 | none |
| 3 | `strict`, enforcing | mTLS only | mTLS only | local channel properties |
| 3+ | every member enforcing | mTLS only | mTLS only | fleet property under D-15 |

Split brain is not possible at any step: a refused connection is a
partition. Membership is frozen during a migration; any membership change
invalidates the evidence of §10.3.

### 10.3 D-8 — Enforcement latch

`OPENDB_PEER_TLS_MODE=strict` is the operator arm. The node enforces once
`<data_dir>/root-range/peer-tls-enforced.json` is durable and published:

```
peer_auth_enforced() = mode == strict && latch_durable && cutover_published
```

**PeerHello.** A read-only JSON method, sent and answered only on
authorized `Tls` streams. Request and response both carry
`{helloVersion: 1, cluster, nodeId, advertisedAddr, mode, enforced,
fleetState, processGeneration, materialGeneration, binaryVersion}`, each bound to its
stream by T-4. Old binaries never see it; `SnapshotCapability` is
untouched. Every node with the mode not `off` probes every other member
every 10 s on a fresh connection.

**Evidence for a member `M`** has two halves, each with its own observation
time on the monotonic clock, each fresh for 30 s (three polling periods):

- *outbound*: a `PeerHello` this node dialed to `M`'s membership address;
  its response is the source of what `M` reports;
- *inbound*: a `PeerHello` request received from `M`. A client authorizes
  the server before it writes, so receiving the request shows `M` accepted
  this node's certificate and can route to it.

Both halves must show the same remote `processGeneration`, and must have
been taken under the same full membership log ID and local material
generation. Evidence is discarded on a newer failure for `M`, a membership
change, a local reload, or a change of `M`'s process or material
generation; a result older than the newest request is ignored.

The latch needs that evidence, with a reported mode of `permissive` or
`strict`, for **every** other member of a known, non-empty effective
membership (joint configurations included, voters and learners). `{self}`
needs no probe.

**Cutover.** An admission lock is not enough: a plaintext task that passed
its check can then wait for queue capacity, and `Raft::vote` and
`Raft::append_entries` await a queue send that closing the socket does not
cancel; a response read begun earlier can finish later and change the
snapshot D-3 flag or return success to Raft. The transition therefore
quiesces plaintext work before anything is published:

1. Close plaintext admission, inbound and outbound, including the retry of
   §8.3. From here no new plaintext task starts.
2. Quiesce. Every inbound plaintext connection task is registered; each is
   cancelled and **joined**. Every outbound plaintext exchange is counted
   and runs under a cancellation signal that makes it return
   `RPCError::Network` without delivering a reply, updating snapshot D-3 or
   writing a cache entry; the cutover waits for the count to reach zero.
   Response delivery, D-3 updates and cache writes are inside the counted
   region. Core work already enqueued finishes on its own; its reply is
   dropped. No waited-on task needs a lock the cutover holds.
3. If quiescence is not reached by the drain deadline: reopen admission,
   stay in phase 2, retry later.
4. Re-read membership, evidence and reload generation, which openraft may
   have changed meanwhile. If anything moved: reopen and retry.
5. Write the latch (temp, `sync_all`, rename, directory sync). **The rename
   is the irreversible point**: from it, plaintext stays closed whatever
   happens next.
6. After the directory sync succeeds, publish `peer_auth_enforced()`.

Because of T-10, publication enables nothing for a stream that is not
`Tls`.

**Durability.** After a rename whose directory sync did not complete, a
power loss can leave either the new entry or none. Recovery handles both:
a visible valid latch is honored, and its durability is re-established
(directory sync) before the node binds or publishes; an absent latch means
the node restarts in phase 2 and confirms again. Nothing was published
before the sync, so no peer ever saw this node as enforcing.

| Path | When | If durability cannot be established |
|---|---|---|
| Fresh | `strict` on an empty directory (§10.6) | Stays unbound; retries or fails startup; never runs permissive |
| Immediate | `OPENDB_PEER_TLS_ENFORCE=immediate` | Same |
| Confirmed | Live migration, evidence complete | Before the rename: reopen, phase 2, `latchError`, retry. After it: plaintext stays closed, sync retried, nothing published |

Latch contents: `{enforced, cluster, node_id, enforcement_epoch,
enforced_at_unix_ms, fleet}`. `enforcement_epoch` is a random identifier
generated when an enforcement history starts (the fresh, immediate or
confirmed latch creation) and kept through every later fleet rewrite;
§11.1 binds snapshot evidence to it.

**`immediate`** bypasses confirmation only: never identity, the durable
latch or snapshot D-9. It can cut off a member that was not ready and can
lose quorum. Preconditions (D-16): the operator has verified a TLS-capable
majority of each voting configuration with `--peer-tls-check`. A member
that is down for good during phase 2 halts the migration (F-5): removing
it needs the governed control path of OQ-12, which v1 does not ship.

### 10.4 Fleet state

The latch's `fleet` field is one of:

- `unconfirmed`;
- `confirmed{membership}`, the full stored membership: log ID, every
  voter set of a joint configuration, learners and addresses;
- `suspended{regression_id, by, since}`.

```
peer_fleet_enforced() = peer_auth_enforced() && fleet is confirmed
    && current membership is known, non-empty and contains this node
    && effective == committed == fleet.membership   (whole record, not the IDs)
```

*Confirmation* needs that stable membership and §10.3 evidence with
`enforced: true` for every other member, all taken under it.

*Continuity.* A sampled view cannot certify what happened between two
samples, so nothing is carried. The first observation of an effective or
committed membership that differs from the confirmed record (a pending
change, even one that later reverts to the same log ID; a skipped
configuration with the same IDs and other roles or addresses; the removal
of this node; an empty view) sets the state to `unconfirmed`, in memory at
once and then durably. Only a fresh confirmation of the full configuration
restores it. A fleet rewrite computed for an older view is discarded under
the latch's serialization.

*Regression.* Once the fleet is confirmed (not during a first roll, where
permissive peers are expected), a fresh authenticated `PeerHello`
reporting `enforced: false` from a member is negative evidence and is
kept: the node records
`suspended`, and features stay off. Later silence, a later
`enforced: true`, the member's removal and a restart of this node do not
clear it. Resuming requires fresh positive evidence from every member
**and** the operator's `OPENDB_PEER_TLS_ACK_REGRESSION=<regression_id>`,
given after the D-15 incident procedure.

*Silence* from a member of an unchanged confirmed membership changes
nothing: one node being down does not turn features off.

*Write failures.* Fleet rewrites are serialized with the latch and synced.
A confirmation is published only after its sync. A downgrade (departure or
suspension) takes effect in memory first; if its write fails the node
reports `fleetWriteError`, keeps features off and retries. If the process
then dies before the write succeeds, the old confirmation is still on disk
and no later probe can reconstruct the incident. The guarantee of F-11 is
therefore conditional on the record being durable: a node that reported
`fleetWriteError` and restarted is quarantined by the operator under the
D-15 incident procedure. This residual is stated, not hidden.

### 10.5 Procedure and rollback

Rolling path, isolated network, membership frozen:

1. Issue and inspect a certificate per node.
2. Restart each node to `permissive`, one at a time, non-leaders first,
   re-evaluating who leads before each restart. After each, the node is in
   the membership, has caught up, and each of its edges is in the expected
   state: legacy connectivity toward nodes not yet restarted, mutual TLS in
   both directions toward those already restarted. "Caught up" has two
   branches. If the leader exposes the `raft` status block: the restarted
   node has applied a committed position sampled from the leader before
   the restart. If the leader is a pre-ODB-RAFT-11 binary, which exposes
   no such position (the first restarts of an all-old fleet): on the
   restarted node, under an unchanged leader ID and membership log ID, the
   cluster commit position it reports has advanced since its first status
   read after the restart (a new leader report, not cached state; the
   procedure's write load supplies the entries), it has applied through
   that position, and the position advances again afterwards. A leader
   change, a new term or a restart of the sampled process restarts the
   wait.
3. After the last restart, and before any `strict`: every edge is mutual
   TLS in both directions on every node.
4. Restart each node to `strict`, one at a time under the same catch-up
   rule, with no feature switch changed.
5. Wait for `enforced: true` and `fleetState: confirmed` on every node.
6. Feature enablement is a later, separate restart (§11.3).

Rollback before any latch exists: first restart every `strict` node to
`permissive`, which disarms confirmation while keeping TLS (a phase-2 peer
could otherwise latch during the rollback); only then go to `off`.

After any latch: no live rollback. The stopped-cluster procedure, on owner
decision only: stop every node, delete the enforcement latches, restart in
`permissive` on an isolated network. `peer-identity.json` is kept. Snapshot
evidence loses its binding automatically (§11.1).

### 10.6 Startup classification (D-21)

File presence alone cannot detect a partial restore: an old voter has no
identity file, an upgraded permissive voter no latch, a never-compacted
voter no snapshot. The directory is classified before any mutation and
decided per class; existing store validation runs unchanged underneath.

| Directory at start | `off` | `permissive` | `strict` |
|---|---|---|---|
| Empty | As today | Write identity durably, proceed | Write identity, then the latch (fresh path); unbound until durable |
| Identity only | Start; identity kept | Proceed | As fresh: write the latch; unbound until durable |
| Identity and latch, no Raft state | Refuse | Refuse | Proceed as an enforcing empty node |
| Raft state, no identity, no latch (legacy voter, or an old backup) | As today; nothing written | **Legacy adoption**: write identity from settings, proceed | Refuse, unless `immediate` (coordinated start), which adopts and latches |
| Raft state and identity | Start; identity kept and checked | Proceed | Phase 2 (confirmed), or `immediate` |
| Raft state, identity and latch | Refuse | Refuse | Enforcing |
| Latch without identity; identity or latch that fails strict decoding, is oversized or is not a regular file; identity or latch naming another cluster or node | Refuse | Refuse | Refuse |

- "Checked" in `off`: the node ID must match; the cluster name must match
  if it is set.
- Stale temp files of the identity or latch are removed after
  classification succeeded.
- `peer-identity.json` is installed durably by its first writer, in lot
  11c, before anything else is written; classification never runs after a
  write of its own.
- Legacy adoption is where an operator vouches for a directory: the node
  cannot tell an existing voter from a restored backup. The runbook says
  who may do it (OQ-12).
- Refusals name the file and the explicit recovery step.

## 11. Lifting snapshot D-10

### 11.1 D-5 — Snapshots

```
production_permitted() = peer_auth_enforced()          (runtime, monotonic)
fixture_permitted()    = fixture_build && OPENDB_TEST_RAFT_SNAPSHOTS == on
build_armed            = OPENDB_RAFT_SNAPSHOTS == on   (kept separately)
```

- *The arm survives a pending start.* In the merged code the arm is
  discarded at construction when the permission is false, and an openraft
  policy cannot be changed afterwards. `SnapshotConfig` therefore carries
  `build_armed` independently, and an armed node is built with
  `LogsSinceLast(N)` and its byte threshold whether or not it is permitted
  yet.
- *Production path.* Receive and capability `1` need
  `production_permitted()` and a `Tls` stream. New builds and sends need
  that, snapshot D-9, and `peer_fleet_enforced()`. Pending log and byte
  work is reconstructed and the forwarder woken when the **last** of these
  prerequisites turns true, including a fleet resumption.
- *Fixture path.* Separate, as today: plaintext probes, no fleet test. It
  never reads or writes production evidence, so existing `off`-mode
  fixture suites keep running.
- Recovery, the force path, `get_current_snapshot`, a token-admitted
  install and a covered purge stay independent (Rule S-8). No latch is read
  or migrated in a storage callback.
- A permitted node answers capability `0` on a stream that could not carry
  a snapshot to it. `snapshotTestMode` is derived from fixture use only.

**Evidence binding.** `snapshot-cluster-version.json` records which voters
answered `1`, not how. The record gains
`confirmation_provenance: {kind: "peer-mtls", enforcement_epoch}`; unknown
kinds are refused.

- In a shipping build a record counts only if its `enforcement_epoch`
  equals the current latch's. A fixture record and one that survived a
  stopped reset have no matching epoch. A full backup restores both files
  with matching epochs, so the epoch does not detect a paired restore: the
  runbook requires both records to be invalidated and the node requalified
  before an ambiguously restored directory is readmitted (OQ-12).
- A record that does not count takes the **initial** path: confirmed
  voters are cleared, revocations are kept apart until fresh positives
  clear them (the merged decoder requires revoked voters to be confirmed
  ones), and every remote voter must answer `1` on an authorized stream in
  the current membership, even if the voter set is unchanged.
- Self confirms by local receive eligibility (`production_permitted()`),
  only while it is a voter. Every remote confirmation comes from an
  authorized stream to the expected node.
- Old strict readers reject the extended shape. That is acceptable: an old
  binary cannot join an enforcing cluster.

A received `0` suppresses decisions where it was observed and cancels no
queued purge; downgrade is forbidden operationally and reported (§10.4).

### 11.2 D-6 and D-18 — Forwarding

**Layering.** `Hello` / `HelloAck` are kept, with mTLS underneath. Lot 11i
moves the transport into every build and leaves only the plaintext,
claim-trusting authenticator behind `test-forward-auth`. The ingress is
TLS-only in a shipping build. `Hello` still carries the unit-protocol
version and anchors the leader-side budget. Addresses come from the current
membership plus the forward port, with the explicit map taking precedence.

**Clock contract.** The forwarding note requires a conservative lower bound
`r` on the leader-to-follower monotonic clock-rate ratio before production
use; the merged code assumes 1. With a bound: the follower measures both
remaining budgets after receiving `HelloAck`, scales once by `r` rounding
down, and rejects a zero result; the leader anchors at the instant before
it wrote `HelloAck`, clamps locally and keeps `S' <= D'`; the origin's own
timeout stays independent. A suspend must be detected before the next
handoff. A number alone is not evidence: the bound must hold on each
supported platform, shown before enablement, and production forwarding is
refused where it cannot be maintained (OQ-11, `UNVERIFIED-8`).

What the deadline does and does not promise, corrected from r2: the merged
submit path checks the deadline before polling the enqueue and, once the
enqueue succeeded, the proposal belongs to Raft. A unit enqueued in time can
be applied after `D`. The contract is therefore: no new submission poll
after `S'`; cooperative cancellation before the handoff; an unresolved
commit answers 08007 at `D`; the effect then happens at most once and is
never replayed.

**Gating.** A follower forwards, and a leader serves a unit, only while
`peer_fleet_enforced()` holds on that node, re-checked before dispatch.

### 11.3 Enablement (D-19)

The node refuses both switches before bind, so positive tests of a
shipping binary cannot precede the gate edit. The order is:

- Through lots 11h and 11i, **public startup stays closed**: a shipping
  build still refuses `OPENDB_RAFT_SNAPSHOTS=on` and
  `OPENDB_FORWARD_WRITES=on`. The production code paths are exercised by
  release-profile internal tests with real TLS, plus negative tests of the
  actual binary.
- The change that makes a switch acceptable is the last edit, in a
  **candidate PR** (lot 11k). The positive and negative executable
  matrices, the joint test and the isolated lab run on that candidate, with
  its artifact identity recorded, and are run again after its last change.
  Merge is blocked until they pass. There is no fixture bypass and no later
  untested flip.
- Snapshots may be enabled alone if the forwarding clock contract is not
  met: OQ-13 decided yes by the owner (2026-12-19, §18); the two switches
  are independent in the code.

In a shipping build after lot 11k (OQ-13 decided yes: the forwarding rows
stay refused until the forwarding candidate):

| Capability | `off` / `permissive` | `strict`, not enforcing | Enforcing | Fleet confirmed |
|---|---|---|---|---|
| `OPENDB_RAFT_SNAPSHOTS=on` at startup | refused | accepted (armed) | accepted | accepted |
| Snapshot receive on a `Tls` stream, capability `1` | never | not yet | yes | yes |
| Snapshot build and send | never | never | never | once snapshot D-9 finalizes with bound evidence |
| `OPENDB_FORWARD_WRITES=on` at startup | refused | accepted | accepted | accepted |
| Forwarding | never | never | never | yes |
| Fixture switches | refused | refused | refused | refused |

The supported roll arms no feature before §10.5 step 5. Starting armed and
pending is accepted and tested, as a negative and pending case.

## 12. Rotation, deployment and the operator

### 12.1 D-9 — Rotation and the end of trust (lifetime and revocation decided by the owner, 2026-12-19)

**Decision.** Leaves are valid at most 90 days. There is no CRL. A
credential is revoked by rotating the CA.

**One atomic source.** The three files live in one directory reached
through a single pointer (a symlink that is replaced atomically, which is
what a Kubernetes Secret volume and the stager provide). A reload resolves
the pointer once, reads all three files from that resolved directory with
the existing bounded, owner-checked readers, and resolves again; if the
target changed, the attempt is discarded. Replacing three paths by
independent renames is not supported: it can yield a mix of two generations
that each validate. Polling and `SIGHUP` are serialized; contents are
compared, not only metadata; both configurations and the generation number
are published together; a completion older than the newest is discarded.

**Time is evaluated independently of files.** On every tick, whether or not
polling is enabled and whether or not any file changed, the node
re-evaluates the validity of its leaf, intermediates and anchors and
rebuilds its configurations: an expired anchor leaves the trust set, an
anchor that became valid enters it, an expired local leaf is no longer
offered. If every anchor has expired there is no usable path and
connections fail; the last valid configuration is not retained.

**What the cutoff measures.** The guarantee is about the **last admission
of new work under the old trust** on a node. Work already submitted to the
core (an admitted install, an enqueued proposal) completes and is outside
it. Two mechanisms make that point enforceable. A stream on a superseded
generation is admitted no new work. And a certificate check at the
handshake says nothing about later use: the stream record (T-10) keeps the
earliest `notAfter` of the presented chain and of the local leaf, and each
admission of work on the stream (a frame, a snapshot chunk, a forwarded
unit) is refused once the verifier's clock passes it, compared directly
as webpki does at the handshake, with no allowance added. The supported
skew (60 s) is not a grace period: it is only the uncertainty of the bound
in real time, counted once.

**The bound.** With no CRL, a leaked key is cut off:

- by CA rotation, per node, counted from that node's **observed adoption**
  of the bundle without the old CA: at most the admission deadline plus the
  longest configured serving limit (transfer timeout, write deadline,
  exchange budget). `/status` reports it as `trustCutoffBoundSecs`. The
  time before adoption is not bounded by the node: distribution is
  external, and with polling disabled a valid replacement can wait for a
  signal indefinitely without any failure. The field is therefore `null`
  (unknown) while polling is disabled or the last reload attempt failed;
  otherwise the reload period is added. For the fleet, the cutoff exists
  only once every member shows the expected bundle fingerprint;
- otherwise at the earliest expiry in the chain, at most 90 days away for
  the leaf: in real time, no later than that instant plus 60 s on a
  verifier within the supported skew.

A reload failure is an alarm, and a rotation step is not finished until
`/status` on **every** node shows the expected fingerprints. A lifetime
limits one leaf, not a key that is reused across renewals, so the documentation requires a new key at each renewal.
Issuers should backdate `notBefore` by the supported skew and renew at two
thirds of the lifetime.

CA rotation is three reloads: add the new CA everywhere; reissue every
leaf; remove the old CA.

Expiry states for the leaf, each intermediate and each anchor: `ok`;
`expiring` under one fifth of the validity remaining; `expired`;
`not-yet-valid`.

### 12.2 D-13 — Kubernetes and the operator

**Decision.** Certificates reach a pod as files; the operator issues
nothing, gains no Secret permission, and its view is advisory.

*Isolation.* The base ships a NetworkPolicy restricting the peer and
forward ports to the cluster's own pods. It supplies the D-15 precondition
only where the network plugin enforces policies (`UNVERIFIED-5`), and it
restricts reachability only: keeping observers off the peer network is a
separate operator requirement that no status endpoint can attest.

*Rollout.* `/ready` is true only on the leader, so a `RollingUpdate` waits
indefinitely on a restarted follower. The migration is an `OnDelete`
rollout following §10.5. Its per-pod wait needs values `/status` does not
expose today: lot 11e adds the `raft` block of §13.

*Staging.* A restartable init container from the node image copies each
complete mounted generation into a new directory of the memory-backed
volume, pins the source generation while copying (it re-checks the source
pointer afterwards and discards on change), switches one pointer by atomic
rename, and keeps at most two generations. A startup probe on the stager
holds the node container until the first generation is published; the node
mounts it read-only.

*Per-pod identity.* Production uses per-workload key issuance (for example
the cert-manager CSI driver with an `Issuer` dedicated to the cluster),
whose policy binds each pod to its own identity. The base alternative, one
Secret with a pair per ordinal mounted only in the stager, is a shared
compromise domain and is documented as such.

*Operator.* First (lot 11d) the status reader becomes a bounded, additive
envelope: headers and body are capped while reading, unknown and nested
additive fields are ignored, required-field and type failures are reported.
Then (lot 11j) the advisory condition `PeerTransportSecure`:

- the expected membership is the one reported, with the same membership
  log ID, by a majority of the pods including the leader; the replica count
  of the CRD is not a membership;
- `True` requires, for every expected voter and learner: a distinct node
  ID, the same cluster name, `enforced: true`, `fleetState: confirmed`,
  fresh evidence in both directions toward every other member, and usable
  material. A fleet that is all-permissive with working TLS is not `True`;
- `Unknown` on incomplete, stale, duplicate or contradictory views,
  including zero pods;
- `False` with a reason otherwise.

### 12.3 Plain hosts, issuance and inspection

On a plain host: one directory per generation and a symlink switched by
rename; the key owned by the service user with mode `0600` or `0400`.

The README carries the `openssl` commands: an EC P-256 CA with the profile
of §6.3; per node a new EC P-256 key and a certificate with
`subjectAltName = URI:opendb://<cluster>/node/<id>`,
`extendedKeyUsage = serverAuth, clientAuth`, `keyUsage = digitalSignature`
and at most 90 days. Inspection is `opendb-node --peer-tls-check`. Fixture
generation and the lab's pinned `openssl` image are owned by lots 11a and
11j (`UNVERIFIED-6`).

## 13. Observability (D-14)

`/status` gains two blocks; `/ready` and `/live` are unchanged.

```
raft: { leaderId, clusterCommittedIndex, localCommittedIndex, lastAppliedIndex,
        membershipLogId, voters, learners }
peerTls: {
  mode, enforced, enforcementEpoch, enforcedAtUnixMs,
  enforcementBlockedReason: null | "mode-not-strict" | "unknown-membership"
      | "awaiting-peer-confirmation" | "cutover-in-progress" | "latch-error",
  enforcementBlockedBy: [nodeId], latchError,
  fleetState: "unconfirmed" | "confirmed" | "reconfirming" | "suspended",
  fleetPendingMembers: [nodeId], fleetWriteError,
  regression: { id, by, sinceUnixMs } | null,
  cluster, nodeId, fips: false, materialGeneration, processGeneration,
  trustCutoffBoundSecs,
  certificate: { identity, fingerprintSha256, notBeforeUnixMs, notAfterUnixMs, state } | null,
  intermediates: [{ fingerprintSha256, notAfterUnixMs, state }],
  trustAnchors:  [{ fingerprintSha256, notAfterUnixMs, state, inUse }],
  reload: { lastSuccessUnixMs, lastAttemptUnixMs, lastError, failures },
  admission: { pendingInUse, pendingMax, servingInUse, servingMax, rejected },
  inbound:  { tlsAccepted, plaintextAccepted, plaintextRejected, plaintextQuiesced,
              handshakeFailures, authFailures, deadlineExpired },
  outbound: { tlsConnected, plaintextRetries, handshakeFailures, authFailures },
  peers: [{ nodeId, role, outbound, inbound, outboundAgeMs, inboundAgeMs, peerMode,
            peerEnforced, peerProcessGeneration, binaryVersion, certNotAfterUnixMs, lastError }]
}
```

`peers[].outbound` and `inbound` are each `tls-ok`, `legacy-plaintext`,
`auth-failed`, `unreachable` or `unknown`. Reasons come from a fixed set of
classes, never from peer-supplied text. Counters and events about
unauthenticated senders are keyed by reason class only and rate-limited
globally. Nothing secret is reported.

Events: `peer_tls.material.loaded`, `.reload.failed`, `.certificate.state`,
`.handshake.failed`, `.auth.rejected`, `.plaintext.retry`,
`.plaintext.accepted`, `.plaintext.rejected`, `.cutover.started`,
`.cutover.aborted`, `.enforcement.latched`, `.fleet.confirmed`,
`.fleet.regression` (error level). Perf counters:
`raft.peer_tls.handshake_client`, `.handshake_server`, `.authorize`,
`.reload`.

## 14. Build plan (ODB-RAFT-11a..11k)

Conventions for every lot: one PR; a `BRANCH.md` from
`plan/BRANCH_TEMPLATE.md`; gates `make lint`, `make test`,
`make check-no-python`, `make scope-check` before each commit,
`make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD` and
`make check` before merge; commits through `make commit`, files staged by
name. `make check` runs `test-release-fixture-rejection` but not
`test-test-forward` or `test-release-forward-gates`: any lot that touches a
gate or the fixture runs all three by name. A lot that touches a manifest
runs `make sbom` and `make check-admission`. Every lot keeps T-9.

A gate that does not exist yet certifies nothing: each lot lists the gates
available **to that PR**. Validation functions take the time as a
parameter, so committed long-lived fixture certificates cover the negative
cases.

| Lot | Needs | Content | Gate available in that PR |
|---|---|---|---|
| 11a | Owner decisions on identity, parser, lifetime (given) | Parser admission; then identity, profile and verifiers | Unit and loopback-handshake tests |
| 11b | OQ-4 (link and payload envelope) | Framing, flush, exchange budget, admission; plaintext only | Existing suites plus the large-entry gate |
| 11c | OQ-3, OQ-4, OQ-9, OQ-12a (legacy adoption) | TLS listener and dialer, `permissive`, identity file, startup classification for `off` and `permissive`, measurement target | In-process and old-binary interop; measurements |
| 11d | — | Operator status envelope | Contract test against the node's real body |
| 11e | — | Reload, time tick, `PeerHello`, status blocks | In-process tests; internal authenticated transfer test |
| 11f | OQ-12a (restore procedure) | Latch file and the `strict` rows of §10.6, through an internal harness; `strict` startup stays refused | Disk-image and crash tests |
| 11g | OQ-12a (restore procedure); OQ-12b limits its claims | Cutover barrier; then fleet state; lifts the `strict` refusal | Race suite; in-process migration |
| 11h | — | Snapshot production path; startup stays closed | Release-profile internal tests; negative binary tests |
| 11i | OQ-11 | Forwarding production path and clock contract; startup stays closed | Same, plus clock tests |
| 11j | — (OQ-12b limits its claims) | Manifests, stager, NetworkPolicy, operator condition, lab infrastructure and `make` target | Operator tests; lab run with features off |
| 11k | OQ-13; OQ-11 if forwarding is enabled | Enablement candidate | Executable matrices, joint test, lab on the candidate |

Order: 11a, 11b, 11c; 11d before 11e; 11e, 11f, 11g; then 11h, 11i and
11j, none of which needs another (11j runs with features off); 11k.

### 11a — Parser admission, identity and profile

- **Files.** `peer_tls.rs`, `lib.rs`, the consensus manifest, the lock
  file and the SBOM (exceptions), fixtures and their recorded `openssl`
  commands.
- **Acceptance.** First commit: `x509-parser` version, full tree and each
  license recorded; `make check-admission` passes; the crate covers every
  field of §6.3. Then: canonical forms accepted; leading zero, overflow,
  scheme case, escapes, port, wrong prefix, prefix without the setting,
  invalid label, duplicate and malformed second identity refused. Chains:
  a direct root, an intermediate without extended key usage (accepted), a
  role-restricted intermediate, a CA with a URI name constraint (refused,
  as a negative test). Leaves: server-only, client-only and no extended key
  usage refused; over 90 days refused; key consistency shown positively
  (`keys_match()`; an unknown result is a refusal); local material
  suitable in both roles. A
  loopback mutual handshake with TLS 1.3 and ALPN asserted on both ends;
  missing or wrong ALPN, TLS 1.2 only, no client certificate and a forged
  CertificateVerify refused; the rejecting side dispatches nothing.
  Resumption, tickets and early data shown disabled. Malformed input never
  panics. Only the refusal classes reachable here are asserted.

### 11b — Framing, budget and admission (no TLS)

- **Files.** `raft.rs`, `peer_tls.rs`. Forward framing is left to 11i.
- **Acceptance.** A short-writing buffered stream delivers request and
  reply only because of the flush; a failed flush and a stalled response
  end inside the budget as `RPCError::Network`, and the next RPC succeeds.
  The large-entry gate of §8.4 at the envelope with default options,
  including batch measurement, and the stall limit. The fixed
  serving and byte limits, with retained frames counted through dispatch.
  Idle before the first byte, partial header, saturation and cancellation:
  permits released, high-water marks asserted, recovery after load.
  Byte-identical frames against `main`.

### 11c — TLS listener and dialer, `permissive`

- **Files.** `raft.rs`, `peer_tls.rs`, `root_range.rs`,
  `crates/opendb-node/src/{config,main}.rs`, the moved loader modules, the
  measurement target and its `Makefile` exception, the old-binary harness.
- **Acceptance.** Three `permissive` nodes replicate and elect over TLS
  with no plaintext. Mixed clusters including real pre-ODB-RAFT-11
  binaries, restarted one at a time both ways, and a rollback to `off`:
  bounded failover, majority progress, no conflicting committed entry,
  every acknowledged write preserved. The retry rule of §8.3 case by case:
  zero-byte close (one retry), partial record, alert, timeout, refused
  certificate, wrong cluster, wrong node (no retry); a full pending pool on
  a TLS peer; a late retry invalidated by a success. The large-entry gate
  over TLS. T-4 mismatches closed
  before any vote observation; a legitimate higher vote accepted. Each row
  of §9 for Raft sites, with recovery checked after each. TLS snapshot
  transfer is exercised through an internal test with the fixture
  permission, since production snapshots are still disabled. Identity file:
  first-writer durability and the `off` / `permissive` rows of §10.6,
  including legacy adoption and a mismatch. `--peer-tls-check`. The
  conversion audit of §9. Measurements for OQ-4.

The measurement target fixes workload, build profile, topology, sample
size, repeated baselines, CPU allowance and injected delay; it reports
handshake cost, commit latency p50/p99 against plaintext, heartbeat tail,
handshake failures and throughput. Failover is measured separately from
the steady-state soak, using full leader IDs.

### 11d — Operator status envelope

- **Files.** `crates/opendb-operator/src/{recovery,main}.rs`, a harness
  that serializes the node's real `/status`.
- **Acceptance.** Old and new node bodies, missing blocks, nested additive
  fields and mixed versions decode; required-field and type failures are
  reported; oversized headers or body are refused while reading.

### 11e — Reload, time tick, PeerHello and status

- **Files.** `peer_tls.rs`, `raft.rs`,
  `crates/opendb-node/src/{main,health,config}.rs`.
- **Acceptance.** Same-key renewal; a mismatched pair, an empty bundle and
  a leaf for another node refused with the old generation serving; a
  pointer swap during the read and during the stager's copy discarded;
  independent renames producing a valid mix detected or documented as
  unsupported, per §12.1. An unchanged bundle crossing expiry, a future
  anchor becoming valid, a failed replacement, recovery while isolated
  after every leaf expired. A node with polling disabled and a replacement
  waiting reports an unknown cutoff. Expiry on a live stream: with an
  accurate verifier and with one 50 s slow, a remote leaf expires at T
  during an active transfer with no local material change; a chunk at
  T + 70 s is refused by both, and an install admitted before the cutoff
  still finishes; the same with an intermediate expiring first. CA removal
  during an authenticated transfer
  (internal test): the admitted install completes, no new work on the old
  generation. `PeerHello` both directions, process and material
  generations, late results, a plaintext `PeerHello` closed. Status blocks
  asserted field by field.

### 11f — Latch file and strict startup classification

- **Files.** `peer_tls.rs`, `root_range.rs`, an internal harness.
- **Acceptance.** Both disk images (entry present, entry absent) at every
  boundary of the latch write, of the identity write and of directory
  creation. Every row and column of §10.6, each with no mutation on
  refusal. Fresh and `immediate` never bind without a durable latch.

### 11g — Live cutover and fleet state

- **Files.** `peer_tls.rs`, `raft.rs`, `root_range.rs`, `health.rs`,
  `crates/opendb-node/src/{config,main}.rs`.
- **Acceptance, barrier.** With a full core queue; paused after the last
  check; with a blocked write or flush; with a reply fully read and paused
  before classification or return; on the dummy append and both normal
  request paths: after publication there is no plaintext snapshot, vote
  observation, new core submission, accepted reply, D-3 change, capability
  credit or outbound plaintext. Quiescence not reached: features stay off,
  admission reopens, retry. A completed admission followed by a lost
  acknowledgment still installs and purges.
- **Acceptance, evidence and fleet.** Mixed generations, asymmetric
  failure, an old probe completing during the sync, a missing joint member
  (blocks) and complete joint coverage (latches), a concurrent reload, an
  unavailable voter; evidence revalidated immediately before the rename,
  and fleet publication withheld if anything changed during the sync.
  Fleet: false then silence then restart stays suspended; stale false and
  true ordering; acknowledgment required to resume; a pending removal that
  reverts to the same log ID, and a skipped configuration with the same
  IDs, each stay unconfirmed across a restart and at both forwarding ends;
  removal of self and an empty view; a clean outage changes nothing; a
  failed downgrade write reports `fleetWriteError`, tested apart from a
  synced suspension; the epoch unchanged by fleet rewrites.
- **Acceptance, procedure.** §10.5 in-process with bounded failover,
  majority progress and every acknowledged write preserved; failed startup
  mutates nothing; rollback before any latch in the stated order; the
  stopped-cluster drill; `immediate` and its quorum-loss case. Candidate
  admission (D-22) in-process: both halves, a failing reverse path blocks
  `add_learner`, candidate evidence grants no fleet authority.

### 11h — Snapshot production path

- **Files.** `raft.rs`, `root_range.rs`, `config.rs`, `main.rs`,
  `health.rs`, the snapshot spec revision note and runbook, the test
  runner.
- **Acceptance.** Release-profile internal tests with real TLS: an armed
  node started before its latch takes a log-count snapshot after
  activation, with thresholds crossed before and twice after and byte
  triggers disabled, and again after restart; activation when fleet
  confirmation is the last prerequisite; a fleet suspension pauses new
  builds and its resumption reconstructs work. Evidence: a legacy record
  and a fixture record take the initial path; a stopped reset followed by
  re-cutover with the same membership log ID and one silent voter does not
  finalize; revocations preserved; unknown provenance refused; self
  confirmation only as a voter. Explicit `0` against silence; a joint
  change; a failed transfer; rotation mid-install; an installed-snapshot
  restart. An empty joiner under a new ID after the leader purged, with
  the leader outside the joiner's bootstrap set, through install, purge
  and promotion. Assertions on actual compaction and core progress. The fixture
  suite in `off` mode unchanged. The shipping binary still refuses the
  switch.

### 11i — Forwarding production path

- **Files.** `forward.rs`, `lib.rs`, `not_leader_retry.rs`, `root_range.rs`,
  `crates/opendb-node/src/{database,config,main,health}.rs`, the forwarding
  note.
- **Acceptance.** Clock tests separate from transport: skewed virtual
  clocks, slow transit, a suspend between `HelloAck` and enqueue; no
  submission poll after `S'`; cancellation before handoff; 08007 at `D` on
  an unresolved commit, then exactly one effect and no replay. Transport:
  suspend checked through the final poll; `Hello` naming another node,
  foreign origin, non-member, a member removed
  or a leadership change between `Hello` and dispatch, plaintext; 0A000;
  `NotSent` before the write; flush counted as write. The forwarding
  note's list over TLS. Forward measurements repeated. Fixture tests
  unchanged. The shipping binary still refuses the switch.

### 11j — Deployment, operator condition, lab infrastructure

- **Files.** `deploy/k8s/base/*`, `deploy/k8s/README.md`,
  `tools/check-manifests.ts`, the lab tool and its `Makefile` target
  (exception), `crates/opendb-operator/src/{crd,main,recovery}.rs`.
- **Acceptance.** Operator condition for each reason, including an
  all-permissive fleet (not `True`), zero pods, duplicate IDs and
  contradictory memberships. Stager under the real UID: first publication
  gates node start, failed rotation, retention of two generations. The lab
  runs the **shipping image and base stager** on an isolated kubeconfig
  under the fleet rule, with features off: nonleader-first `OnDelete`
  migration, **starting from an all-old fleet** so that the first two
  replacements use the legacy-leader branch of §10.5, to fleet
  confirmation under write load; leader replacement;
  full CA overlap rotation with no pod restart, a pod with another
  cluster's certificate refused. The lab target is distinct from
  `make smoke-k3s` and from the destructive drill.
- **Scope of the lab (r2 review, N2).** Deleting a volume and restarting a
  base ordinal runs genesis, which is exactly what D-20 forbids, and no
  shipping control path performs remove, add-learner or promote (fact 9).
  The real-image lab therefore covers a **retained-state lagging follower
  that needs a snapshot**. Remove and rejoin are tested in-process (11g,
  11h). These are not the same test, and the operational claim waits for
  OQ-12.

### 11k — Enablement candidate

- **Files.** `config.rs`, `main.rs` (the gate edits), the joint test, the
  runbooks.
- **Acceptance.** On the candidate: positive and negative executable
  matrices of the real release binary; the forwarding note §4 SQL/pgwire
  matrix over the production TLS path (review P1-5, recorded from lot 11i);
  one joint in-process test with both
  features armed through migration, leader change, learner promotion,
  reload and a fleet regression, asserting actual compaction, successful
  forwarding and ambiguous-outcome handling; the three named `make`
  targets; the measurement target; the isolated lab with snapshots on:
  the leader is shown to have purged past a retained-state follower's
  prefix, the transfer runs over TLS, the install succeeds and the
  follower applies through a sampled commit, volume and ID preserved;
  empirical Kubernetes lab evidence for the OQ-11 clock rate premise
  (`r = 0.999`) and Linux `CLOCK_BOOTTIME - CLOCK_MONOTONIC` suspend
  detection (`UNVERIFIED-8`) before enabling forwarding.
  Artifact identity recorded; everything re-run after the final change.
  OQ-13 allows snapshots alone (decided 2026-12-19, §18): that candidate
  carries positive snapshot and negative forwarding matrices, and the joint
  test moves to the forwarding candidate.

## 15. Failure modes and risks

| ID | Failure | Behavior | Recovery |
|---|---|---|---|
| F-1 | Every leaf, or every anchor, expires | Material withdrawn; quorum lost; nodes keep running and reloading | Install new files |
| F-2 | A node's leaf is refused by its TLS-speaking peers | No plaintext retry toward them; it may still reach peers that do not speak TLS. In phase 2 it blocks every other node's latch | Reissue; stop the roll |
| F-3 | Bundles updated on some nodes only | Handshakes fail between uncovered nodes | Fingerprint evidence on every node before each step |
| F-4 | A node started with `off`, an old binary or a restored directory after a latch exists | Enforcing peers refuse it. It is not prevented from starting | Operational fencing; verify before re-admission |
| F-5 | A member is down for good during phase 2 | Others stay in phase 2 | The migration halts; governed removal is not available in v1 (OQ-12) |
| F-6 | Clock outside the supported skew | Partitioned; or, on the verifier, acceptance of an expired leaf extended by the error | Fix the clock |
| F-7 | Reload reads across a pointer swap | Attempt discarded | Next tick |
| F-8 | Latch write fails | Fresh and immediate: no bind. Confirmed, before rename: phase 2. After rename: plaintext closed, nothing published; a power loss may leave no latch, and the node then confirms again | Fix the disk |
| F-9 | Two clusters share a CA and a name | Indistinguishable to the transport | Operator error |
| F-10 | Flood on the peer port | Bounded memory and tasks; handshakes may be dropped, elections may follow | Network policy |
| F-11 | A member reports `enforced: false` after confirmation | Suspension, features off until evidence and acknowledgment; durable only if its write succeeded (§10.4) | D-15 incident procedure; quarantine after `fleetWriteError` and a restart |
| F-12 | `immediate` while a peer was not ready | That peer is cut off; quorum can be lost | Documented cost of the override |
| F-13 | A reload keeps failing on one node | It keeps the old bundle and reports the cutoff as unknown | Alarm; rotation step not complete |

| Risk | Treatment |
|---|---|
| R-1 / R-2 Latency, elections under load | Measured in 11c under OQ-4; a miss blocks release |
| R-4 Permissive mistaken for secure | T-8, status fields, operator condition |
| R-5 A plaintext effect escapes quiescence | T-10 means it leaks no D-10 capability; the 11g barrier suite covers the rest |
| R-6 Custom verifier | Only the name step is replaced; negative tests and a security review of 11a |
| R-8 Kubernetes staging and NetworkPolicy unverified | 11j's lab |
| R-9 Ten lots before enablement | Fewer, larger lots were judged ungateable in review |
| R-10 Wiped voter under genesis settings | Pre-existing (fact 9); not detected here; forbidden by the runbook; closed only by the work behind OQ-12 |
| R-11 Envelope too optimistic | Below 100 Mbit/s between peers, near-limit entries cannot replicate; documented as the supported envelope; 11b measures it |

## 16. Verification index

Verified by reading the repository at `a6113b1`: the listener, client and
frame helpers, with no flush and no deadline; the live process-wide
permission read at binary dispatch and before install admission; the
snapshot configuration, arm and latch code, and self-confirmation only as
a voter; the three capability call sites; the 15 MiB command and 16 MiB
frame limits; `submit_expect` checking the deadline before polling the
enqueue; the forward ingress; forwarding note §3.8; `/ready` leader-only;
the operator decoder; no caller of the membership wrappers in node,
operator or lab code, and `add_learner` holding ID and address before
openraft; `/status` exposing no commit or applied position; the `make`
targets of §14.

Verified by reading the pinned library sources:

- Licenses: rustls `Apache-2.0 OR ISC OR MIT`; rustls-webpki `ISC`;
  tokio-rustls and rustls-pki-types `MIT OR Apache-2.0`; ring
  `Apache-2.0 AND ISC`.
- webpki: `valid_uri_names()` filters failures; role usages are
  required-if-present and validated for each certificate of the path; URI
  name constraints fail closed; anchors are not validated; validity is not
  public.
- rustls: `builder_with_protocol_versions` uses the process default
  provider; `verify_server_cert_signed_by_trust_anchor` omits name and
  revocation checks; `keys_match()` can answer unknown.
- tokio-rustls: a write may not reach the socket without a flush.
- openraft: `Raft::vote` and `Raft::append_entries` await
  `call_core_oneshot`; metrics carry effective and committed membership,
  and cluster commit, local commit and applied positions; `soft_ttl()` is
  three quarters of the option; replication backoff starts above rank 20;
  the snapshot transmitter backs off on `Unreachable`; `add_learner`
  submits the change before any optional wait.

Taken from the reviews' citations and not re-read line by line: the rank
weights (100 and 2); the election path; the snapshot step default
(150 ms); the TLS 1.3 ordering that lets a client write before the server
processes its certificate; the tokio-rustls error distinctions for a
handshake EOF; the SBOM tooling; every external documentation page of §4.

Not verified; assigned to a lot:

- **UNVERIFIED-3 (11c).** Handshake and authorization cost.
- **UNVERIFIED-5 (11j).** Native sidecar and startup-probe behavior in the
  lab's k3s; Secret propagation through the stager; issuer policy;
  NetworkPolicy enforcement by the lab's network plugin.
- **UNVERIFIED-6 (11a, 11j).** The pinned image that supplies `openssl`.
- **UNVERIFIED-7 (11a).** The `x509-parser` version, tree, licenses and
  field coverage.
- **UNVERIFIED-8 (11k).** Empirical Kubernetes lab evidence on Linux
  x86_64 (the only platform the 11k-2 gate accepts under Q6 option A;
  Linux arm64 forwarding stays refused fail-closed until this evidence
  exists) confirming the OQ-11 monotonic clock rate premise
  (`r = 0.999`) and `CLOCK_BOOTTIME - CLOCK_MONOTONIC` suspend detection
  behavior before enabling forwarding (the detector, rate constant,
  non-Linux fail-closed gate, and unit/injection tests land in 11i).
- **UNVERIFIED-9 (11b).** That `B_min` and the size-aware budget keep
  near-limit entries replicating with default openraft timers.

Nothing in this document has been run: no build, test, measurement or lab
result stands behind any statement above.

## 17. Decisions

Decided by the owner on 2026-12-19:

| Was | Decision |
|---|---|
| OQ-2, OQ-7 | One certificate per node; no wildcard, no cluster-wide certificate; the canonical identity or an exact configured pod-name prefix (D-2) |
| OQ-8 | `x509-parser` is admitted; its tree and licenses are reviewed in lot 11a before it is added (D-17) |
| OQ-5 | Leaves at most 90 days; no CRL; revocation by CA rotation (D-9) |
| OQ-10 | Rolling migration with an isolated peer network during the plaintext phases; a stopped-cluster rollback only on an owner decision (D-15) |

Author's recommendations:

| ID | Decision |
|---|---|
| D-1 | Operator-provided files, one directory, a CA per cluster, no signer in the node |
| D-3 | No hostname verification |
| D-4 | Mutual authentication and sender consistency on every channel |
| D-5 | Snapshot gate: separate arm, runtime permission, evidence bound to the enforcement epoch |
| D-6 | Forwarding layered on mTLS, `Hello` kept |
| D-7 | Three modes; one plaintext retry only on a zero-byte close |
| D-8 | Enforcement latch: bidirectional evidence, quiescence before publication, rename as the irreversible point; fleet confirmation bound to membership continuity |
| D-10 | Transport failures are network errors (not snapshot D-10) |
| D-11 | rustls, explicit `ring`, TLS 1.3 only |
| D-12 | One connection per call; size-aware exchange budget |
| D-13 | Files from a volume, `OnDelete` rollout, advisory operator condition |
| D-14 | `raft` and `peerTls` status blocks |
| D-16 | Membership frozen during migration; preconditions for `immediate` |
| D-18 | Forwarding clock contract; submission and outcome deadlines stated separately |
| D-19 | Enablement only through a candidate PR on which every gate runs |
| D-20 | No node ID reuse in v1 |
| D-21 | Startup classification matrix |
| D-22 | Candidate evidence before learner admission, by reverse probe to the caller's advertised address |

## 18. Open questions for the owner

- **OQ-1 Signing helper.** Defer; document `openssl` (recommended).
  Blocks no lot.
- **OQ-3 Default mode.** Keep `off` with a warning for existing
  directories and require an explicit `OPENDB_PEER_TLS_MODE` on an empty
  Raft-mode directory (recommended). Blocks 11c; the base manifest follows
  by 11j. A release where `off` must be explicit everywhere can wait.
- **OQ-4 Performance gates (DECIDED 2026-12-19, owner).** A supported peer
  link of at least 100 Mbit/s with 15 MiB commands (blocks the close of
  11b); the measurement protocol before 11c collects. Decided thresholds:
  at most +1 ms at p50, +20% at p99, and zero extra elections in a
  10-minute steady-state soak. Repeated in 11i and 11k. Track record:
  `01MATAWEEHHFRQP6VGXT26MWM0` (committed in 11k-0).
- **OQ-6 Mesh attestation.** Reject (recommended). Blocks no lot. Removing
  the unused public constant is a separate compatibility choice.
- **OQ-9 Legacy plaintext targets.** Automatic zero-byte detection
  (recommended, accepted by review under the isolation policy), or also an
  explicit operator list? Blocks 11c.
- **OQ-11 Forwarding clock (DECIDED 2026-12-21, owner).** Supported
  platforms: Linux x86_64 and arm64 (Kubernetes runtime) only. Narrowed
  by the 11k enablement decision Q6 option A (2026-12-22): the
  production forwarding gate accepts Linux x86_64 only and refuses
  Linux arm64 fail-closed until the UNVERIFIED-8 evidence exists; on any
  other platform, production forwarding is refused (fail closed). Rate
  premise: conservative lower bound `r = 0.999` (1000 ppm, 10x typical
  crystal drift) on the leader-to-follower monotonic clock-rate ratio;
  the follower scales both remaining budgets once by `r` after `HelloAck`,
  rounding down, and rejects a zero result (§11.2). Suspend detection on
  Linux compares `CLOCK_BOOTTIME` and `CLOCK_MONOTONIC` via
  `libc::clock_gettime`, advancing `SystemMonotonicClock::suspend_epoch`
  whenever `(BOOTTIME - MONOTONIC)` increases beyond a small tolerance.
  Unit and injection tests land in 11i; empirical Kubernetes lab
  evidence is owned by lot 11k before enablement (`UNVERIFIED-8`). Track
  record: `01MATAWEKTMM4H6DBWEZXE999A` (committed in 11k-0).
- **OQ-12 Adoption authority and membership administration.** Two parts.
  (12a) Who may vouch for a legacy directory and for a restored one, and by
  what procedure. **DECIDED for the first deployments (2026-12-26, owner;
  11k Q7 option A): the owner vouches case by case.** Both records are
  invalidated and the node is requalified only before readmitting an
  ambiguously restored directory (runbook procedure); case-by-case owner
  approval remains applicable to restored or inherited directories.
  Naming a delegate is a future revision; until then
  each case is an owner act. Track record: `01MATAWERMPDYXFGMYASAET0ST` (Q1–Q9
  option A, committed in 11k-0). (12b) No shipping control path removes a
  member, adds a learner or promotes one. **Still open.** Recommended: a
  separate lot after 11k, with the operator kept status-only; until then
  operational claims stop at migration, rotation and snapshot catch-up of
  a retained-state follower. Part 12b blocks no lot of this plan but
  bounds what 11g and 11j may claim.
- **OQ-13 Shipping the two features together (DECIDED 2026-12-19, owner).**
  May snapshots be enabled alone if the forwarding clock contract is not
  met? Yes: snapshots may ship alone with forwarding refused. A
  snapshots-only candidate is therefore allowed. Track record:
  `01MATAW7SVTN836PXYFAVE8HKE` (committed in 11k-0).

## 19. Review r1 disposition

Review of r1 at `460ef03`: 2 P0, 9 P1, 4 P2, all accepted in r2, with one
sub-point declined (an explicit legacy-target list as the default, now
OQ-9). Later reviews re-examined each; §20 and §21 carry their state.

## 20. Review r2 disposition

Review of r2 at `0bea051`. All findings were accepted in r3 after checking
the repository and the pinned sources (§16); P1-N2 was accepted by scoping.

| Finding | Where it is resolved | State after the r3 review |
|---|---|---|
| P0-1 Serialize effects through the handoff | Quiescence before publication (§10.3), T-10, 11g | Closed |
| P0-2 Negative evidence, fleet continuity | §10.4, §10.5, §1 | Residual P1, §21 |
| P1-1 OQ-9 with narrower claims | §8.3, §10.3 | Closed |
| P1-2 Startup matrix | §10.6, D-20; wipe detection excluded (R-10) | Closed |
| P1-3 Bind D-9 proof to enforcement history | §11.1 | Closed |
| P1-4 Recommended chain must verify | §6.3, §6.1, T-2 | Closed |
| P1-5 Atomic source, enforceable cutoff | §12.1 | Partial, §21 |
| P1-7 Budget without blocking legal appends | §8.4, §9, 11b | Closed; units corrected in r4 |
| P1-8 Submission deadline and eventual outcome | §11.2, 11i | Closed |
| P1-9 First OnDelete replacement, executable condition | §10.5, §12.2, §13 | Partial, §21 |
| P1-N1 A build the joint test can run | §11.3, 11k | Closed |
| P1-N2 Supported membership operation for the lab | §2, 11j, OQ-12 | Closed |
| P1-6, P2-1 to P2-4 | 11b, §4, §14, §17, §18 | Closed |

## 21. Review r3 disposition

Review of r3 at `7e20a8e`: no P0, four P1. It closed P0-1, P1-1 to P1-4,
P1-7, P1-8, P1-N1 and P1-N2, and accepted three scope boundaries (R-10,
administration after 11k, the retained-state lab).

| Finding | Verdict | Evidence checked | What changed, where |
|---|---|---|---|
| P0-2 residual: membership continuity | Accepted | openraft metrics expose only current effective and committed views | Predicate compares the whole membership record, known, non-empty, containing self; any observed departure unconfirms, even if the log ID returns; stale rewrites discarded; epoch stable through fleet rewrites; F-11 conditional on a durable record, quarantine otherwise (§10.3, §10.4, 11g) |
| P1-5 What the cutoff measures | Accepted | Deadlines are configurable; neither rustls nor webpki times a running connection | Endpoint is the last admission of new work under old trust; per-stream expiry checked at each admission; bound counted from observed adoption; `null` when polling is off or a reload failed (§12.1, F-13, 11e) |
| P1-9 First rolling restart observable | Accepted | `/status` on `main` has no commit position; openraft separates cluster commit, local commit and applied | Legacy-leader branch of the catch-up rule; `raft` block fields; lab starts from an all-old fleet; same rule in the strict roll (§10.5, §13, 11j) |
| P1-N3 Learner admission cycle | Accepted | `add_learner` holds ID and address before openraft; join start has bootstrap peers only | D-22: candidate evidence by reverse probe to the caller's advertised address, separate from fleet evidence, refreshed until install (§6.2, 11g, 11h) |
| Lot checks | Accepted | `keys_match()` can return unknown; 100 Mbit/s is 11.9 MiB/s | Envelope and `B_min` corrected with headroom and a stall limit (§8.4); acceptance additions in 11a, 11b, 11c, 11g, 11h, 11i, 11k; paired restore (§11.1); F-5 halts |
| Owner questions | Accepted | — | Each OQ names the lot it blocks; OQ-12 split into adoption authority and administration (§14, §18) |

## 22. Review r4 disposition

Review of r4 at `65af19e`: no P0, one residual P1; P0-2, P1-9 and P1-N3
closed.

| Finding | Verdict | What changed, where |
|---|---|---|
| P1-5 Count verifier clock error once | Accepted (webpki compares the instant directly with validity) | Admission compares the verifier's clock with the earliest `notAfter`, no allowance; the 60 s is only real-time uncertainty; generation check and core-work exclusion kept; two-verifier test in 11e (§3, §12.1) |
| P2 and lot checks | Accepted where cheap | OQ-12a / 12b in the lot table; intermediate expiry source and test (§6.3, 11e); regression only after confirmation (§10.4); reverse probes bounded and refreshed (§6.2); catch-up sample reset (§10.5); snapshots-only note (§11.3) |
