# OpenDB on Kubernetes

The base manifests in `base/` run one `OpenDbCluster` with its elected leader
answering password authentication on pgwire. Two Secrets provision the
credentials: no manifest carries a password or a verifier, and
`make check-manifests` refuses one that does.

## Node verifier

| Secret | Key | Content |
| --- | --- | --- |
| `opendb-pgwire-verifiers` | `verifiers.json` | the JSON verifier document the node loads at startup |

The document is derived from passwords, so it is written by the shared
generator and never by hand. One file per cluster is enough: every login a
client may use is a record in it.

```sh
# 1. derive the document from a password read on private stdin (never argv)
printf '[{"user":"opendb","password_b64":"%s"}]' \
  "$(printf '%s' "$OPENDB_PGWIRE_PASSWORD" | base64)" \
  | make pgwire-verifier VERIFIER_OUT="$PWD/tmp/pgwire-runs/verifiers.json"

# 2. publish it as the Secret the StatefulSet mounts
kubectl create secret generic opendb-pgwire-verifiers \
  --namespace opendb-system \
  --from-file=verifiers.json="$PWD/tmp/pgwire-runs/verifiers.json"
```

`make smoke-k3s` performs both steps with a disposable login before it applies
the base manifests.

The node pod must read that file as a `0400` file of its own runtime UID: its
loader refuses any group or other mode bit, and it reads the mode from the open
descriptor. It also refuses a file owned by another user, since an owner keeps
the right to rewrite it, so the pod runs both the `pgwire-verifier` stager and
the `opendb-node` container as the same UID 10001. Kubernetes mounts Secret
volumes `root`-owned, and with `fsGroup` set it widens them to group-read, so
that stager copies the mounted document into a memory-backed volume with
`opendb-node stage files`, a subcommand of the node binary: the node image
carries no shell. The copy is created at `0400`, renamed into place and reopened
through the node's own loader check; a missing, empty or over 1 MiB source is
refused with exit code 3 and the path on stderr. The stager runs as UID 10001
with no privilege escalation, no capabilities and a read-only root filesystem,
so the copy it creates belongs to UID 10001 with no chown. The node then reads
`/run/opendb/pgwire/verifiers.json` through
`OPENDB_PGWIRE_VERIFIER_FILE`. A cluster whose Secret is missing keeps its pods
in `Init:0/1`: the stager fails before the node is ever started, rather than the
node starting and refusing to bind.

That staging rests on one thing this base does not control: the stager can read
the mounted Secret only because `fsGroup: 10001` widens it to group-read. The
non-root staging has not been run on a cluster yet; it is recorded for the
CNPG/k3s lab to reproduce before this base is presented as deployable. A kubelet
that does not widen the mode fails the copy and leaves the pods in `Init:0/1`,
so the failure is closed rather than open, but the deployment stays unavailable
until the staging path is exercised.

## Client password

| Secret | Key | Content |
| --- | --- | --- |
| `opendb-pgwire-client` | `user` | the login name, one of the records in the verifier document |
| `opendb-pgwire-client` | `password` | that login's password |

```sh
# The smoke generates both values inside its own run directory; the second
# --from-file reads the password file it wrote there.
kubectl create secret generic opendb-pgwire-client \
  --namespace opendb-system \
  --from-literal=user=opendb \
  --from-file=password="$PWD/tmp/pgwire-runs/<run>/password"
```

Workloads read both keys as environment values, which is also the contract the
first-party clients use:

```yaml
env:
  - name: OPENDB_PGWIRE_USER
    valueFrom:
      secretKeyRef: { name: opendb-pgwire-client, key: user }
  - name: OPENDB_PGWIRE_PASSWORD
    valueFrom:
      secretKeyRef: { name: opendb-pgwire-client, key: password }
```

`psql` and other libpq clients read the same secret through `PGUSER` and
`PGPASSWORD`.

## Transport encryption

The default is plaintext-allowed, stated plainly: this base configures no TLS
pair, so the node runs its default mode `allow`, admits a plaintext startup
packet (after SCRAM authentication), and carries SQL traffic unencrypted
across the cluster network. SCRAM without TLS channel binding can be relayed
by an on-path attacker. `require` is the recommended production setting, and a
cluster reachable from outside a trusted network should select it as follows.

Provision the pair as a Secret:

```sh
kubectl create secret generic opendb-pgwire-tls \
  --namespace opendb-system \
  --from-file=tls.crt=<leaf-chain.pem> \
  --from-file=tls.key=<key.pem>
```

Then uncomment four blocks in `base/statefulset.yaml`, each marked as belonging
to the TLS stanza: the `pgwire-tls` init container (with its `pgwire-tls-secret`
and `pgwire-tls` mounts), the `pgwire-tls` mount on the `opendb-node`
container, the `pgwire-tls-secret` and `pgwire-tls` volumes, and these three
environment entries on `opendb-node`:

```yaml
            - name: OPENDB_PGWIRE_TLS_MODE
              value: require
            - name: OPENDB_PGWIRE_TLS_CERT
              value: /run/opendb/pgwire-tls/server-cert.pem
            - name: OPENDB_PGWIRE_TLS_KEY
              value: /run/opendb/pgwire-tls/server-key.pem
```

The Secret carries `tls.crt` (the leaf chain, leaf first) and `tls.key` (one
unencrypted PEM block). The staging copies both into a memory-backed volume as
`0400` files owned by UID 10001, the same pattern as the verifier and with the
same reliance on `fsGroup` group-read of the mounted Secret: the key loader
refuses any group or other mode bit and any file another user owns, and a Secret
mounted directly would carry the group widening once `fsGroup` applies. The node
then reads the staged pair and refuses a plaintext startup packet with `28000`
before any password challenge. Delete the pods after uncommenting the stanza
or rotating the pair, as with the verifier Secrets below, so the StatefulSet
recreates them: the pair is loaded once, before the node binds.

## Rotating credentials

Rotate both Secrets together, then recreate the pods:

1. Derive a new verifier document from the new password with the generator
   step above and publish it as `opendb-pgwire-verifiers`.
2. Publish the matching login and password as `opendb-pgwire-client`.
3. Delete the pods so the StatefulSet recreates them staging and loading
   the new pair, and wait until the pods are running and the cluster
   reports Ready:

   ```sh
   kubectl delete pods --namespace opendb-system \
     -l app.kubernetes.io/name=opendb,app.kubernetes.io/instance=opendb
   ```

Pod deletion is the rollout mechanism here, not an optional extra: the
StatefulSet `updateStrategy` is `OnDelete`, so pods update only when they
are deleted and recreated. The init container stages the verifier once
per pod start and the node reads the staged file once, before it binds,
so a pod that is not recreated keeps authenticating with the previous
password while clients present the new one. Changing only one of the two
Secrets leaves the pair mismatched in the same way. `make smoke-k3s`
performs this recreation itself after applying the fresh Secrets it
mints, so a second smoke run authenticates against the credentials that
run just created.

## Cluster field

`OpenDbCluster.spec.pgwireVerifierSecret` names the verifier Secret the base
StatefulSet mounts. It is optional: when it is absent the operator resolves and
reports the default name `opendb-pgwire-verifiers` in its reconcile log, so
existing clusters stay valid without an edit. The operator serves status only;
the StatefulSet in `base/` is the object that carries the volume, so a cluster
that renames the Secret edits both that field and the StatefulSet's
`secretName`.

## Peer TLS (ODB-RAFT-11j)

The base ships the peer-TLS staging infrastructure with the mode defaulting to
`off` (OQ-3): the node ignores the staged material until the operator sets
`OPENDB_PEER_TLS_MODE`. The migration procedure is spec §10.5; enablement of
the snapshot and forwarding switches is a later, separate lot (11k, §11.3).

### Issuance

One certificate per node, at most 90 days (owner decision, §12.1 D-9). The
README carries the `openssl` commands (§12.3): an EC P-256 CA with the profile
of §6.3; per node a new EC P-256 key and a certificate with
`subjectAltName = URI:opendb://<cluster>/node/<id>`,
`extendedKeyUsage = serverAuth, clientAuth`, `keyUsage = digitalSignature`.
Issuers should backdate `notBefore` by the supported skew (60 s) and renew at
two thirds of the lifetime, with a new key at each renewal.

The single Secret `opendb-peer-tls` carries seven **flat keys**: one pair
per ordinal — `opendb-0-tls.crt`/`opendb-0-tls.key`,
`opendb-1-tls.crt`/`opendb-1-tls.key` and
`opendb-2-tls.crt`/`opendb-2-tls.key` (each certificate leaf first, each
key one unencrypted PEM block) — plus the shared `ca.crt` trust bundle
(1 to 16 anchors). The volume `items` project each pair into its own
directory (`opendb-<n>/tls.crt`, `opendb-<n>/tls.key`,
`opendb-<n>/ca.crt`), and the stager mount selects the pod's own
directory with `subPathExpr: $(OPENDB_POD_NAME)`, so the mounted source
still holds flat `tls.crt`/`tls.key`/`ca.crt` files. A Secret volume
cannot carry symlinks: the kubelet materializes every key as a regular
file and switches the whole projection atomically through its own
`..data` symlink, so the documented `current -> gen-N` symlink layout of
§12.3 cannot live inside a Secret (review P1-3). The `peer-tls-stager`
sidecar therefore builds the generation directories and the `current`
pointer **itself** in the memory-backed staging volume, deriving a
zero-padded generation name (`gen-0001`, `gen-0002`, …) whenever the
projected content of the pod's directory changes (`..data` target,
falling back to a SHA-256 of the three files).

```sh
# Publish one pair per ordinal plus the shared CA as the single Secret
# the StatefulSet mounts (keys are flat; the volume items project each
# pair into the per-pod directory named by the pod itself):
kubectl create secret generic opendb-peer-tls \
  --namespace opendb-system \
  --from-file=opendb-0-tls.crt=<leaf-chain-0.pem> \
  --from-file=opendb-0-tls.key=<key-0.pem> \
  --from-file=opendb-1-tls.crt=<leaf-chain-1.pem> \
  --from-file=opendb-1-tls.key=<key-1.pem> \
  --from-file=opendb-2-tls.crt=<leaf-chain-2.pem> \
  --from-file=opendb-2-tls.key=<key-2.pem> \
  --from-file=ca.crt=<ca-bundle.pem>
```

On a plain host (no Kubernetes), the §12.3 layout applies directly: one
directory per generation and a `current` symlink switched by rename.
`opendb-node stage peer-tls`, the command the sidecar runs, also supports that
pointer layout, as does the lab's shell stager
(`tools/peer-tls-lab/peer-tls-stager.sh`), which the manifests do not run.

Inspection is `opendb-node --peer-tls-check`, which validates settings and
material, prints the identity, the leaf and bundle fingerprints and the
validity dates, and exits without binding any socket (§7, §12.3).

### Staging

The `peer-tls-stager` init container runs as a **native sidecar**
(`restartPolicy: Always`, Kubernetes 1.29+) as the pod's own UID 10001 with
no privilege escalation, no capabilities, a read-only root filesystem and
the runtime-default seccomp profile. Its command is
`opendb-node stage peer-tls`, with no shell. It copies each complete source generation at `0400`
into a unique temp directory of the memory-backed `peer-tls-staging` volume,
passes each copy through the node's own loader check, re-checks the source
afterwards and discards the attempt on change (a failed attempt never
touches the active generation), moves the temp directory into place, and
switches the `current` pointer by a single atomic rename. It keeps at most
two generations (zero-padded names, so name sort is numeric) and then keeps
**watching** its mounted source directory. In this base tier that mount is
a `subPathExpr` bind mount, so a Secret rotation is not visible to a
running stager: it reaches the pod only after the pod is deleted and
recreated (see Rotation below). The node container mounts the staging
volume read-only and reads the three files through `current`; the startup probe ON THE STAGER sidecar
(`opendb-node stage probe`) holds the node container in PodInitializing until
the stager writes the `published` marker, so the first publication gates node
start (§12.2 Staging).

The base ships ONE Secret holding a pair per ordinal plus the shared
`ca.crt`, mounted only in the stager. The volume items project each pair
into a per-pod directory and the stager mount's `subPathExpr` selects
this pod's directory, so each node verifies its leaf against its own node
ID and the pods do not share a pair. All keys still share one compromise
domain (a single Secret), documented as such (§12.2 Per-pod identity,
base tier Q3-A). Production uses per-workload key issuance (for example
the cert-manager CSI driver with an `Issuer` dedicated to the cluster),
whose policy binds each pod to its own identity.

### Rotation

CA rotation is three reloads (§12.1): add the new CA everywhere; reissue
every leaf; remove the old CA. Each step updates the Secret — the shared
`ca.crt` and, for the reissue step, the three
`opendb-<n>-tls.crt`/`.key` pairs (one
`kubectl create secret ... --dry-run=client -o yaml | kubectl apply -f -`
per step). In this base tier the stager source is a `subPathExpr` bind
mount, so the kubelet's re-projection of the Secret does not reach a
running pod: after each step, delete and recreate every pod so the
stager re-stages the new content into a new generation (switching its
own `current` pointer by atomic rename) and the node loads it:

```sh
kubectl delete pods --namespace opendb-system \
  -l app.kubernetes.io/name=opendb,app.kubernetes.io/instance=opendb
```

A rotation step is not finished until the pods have been recreated and
`/status` on every node shows the expected leaf and bundle fingerprints
for that step. A fingerprint that is still the previous step's means the
pod has not been recreated yet (or the Secret update did not land);
recreating the pod is part of the step, not an optional extra. Once a
generation is staged the node polls the staged directory
(`OPENDB_PEER_TLS_RELOAD_SECS`, default 30 s) and reloads from it.

### Isolation

The base ships `networkpolicy.yaml`, a NetworkPolicy restricting the peer
(7000) and forward (7400, the `OPENDB_FORWARD_ADDR` default) ports to the
cluster's own pods (§12.2 Isolation). The admin port (7300) binds loopback
by default and is deliberately not exposed. The policy supplies the D-15
precondition only where the network plugin enforces policies
(`UNVERIFIED-5`); it restricts reachability only, and keeping observers off
the peer network is a separate operator requirement that no status endpoint
can attest.
