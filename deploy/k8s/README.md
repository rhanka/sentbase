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
`install -m 0400`. It runs as UID 10001 with no privilege escalation, no
capabilities and a read-only root filesystem, so the copy it creates belongs to
UID 10001 with no chown. The node then reads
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
before any password challenge. Restart the pods after uncommenting the stanza
or rotating the pair, as with the verifier Secrets below: the pair is loaded
once, before the node binds.

## Rotating credentials

Rotate both Secrets together, then restart the pods:

1. Derive a new verifier document from the new password with the generator
   step above and publish it as `opendb-pgwire-verifiers`.
2. Publish the matching login and password as `opendb-pgwire-client`.
3. Restart the pods so they stage and load the new pair:

   ```sh
   kubectl rollout restart statefulset/opendb --namespace opendb-system
   ```

The restart is part of the rotation, not an optional extra. The init
container stages the verifier once per pod start and the node reads the
staged file once, before it binds, so a pod that is not restarted keeps
authenticating with the previous password while clients present the new
one. Changing only one of the two Secrets leaves the pair mismatched in
the same way. `make smoke-k3s` performs this restart itself after applying
the fresh Secrets it mints, so a second smoke run authenticates against
the credentials that run just created.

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

The Secret `opendb-peer-tls` carries a `current` symlink pointing at a
generation directory that holds three files: `tls.crt` (leaf first),
`tls.key` (one unencrypted PEM block) and `ca.crt` (the trust bundle, 1 to 16
anchors). The three files live in one directory reached through the single
`current` pointer (§12.1 one atomic source); replacing three paths by
independent renames is not supported.

```sh
# Layout inside the Secret (illustrative; the lab tool builds this):
#   current -> gen-1
#   gen-1/tls.crt, gen-1/tls.key, gen-1/ca.crt
#
# Publish it as the Secret the StatefulSet mounts:
kubectl create secret generic opendb-peer-tls \
  --namespace opendb-system \
  --from-file=current=<symlink-target-name> \
  --from-file=gen-1/tls.crt=<leaf-chain.pem> \
  --from-file=gen-1/tls.key=<key.pem> \
  --from-file=gen-1/ca.crt=<ca-bundle.pem>
```

Inspection is `opendb-node --peer-tls-check`, which validates settings and
material, prints the identity, the leaf and bundle fingerprints and the
validity dates, and exits without binding any socket (§7, §12.3).

### Staging

The `peer-tls-stager` init container runs as the pod's own UID 10001 with no
privilege escalation, no capabilities and a read-only root filesystem. It
copies each complete mounted generation into a new directory of the
memory-backed `peer-tls-staging` volume with `install -m 0400`, pins the
source generation while copying (it re-checks the source pointer afterwards
and discards on change), switches the `current` pointer by atomic rename, and
keeps at most two generations. The node container mounts the staging volume
read-only and reads the three files through `current`; its startup probe
holds the container until the stager writes the `published` marker, so the
first publication gates node start.

The base alternative — one Secret with a pair per ordinal mounted only in the
stager — is a shared compromise domain and is documented as such (§12.2
Per-pod identity). Production uses per-workload key issuance (for example the
cert-manager CSI driver with an `Issuer` dedicated to the cluster), whose
policy binds each pod to its own identity.

### Rotation

CA rotation is three reloads (§12.1): add the new CA everywhere; reissue every
leaf; remove the old CA. Each step publishes a new generation under the
Secret's `current` pointer; the stager copies it and switches its own pointer
by atomic rename. The node polls the staged directory
(`OPENDB_PEER_TLS_RELOAD_SECS`, default 30 s) and reloads without a pod
restart. A rotation step is not finished until `/status` on every node shows
the expected fingerprints.

### Isolation

The base ships `networkpolicy.yaml`, a NetworkPolicy restricting the peer
(7000) and forward (7300) ports to the cluster's own pods (§12.2 Isolation).
It supplies the D-15 precondition only where the network plugin enforces
policies (`UNVERIFIED-5`); it restricts reachability only, and keeping
observers off the peer network is a separate operator requirement that no
status endpoint can attest.
