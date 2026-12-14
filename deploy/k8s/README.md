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
