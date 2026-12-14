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
descriptor. Kubernetes mounts Secret volumes `root`-owned, and with `fsGroup`
set it widens them to group-read, so the pod runs a `pgwire-verifier` init
container that copies the mounted document into a memory-backed volume with
`install -m 0400`. The stager runs as the pod's own UID 10001 with no privilege
escalation, no capabilities and a read-only root filesystem, so the copy it
creates belongs to UID 10001 with no chown. The node then reads
`/run/opendb/pgwire/verifiers.json` through
`OPENDB_PGWIRE_VERIFIER_FILE`. A cluster whose Secret is missing keeps its pods
in `Init:0/1`: the stager fails before the node is ever started, rather than the
node starting and refusing to bind.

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
`PGPASSWORD`. Cleartext pgwire is accepted by default (`--pgwire-tls-mode
allow`); a cluster that must refuse it sets `OPENDB_PGWIRE_TLS_MODE=require` and
mounts a TLS pair the same way.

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
