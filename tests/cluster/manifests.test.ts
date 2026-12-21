import { execFile } from "node:child_process";
import { mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { afterEach, expect, test } from "vitest";

const execFileAsync = promisify(execFile);
const repoRoot = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
const tsxBin = join(repoRoot, "node_modules", ".bin", process.platform === "win32" ? "tsx.cmd" : "tsx");
const checkManifestsPath = join(repoRoot, "tools", "check-manifests.ts");
const tempDirs: string[] = [];

test("base StatefulSet shows how to select TLS require with a Secret pair", () => {
  // The stanza stays commented so the shipped default remains the node's
  // plaintext-allowed mode; this pins that the selection path (the mode
  // entry, the pair Secret and its staging volume) stays documented in the
  // manifest an operator edits.
  const yaml = readFileSync(join(repoRoot, "deploy", "k8s", "base", "statefulset.yaml"), "utf8");

  expect(yaml).toContain("OPENDB_PGWIRE_TLS_MODE");
  expect(yaml).toContain("value: require");
  expect(yaml).toContain("secretName: opendb-pgwire-tls");
  expect(yaml).toContain("OPENDB_PGWIRE_TLS_KEY");
});

test("kubernetes manifests pass static checks", async () => {
  const { stdout } = await execFileAsync("npm", ["run", "check:manifests"], { cwd: repoRoot });

  expect(stdout).toContain("Kubernetes manifests passed static checks.");
});

test("manifest checker rejects a missing operator ServiceAccount", async () => {
  const fixtureRoot = mkdtempSync(join(tmpdir(), "opendb-manifests-"));
  tempDirs.push(fixtureRoot);
  const baseDir = join(fixtureRoot, "deploy", "k8s", "base");
  mkdirSync(baseDir, { recursive: true });
  writeFileSync(join(baseDir, "manifests.yaml"), shallowPassingManifests);

  await expect(execFileAsync(tsxBin, [checkManifestsPath], { cwd: fixtureRoot })).rejects.toMatchObject({
    stderr: expect.stringContaining("Missing required manifest resource: ServiceAccount/opendb-operator")
  });
});

test("manifest checker rejects a peer Service without publishNotReadyAddresses", async () => {
  const fixtureRoot = mkdtempSync(join(tmpdir(), "opendb-manifests-"));
  tempDirs.push(fixtureRoot);
  const baseDir = join(fixtureRoot, "deploy", "k8s", "base");
  mkdirSync(baseDir, { recursive: true });
  writeFileSync(join(baseDir, "manifests.yaml"), manifestsWithoutPeerPublishNotReadyAddresses);

  await expect(execFileAsync(tsxBin, [checkManifestsPath], { cwd: fixtureRoot })).rejects.toMatchObject({
    stderr: expect.stringContaining("Service/opendb-peer.spec.publishNotReadyAddresses must be true")
  });
});

test("manifest checker rejects a StatefulSet without initial peer addresses", async () => {
  const fixtureRoot = mkdtempSync(join(tmpdir(), "opendb-manifests-"));
  tempDirs.push(fixtureRoot);
  const baseDir = join(fixtureRoot, "deploy", "k8s", "base");
  mkdirSync(baseDir, { recursive: true });
  writeFileSync(join(baseDir, "manifests.yaml"), manifestsWithoutInitialPeerAddresses);

  await expect(execFileAsync(tsxBin, [checkManifestsPath], { cwd: fixtureRoot })).rejects.toMatchObject({
    stderr: expect.stringContaining(
      'StatefulSet/opendb container opendb-node.env must include an item named "OPENDB_INITIAL_PEERS"'
    )
  });
});

test("manifest checker rejects a pgwire Service with a static leader pod selector", async () => {
  const fixtureRoot = mkdtempSync(join(tmpdir(), "opendb-manifests-"));
  tempDirs.push(fixtureRoot);
  const baseDir = join(fixtureRoot, "deploy", "k8s", "base");
  mkdirSync(baseDir, { recursive: true });
  writeFileSync(join(baseDir, "manifests.yaml"), manifestsWithStaticPgwireLeaderSelector);

  await expect(execFileAsync(tsxBin, [checkManifestsPath], { cwd: fixtureRoot })).rejects.toMatchObject({
    stderr: expect.stringContaining(
      "Service/opendb-pgwire.spec.selector must not include a static pod selector"
    )
  });
});

test("manifest checker rejects a StatefulSet without parallel pod management", async () => {
  const fixtureRoot = mkdtempSync(join(tmpdir(), "opendb-manifests-"));
  tempDirs.push(fixtureRoot);
  const baseDir = join(fixtureRoot, "deploy", "k8s", "base");
  mkdirSync(baseDir, { recursive: true });
  writeFileSync(join(baseDir, "manifests.yaml"), manifestsWithoutParallelPodManagement);

  await expect(execFileAsync(tsxBin, [checkManifestsPath], { cwd: fixtureRoot })).rejects.toMatchObject({
    stderr: expect.stringContaining("StatefulSet/opendb.spec.podManagementPolicy must be \"Parallel\"")
  });
});

test("manifest checker rejects extra pgwire selectors", async () => {
  const fixtureRoot = mkdtempSync(join(tmpdir(), "opendb-manifests-"));
  tempDirs.push(fixtureRoot);
  const baseDir = join(fixtureRoot, "deploy", "k8s", "base");
  mkdirSync(baseDir, { recursive: true });
  writeFileSync(join(baseDir, "manifests.yaml"), manifestsWithExtraPgwireSelector);

  await expect(execFileAsync(tsxBin, [checkManifestsPath], { cwd: fixtureRoot })).rejects.toMatchObject({
    stderr: expect.stringContaining(
      'Service/opendb-pgwire.spec.selector must select exactly ["app.kubernetes.io/instance","app.kubernetes.io/name"]'
    )
  });
});

test("manifest checker accepts a StatefulSet with the full pgwire verifier handoff", async () => {
  const fixtureRoot = mkdtempSync(join(tmpdir(), "opendb-manifests-"));
  tempDirs.push(fixtureRoot);
  const baseDir = join(fixtureRoot, "deploy", "k8s", "base");
  mkdirSync(baseDir, { recursive: true });
  writeFileSync(join(baseDir, "manifests.yaml"), manifestsWithFullNodeHandoffAndPeerTls);

  const { stdout } = await execFileAsync(tsxBin, [checkManifestsPath], { cwd: fixtureRoot });

  expect(stdout).toContain("Kubernetes manifests passed static checks.");
});

test("manifest checker rejects a root pgwire verifier stager", async () => {
  const fixtureRoot = mkdtempSync(join(tmpdir(), "opendb-manifests-"));
  tempDirs.push(fixtureRoot);
  const baseDir = join(fixtureRoot, "deploy", "k8s", "base");
  mkdirSync(baseDir, { recursive: true });
  writeFileSync(join(baseDir, "manifests.yaml"), manifestsWithRootStager);

  await expect(execFileAsync(tsxBin, [checkManifestsPath], { cwd: fixtureRoot })).rejects.toMatchObject({
    stderr: expect.stringContaining(
      "initContainers[name=pgwire-verifier].securityContext.runAsUser must be 10001"
    )
  });
});

test("manifest checker rejects a node container that runs as another UID", async () => {
  const fixtureRoot = mkdtempSync(join(tmpdir(), "opendb-manifests-"));
  tempDirs.push(fixtureRoot);
  const baseDir = join(fixtureRoot, "deploy", "k8s", "base");
  mkdirSync(baseDir, { recursive: true });
  writeFileSync(join(baseDir, "manifests.yaml"), manifestsWithNodeUidOverride);

  await expect(execFileAsync(tsxBin, [checkManifestsPath], { cwd: fixtureRoot })).rejects.toMatchObject({
    stderr: expect.stringContaining(
      "StatefulSet/opendb container opendb-node.securityContext.runAsUser must be 10001"
    )
  });
});

test("manifest checker rejects a StatefulSet without a verifier environment entry", async () => {
  const fixtureRoot = mkdtempSync(join(tmpdir(), "opendb-manifests-"));
  tempDirs.push(fixtureRoot);
  const baseDir = join(fixtureRoot, "deploy", "k8s", "base");
  mkdirSync(baseDir, { recursive: true });
  writeFileSync(join(baseDir, "manifests.yaml"), manifestsWithoutVerifierEnv);

  await expect(execFileAsync(tsxBin, [checkManifestsPath], { cwd: fixtureRoot })).rejects.toMatchObject({
    stderr: expect.stringContaining(
      'StatefulSet/opendb container opendb-node.env must include an item named "OPENDB_PGWIRE_VERIFIER_FILE"'
    )
  });
});

test("manifest checker rejects a StatefulSet that mounts no verifier volume", async () => {
  const fixtureRoot = mkdtempSync(join(tmpdir(), "opendb-manifests-"));
  tempDirs.push(fixtureRoot);
  const baseDir = join(fixtureRoot, "deploy", "k8s", "base");
  mkdirSync(baseDir, { recursive: true });
  writeFileSync(join(baseDir, "manifests.yaml"), manifestsWithoutVerifierVolume);

  await expect(execFileAsync(tsxBin, [checkManifestsPath], { cwd: fixtureRoot })).rejects.toMatchObject({
    stderr: expect.stringContaining(
      'StatefulSet/opendb.spec.template.spec.volumes must include an item named "pgwire-verifier"'
    )
  });
});

test("manifest checker rejects a committed credential Secret", async () => {
  const fixtureRoot = mkdtempSync(join(tmpdir(), "opendb-manifests-"));
  tempDirs.push(fixtureRoot);
  const baseDir = join(fixtureRoot, "deploy", "k8s", "base");
  mkdirSync(baseDir, { recursive: true });
  writeFileSync(join(baseDir, "manifests.yaml"), manifestsWithCredentialSecret);

  await expect(execFileAsync(tsxBin, [checkManifestsPath], { cwd: fixtureRoot })).rejects.toMatchObject({
    stderr: expect.stringContaining(
      "Secret/opendb-pgwire-client must not carry a credential; provision it out of band as deploy/k8s/README.md describes"
    )
  });
});

test("manifest checker rejects an inline credential environment value", async () => {
  const fixtureRoot = mkdtempSync(join(tmpdir(), "opendb-manifests-"));
  tempDirs.push(fixtureRoot);
  const baseDir = join(fixtureRoot, "deploy", "k8s", "base");
  mkdirSync(baseDir, { recursive: true });
  writeFileSync(join(baseDir, "manifests.yaml"), manifestsWithInlineCredential);

  await expect(execFileAsync(tsxBin, [checkManifestsPath], { cwd: fixtureRoot })).rejects.toMatchObject({
    stderr: expect.stringContaining(
      'Deployment/opendb-operator env "PGPASSWORD" must come from a Secret reference, not an inline value'
    )
  });
});

test("base ships a NetworkPolicy restricting peer and forward ports to the cluster's own pods", () => {
  // §12.2 Isolation (ODB-RAFT-11j): the base ships a NetworkPolicy. This
  // pins that the file exists and carries the peer/forward port rule.
  const yaml = readFileSync(join(repoRoot, "deploy", "k8s", "base", "networkpolicy.yaml"), "utf8");

  expect(yaml).toContain("kind: NetworkPolicy");
  expect(yaml).toContain("name: opendb-peer-isolation");
  expect(yaml).toContain("port: 7000");
  expect(yaml).toContain("port: 7300");
  expect(yaml).toContain("app.kubernetes.io/name: opendb");
});

test("base StatefulSet carries the peer-TLS stager with features off", () => {
  // §12.2 Staging (ODB-RAFT-11j): the stager init container, the startup
  // probe gating the node on first publication, the read-only node mount,
  // and the mode defaulting to `off` (OQ-3).
  const yaml = readFileSync(join(repoRoot, "deploy", "k8s", "base", "statefulset.yaml"), "utf8");

  expect(yaml).toContain("name: peer-tls-stager");
  expect(yaml).toContain("name: peer-tls-secret");
  expect(yaml).toContain("secretName: opendb-peer-tls");
  expect(yaml).toContain("name: peer-tls-staging");
  expect(yaml).toContain("startupProbe:");
  expect(yaml).toContain("OPENDB_PEER_TLS_MODE");
  expect(yaml).toContain('value: "off"');
  expect(yaml).toContain("OPENDB_PEER_TLS_CERT");
  expect(yaml).toContain("OPENDB_PEER_TLS_KEY");
  expect(yaml).toContain("OPENDB_PEER_TLS_CA");
  expect(yaml).toContain("/run/opendb/peer-tls/current/tls.crt");
  expect(yaml).toContain("published");
});

test("the inline peer-TLS stager pruning loop guards the current symlink", () => {
  // Regression (found by the 11j lab): the pruning loop iterates
  // `"$DST"/*/`, and the shell glob matches the `current` symlink (it points
  // at a directory). The `keep` list holds the readlink *target* (the
  // generation name), not the literal name `current`, so without an explicit
  // guard the loop ran `rm -rf` on the `current` symlink itself — the node
  // then could not resolve /run/opendb/peer-tls/current in any mode that
  // reads the material. The standalone tools/peer-tls-lab/peer-tls-stager.sh
  // carries the same guard; the inline command must match it.
  const yaml = readFileSync(join(repoRoot, "deploy", "k8s", "base", "statefulset.yaml"), "utf8");
  expect(yaml).toContain('case "$n" in current|published) continue;; esac;');
});

afterEach(() => {
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

// ODB-RAFT-11j: the NetworkPolicy document every fixture must carry, since
// check-manifests.ts requires it before reaching the specific assertion
// each negative test targets.
const networkPolicyManifest = `---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: opendb-peer-isolation
  namespace: opendb-system
spec:
  podSelector:
    matchLabels:
      app.kubernetes.io/name: opendb
      app.kubernetes.io/instance: opendb
  policyTypes:
    - Ingress
  ingress:
    - from:
        - podSelector:
            matchLabels:
              app.kubernetes.io/name: opendb
              app.kubernetes.io/instance: opendb
      ports:
        - protocol: TCP
          port: 7000
        - protocol: TCP
          port: 7300
    - ports:
        - protocol: TCP
          port: 5432
    - ports:
        - protocol: TCP
          port: 8080
`;

// ODB-RAFT-11j: the peer-TLS stanza every full StatefulSet fixture must
// carry (stager init container, startup probe, env vars, volumes). Added to
// manifestsWithFullNodeHandoff so the negative tests derived from it reach
// their specific assertion instead of failing earlier on a missing resource.
const peerTlsInitContainer = `        - name: peer-tls-stager
          image: opendb-node:dev
          imagePullPolicy: IfNotPresent
          command:
            - /bin/sh
            - -ec
            - >-
              SRC=/run/opendb/peer-tls-secret;
              DST=/run/opendb/peer-tls;
              gen=$(readlink "$SRC/current") || exit 1;
              mkdir -p "$DST/$gen";
              for f in tls.crt tls.key ca.crt; do
              install -m 0400 "$SRC/$gen/$f" "$DST/$gen/$f";
              done;
              ln -sfn "$gen" "$DST/.current.tmp";
              mv -T "$DST/.current.tmp" "$DST/current";
              : > "$DST/published"
          securityContext:
            allowPrivilegeEscalation: false
            capabilities:
              drop: ["ALL"]
            readOnlyRootFilesystem: true
            runAsGroup: 10001
            runAsNonRoot: true
            runAsUser: 10001
          volumeMounts:
            - name: peer-tls-secret
              mountPath: /run/opendb/peer-tls-secret
              readOnly: true
            - name: peer-tls-staging
              mountPath: /run/opendb/peer-tls
`;

const peerTlsNodeEnv = `            - name: OPENDB_PEER_TLS_MODE
              value: "off"
            - name: OPENDB_PEER_TLS_CERT
              value: /run/opendb/peer-tls/current/tls.crt
            - name: OPENDB_PEER_TLS_KEY
              value: /run/opendb/peer-tls/current/tls.key
            - name: OPENDB_PEER_TLS_CA
              value: /run/opendb/peer-tls/current/ca.crt
`;

const peerTlsStartupProbe = `          startupProbe:
            exec:
              command:
                - /bin/sh
                - -ec
                - test -f /run/opendb/peer-tls/published
            periodSeconds: 1
            failureThreshold: 60
`;

const peerTlsNodeMount = `            - name: peer-tls-staging
              mountPath: /run/opendb/peer-tls
              readOnly: true
`;

const peerTlsVolumes = `        - name: peer-tls-secret
          secret:
            secretName: opendb-peer-tls
            defaultMode: 256
        - name: peer-tls-staging
          emptyDir:
            medium: Memory
            sizeLimit: 1Mi
`;

// Apply the peer-TLS stanza to a fixture that has a full StatefulSet with
// the pgwire-verifier stager. Returns a new fixture string.
function withPeerTls(fixture: string): string {
  return fixture
    .replace(
      `            - name: pgwire-verifier
              mountPath: /run/opendb/pgwire
      containers:`,
      `            - name: pgwire-verifier
              mountPath: /run/opendb/pgwire
${peerTlsInitContainer}      containers:`
    )
    .replace(
      `            - name: OPENDB_PGWIRE_VERIFIER_FILE
              value: /run/opendb/pgwire/verifiers.json`,
      `            - name: OPENDB_PGWIRE_VERIFIER_FILE
              value: /run/opendb/pgwire/verifiers.json
${peerTlsNodeEnv}`
    )
    .replace(
      `          readinessProbe:`,
      `${peerTlsStartupProbe}          readinessProbe:`
    )
    .replace(
      `            - name: pgwire-verifier
              mountPath: /run/opendb/pgwire
              readOnly: true
      volumes:`,
      `            - name: pgwire-verifier
              mountPath: /run/opendb/pgwire
              readOnly: true
${peerTlsNodeMount}      volumes:`
    )
    .replace(
      `        - name: pgwire-verifier
          emptyDir:
            medium: Memory
            sizeLimit: 1Mi
  volumeClaimTemplates:`,
      `        - name: pgwire-verifier
          emptyDir:
            medium: Memory
            sizeLimit: 1Mi
${peerTlsVolumes}  volumeClaimTemplates:`
    );
}
const shallowPassingManifests = `apiVersion: db.opendb.dev/v1alpha1
kind: OpenDbCluster
metadata:
  name: opendb
  namespace: opendb-system
spec:
  replicas: 3
---
apiVersion: v1
kind: Service
metadata:
  name: opendb-peer
  namespace: opendb-system
spec:
  ports: []
---
apiVersion: v1
kind: Service
metadata:
  name: opendb-pgwire
  namespace: opendb-system
spec:
  ports: []
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: opendb
  namespace: opendb-system
spec:
  replicas: 3
  volumeClaimTemplates:
    - spec:
        storageClassName: local-path
`;

const operatorDeploymentManifest = `apiVersion: apps/v1
kind: Deployment
metadata:
  name: opendb-operator
  namespace: opendb-system
spec:
  replicas: 1
  selector:
    matchLabels:
      app.kubernetes.io/name: opendb-operator
  template:
    metadata:
      labels:
        app.kubernetes.io/name: opendb-operator
    spec:
      serviceAccountName: opendb-operator
      containers:
        - name: opendb-operator
          image: opendb-operator:dev
          imagePullPolicy: IfNotPresent
          args:
            - run
          env:
            - name: OPENDB_NAMESPACE
              valueFrom:
                fieldRef:
                  fieldPath: metadata.namespace
`;

const manifestsWithoutPeerPublishNotReadyAddresses = `apiVersion: db.opendb.dev/v1alpha1
kind: OpenDbCluster
metadata:
  name: opendb
  namespace: opendb-system
spec:
  replicas: 3
  image: opendb-node:dev
  storageClassName: local-path
  storageSize: 1Gi
  pgwirePort: 5432
  healthPort: 8080
---
apiVersion: v1
kind: Service
metadata:
  name: opendb-peer
  namespace: opendb-system
spec:
  clusterIP: None
  selector:
    app.kubernetes.io/name: opendb
    app.kubernetes.io/instance: opendb
  ports:
    - name: internal
      port: 7000
      targetPort: 7000
---
apiVersion: v1
kind: Service
metadata:
  name: opendb-pgwire
  namespace: opendb-system
spec:
  selector:
    app.kubernetes.io/name: opendb
    app.kubernetes.io/instance: opendb
  ports:
    - name: pgwire
      port: 5432
      targetPort: 5432
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: opendb
  namespace: opendb-system
spec:
  serviceName: opendb-peer
  podManagementPolicy: Parallel
  replicas: 3
  selector:
    matchLabels:
      app.kubernetes.io/name: opendb
      app.kubernetes.io/instance: opendb
  template:
    metadata:
      labels:
        app.kubernetes.io/name: opendb
        app.kubernetes.io/instance: opendb
    spec:
      terminationGracePeriodSeconds: 30
      containers:
        - name: opendb-node
          image: opendb-node:dev
          imagePullPolicy: IfNotPresent
          args:
            - "--node-id=$(OPENDB_ORDINAL)"
          env:
            - name: OPENDB_ORDINAL
              valueFrom:
                fieldRef:
                  fieldPath: metadata.name
            - name: OPENDB_DATA_DIR
              value: /var/lib/opendb
          ports:
            - name: pgwire
              containerPort: 5432
            - name: health
              containerPort: 8080
            - name: internal
              containerPort: 7000
          readinessProbe:
            httpGet:
              path: /ready
              port: health
            initialDelaySeconds: 2
            periodSeconds: 1
            failureThreshold: 1
          livenessProbe:
            httpGet:
              path: /live
              port: health
            initialDelaySeconds: 10
            periodSeconds: 10
          volumeMounts:
            - name: data
              mountPath: /var/lib/opendb
  volumeClaimTemplates:
    - metadata:
        name: data
      spec:
        accessModes:
          - ReadWriteOnce
        storageClassName: local-path
        resources:
          requests:
            storage: 1Gi
---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: opendb-operator
  namespace: opendb-system
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: opendb-operator
  namespace: opendb-system
rules:
  - apiGroups:
      - ""
    resources:
      - pods
    verbs:
      - get
      - list
      - watch
  - apiGroups:
      - db.opendb.dev
    resources:
      - opendbclusters
      - opendbclusters/status
    verbs:
      - get
      - list
      - watch
      - update
      - patch
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: opendb-operator
  namespace: opendb-system
subjects:
  - kind: ServiceAccount
    name: opendb-operator
    namespace: opendb-system
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: opendb-operator
---
${operatorDeploymentManifest}
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: opendb-peer-isolation
  namespace: opendb-system
spec:
  podSelector:
    matchLabels:
      app.kubernetes.io/name: opendb
      app.kubernetes.io/instance: opendb
  policyTypes:
    - Ingress
  ingress:
    - from:
        - podSelector:
            matchLabels:
              app.kubernetes.io/name: opendb
              app.kubernetes.io/instance: opendb
      ports:
        - protocol: TCP
          port: 7000
        - protocol: TCP
          port: 7300
    - ports:
        - protocol: TCP
          port: 5432
    - ports:
        - protocol: TCP
          port: 8080
`;

const manifestsWithoutInitialPeerAddresses = manifestsWithoutPeerPublishNotReadyAddresses.replace(
  "  clusterIP: None\n  selector:",
  "  clusterIP: None\n  publishNotReadyAddresses: true\n  selector:"
).replace(
  `          args:
            - "--node-id=$(OPENDB_ORDINAL)"
          env:
            - name: OPENDB_ORDINAL
              valueFrom:
                fieldRef:
                  fieldPath: metadata.name
            - name: OPENDB_DATA_DIR
              value: /var/lib/opendb`,
  `          args:
            - "--node-id=$(OPENDB_ORDINAL)"
            - "--node-id=$(OPENDB_POD_NAME)"
            - "--internal-addr=$(OPENDB_INTERNAL_ADDR)"
            - "--advertise-addr=$(OPENDB_ADVERTISE_ADDR)"
            - "--initial-peers=$(OPENDB_INITIAL_PEERS)"
            - "--bootstrap-node-id=$(OPENDB_BOOTSTRAP_NODE_ID)"
          env:
            - name: OPENDB_ORDINAL
              valueFrom:
                fieldRef:
                  fieldPath: metadata.name
            - name: OPENDB_POD_NAME
              valueFrom:
                fieldRef:
                  fieldPath: metadata.name
            - name: OPENDB_POD_NAMESPACE
              valueFrom:
                fieldRef:
                  fieldPath: metadata.namespace
            - name: OPENDB_INTERNAL_ADDR
              value: 0.0.0.0:7000
            - name: OPENDB_ADVERTISE_ADDR
              value: $(OPENDB_POD_NAME).opendb-peer.$(OPENDB_POD_NAMESPACE).svc.cluster.local:7000
            - name: OPENDB_BOOTSTRAP_NODE_ID
              value: "0"
            - name: OPENDB_DATA_DIR
              value: /var/lib/opendb`
);

const manifestsWithStaticPgwireLeaderSelector = manifestsWithoutPeerPublishNotReadyAddresses.replace(
  "  clusterIP: None\n  selector:",
  "  clusterIP: None\n  publishNotReadyAddresses: true\n  selector:"
).replace(
  `metadata:
  name: opendb-pgwire
  namespace: opendb-system
spec:
  selector:
    app.kubernetes.io/name: opendb
    app.kubernetes.io/instance: opendb`,
  `metadata:
  name: opendb-pgwire
  namespace: opendb-system
spec:
  selector:
    app.kubernetes.io/name: opendb
    app.kubernetes.io/instance: opendb
    statefulset.kubernetes.io/pod-name: opendb-0`
).replace(
  `          args:
            - "--node-id=$(OPENDB_ORDINAL)"
          env:
            - name: OPENDB_ORDINAL
              valueFrom:
                fieldRef:
                  fieldPath: metadata.name
            - name: OPENDB_DATA_DIR
              value: /var/lib/opendb`,
  `          args:
            - "--node-id=$(OPENDB_POD_NAME)"
            - "--internal-addr=$(OPENDB_INTERNAL_ADDR)"
            - "--advertise-addr=$(OPENDB_ADVERTISE_ADDR)"
            - "--initial-peers=$(OPENDB_INITIAL_PEERS)"
            - "--bootstrap-node-id=$(OPENDB_BOOTSTRAP_NODE_ID)"
          env:
            - name: OPENDB_POD_NAME
              valueFrom:
                fieldRef:
                  fieldPath: metadata.name
            - name: OPENDB_POD_NAMESPACE
              valueFrom:
                fieldRef:
                  fieldPath: metadata.namespace
            - name: OPENDB_INTERNAL_ADDR
              value: "0.0.0.0:7000"
            - name: OPENDB_ADVERTISE_ADDR
              value: "$(OPENDB_POD_NAME).opendb-peer.$(OPENDB_POD_NAMESPACE).svc.cluster.local:7000"
            - name: OPENDB_INITIAL_PEERS
              value: "0=opendb-0.opendb-peer.opendb-system.svc.cluster.local:7000,1=opendb-1.opendb-peer.opendb-system.svc.cluster.local:7000,2=opendb-2.opendb-peer.opendb-system.svc.cluster.local:7000"
            - name: OPENDB_BOOTSTRAP_NODE_ID
              value: "0"
            - name: OPENDB_DATA_DIR
              value: /var/lib/opendb`
);

const manifestsWithValidOpenraftCluster = manifestsWithStaticPgwireLeaderSelector.replace(
  "    statefulset.kubernetes.io/pod-name: opendb-0\n",
  ""
);

const manifestsWithoutParallelPodManagement = manifestsWithValidOpenraftCluster.replace(
  "  podManagementPolicy: Parallel\n",
  ""
);

const manifestsWithExtraPgwireSelector = manifestsWithValidOpenraftCluster.replace(
  `metadata:
  name: opendb-pgwire
  namespace: opendb-system
spec:
  selector:
    app.kubernetes.io/name: opendb
    app.kubernetes.io/instance: opendb`,
  `metadata:
  name: opendb-pgwire
  namespace: opendb-system
spec:
  selector:
    app.kubernetes.io/name: opendb
    app.kubernetes.io/instance: opendb
    opendb.dev/static-role: writer`
);

// The full node handoff: the peer wiring the fixtures above build, plus the
// verifier staging a node needs before it can bind its pgwire listener.
const manifestsWithFullNodeHandoff = manifestsWithValidOpenraftCluster
  .replace(
    `      terminationGracePeriodSeconds: 30
      containers:`,
    `      terminationGracePeriodSeconds: 30
      securityContext:
        fsGroup: 10001
        fsGroupChangePolicy: OnRootMismatch
        runAsGroup: 10001
        runAsNonRoot: true
        runAsUser: 10001
        seccompProfile:
          type: RuntimeDefault
      initContainers:
        - name: pgwire-verifier
          image: opendb-node:dev
          imagePullPolicy: IfNotPresent
          command:
            - /bin/sh
            - -ec
            - >-
              install -m 0400
              /run/opendb/pgwire-secret/verifiers.json
              /run/opendb/pgwire/verifiers.json
          securityContext:
            allowPrivilegeEscalation: false
            capabilities:
              drop: ["ALL"]
            readOnlyRootFilesystem: true
            runAsGroup: 10001
            runAsNonRoot: true
            runAsUser: 10001
          volumeMounts:
            - name: pgwire-verifier-secret
              mountPath: /run/opendb/pgwire-secret
              readOnly: true
            - name: pgwire-verifier
              mountPath: /run/opendb/pgwire
      containers:`
  )
  .replace(
    `            - name: OPENDB_DATA_DIR
              value: /var/lib/opendb`,
    `            - name: OPENDB_DATA_DIR
              value: /var/lib/opendb
            - name: OPENDB_PGWIRE_VERIFIER_FILE
              value: /run/opendb/pgwire/verifiers.json`
  )
  .replace(
    `          volumeMounts:
            - name: data
              mountPath: /var/lib/opendb
  volumeClaimTemplates:`,
    `          volumeMounts:
            - name: data
              mountPath: /var/lib/opendb
            - name: pgwire-verifier
              mountPath: /run/opendb/pgwire
              readOnly: true
      volumes:
        - name: pgwire-verifier-secret
          secret:
            secretName: opendb-pgwire-verifiers
            defaultMode: 256
            items:
              - key: verifiers.json
                path: verifiers.json
        - name: pgwire-verifier
          emptyDir:
            medium: Memory
            sizeLimit: 1Mi
  volumeClaimTemplates:`
  )
  .replace(
    `            - "--bootstrap-node-id=$(OPENDB_BOOTSTRAP_NODE_ID)"
          env:
            - name: OPENDB_POD_NAME`,
    `            - "--bootstrap-node-id=$(OPENDB_BOOTSTRAP_NODE_ID)"
          securityContext:
            allowPrivilegeEscalation: false
            capabilities:
              drop: ["ALL"]
            runAsGroup: 10001
            runAsNonRoot: true
            runAsUser: 10001
          env:
            - name: OPENDB_POD_NAME`
  );

// ODB-RAFT-11j: the full handoff plus the peer-TLS stanza, so negative tests
// derived from it reach their specific assertion.
const manifestsWithFullNodeHandoffAndPeerTls = withPeerTls(manifestsWithFullNodeHandoff);

const manifestsWithRootStager = manifestsWithFullNodeHandoffAndPeerTls.replace(
  `            runAsUser: 10001
          volumeMounts:
            - name: pgwire-verifier-secret`,
  `            runAsUser: 0
          volumeMounts:
            - name: pgwire-verifier-secret`
);

// The node must read the staged copy as its owner, so a container that runs as
// another UID is refused here rather than failing at startup on a cluster.
const manifestsWithNodeUidOverride = manifestsWithFullNodeHandoffAndPeerTls.replace(
  `            runAsNonRoot: true
            runAsUser: 10001
          env:`,
  `            runAsNonRoot: true
            runAsUser: 10002
          env:`
);

const manifestsWithoutVerifierEnv = manifestsWithFullNodeHandoffAndPeerTls.replace(
  `            - name: OPENDB_PGWIRE_VERIFIER_FILE
              value: /run/opendb/pgwire/verifiers.json
`,
  ""
);

const manifestsWithoutVerifierVolume = manifestsWithFullNodeHandoffAndPeerTls.replace(
  `        - name: pgwire-verifier
          emptyDir:
            medium: Memory
            sizeLimit: 1Mi
`,
  ""
);

const manifestsWithCredentialSecret = `${shallowPassingManifests}---
apiVersion: v1
kind: Secret
metadata:
  name: opendb-pgwire-client
  namespace: opendb-system
type: Opaque
stringData:
  user: opendb
  password: not-a-real-password
`;

const manifestsWithInlineCredential = `${shallowPassingManifests}---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: opendb-operator
  namespace: opendb-system
spec:
  template:
    spec:
      containers:
        - name: opendb-operator
          image: opendb-operator:dev
          env:
            - name: PGPASSWORD
              value: not-a-real-password
`;

