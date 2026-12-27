import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join, relative } from "node:path";
import { parseAllDocuments } from "yaml";

import { PGWIRE_VERIFIER_ENV, PGWIRE_VERIFIER_MOUNT, PGWIRE_VERIFIER_SECRET } from "./pgwire-run.js";

type Manifest = Record<string, unknown>;

const expectedNamespace = "opendb-system";
const expectedClusterName = "opendb";
const baseDir = join(process.cwd(), "deploy/k8s/base");
const expectedAdvertiseAddr = "$(OPENDB_POD_NAME).opendb-peer.$(OPENDB_POD_NAMESPACE).svc.cluster.local:7000";
const expectedInitialPeers = [
  "0=opendb-0.opendb-peer.opendb-system.svc.cluster.local:7000",
  "1=opendb-1.opendb-peer.opendb-system.svc.cluster.local:7000",
  "2=opendb-2.opendb-peer.opendb-system.svc.cluster.local:7000"
].join(",");
// The stager creates the copy as this UID and the node loads it as the same one:
// the loader also requires the secret's owner to be the reading process's UID,
// so one number keeps the mount, the copy and the pod from drifting apart.
const runtimeUid = 10001;
const verifierSecretMount = "/run/opendb/pgwire-secret";
const verifierFileName = PGWIRE_VERIFIER_SECRET.key;
const verifierMountPath = `${PGWIRE_VERIFIER_MOUNT}/${verifierFileName}`;
const peerTlsSecretMount = "/run/opendb/peer-tls-secret";
const peerTlsStagingMount = "/run/opendb/peer-tls";
// The node image carries no shell, and its PATH does not have to contain
// /usr/local/bin, so every stager names the node binary by absolute path.
const nodeBinaryPath = "/usr/local/bin/opendb-node";
// 0400 in decimal: the mode bits are a number, not an octal spelling.
const ownerReadOnlyMode = 256;

// The app labels that scope every opendb resource to its cluster instance.
const APP_LABEL_KEY = "app.kubernetes.io/name";
const APP_LABEL_VALUE = "opendb";
const INSTANCE_LABEL_KEY = "app.kubernetes.io/instance";

// An inline credential is the one thing a base manifest may never carry.
const credentialEnvPattern = /(?:^|_)(?:password|passwd|pgpassword|secret|token)(?:$|_)/iu;

function fail(message: string): never {
  console.error(message);
  process.exit(1);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function formatValue(value: unknown): string {
  return JSON.stringify(value);
}

function requireRecord(value: unknown, context: string): Record<string, unknown> {
  if (!isRecord(value)) {
    fail(`${context} must be a mapping`);
  }
  return value;
}

function requireArray(value: unknown, context: string): unknown[] {
  if (!Array.isArray(value)) {
    fail(`${context} must be a list`);
  }
  return value;
}

function requireRecordField(
  record: Record<string, unknown>,
  field: string,
  context: string
): Record<string, unknown> {
  return requireRecord(record[field], `${context}.${field}`);
}

function requireArrayField(
  record: Record<string, unknown>,
  field: string,
  context: string
): unknown[] {
  return requireArray(record[field], `${context}.${field}`);
}

function requireStringArray(value: unknown, context: string): string[] {
  const values = requireArray(value, context);
  const strings: string[] = [];

  for (const value of values) {
    if (typeof value !== "string") {
      fail(`${context} must contain only strings`);
    }
    strings.push(value);
  }

  return strings;
}

function requireStringArrayField(
  record: Record<string, unknown>,
  field: string,
  context: string
): string[] {
  return requireStringArray(record[field], `${context}.${field}`);
}

function expectEqual(actual: unknown, expected: unknown, context: string): void {
  if (actual !== expected) {
    fail(`${context} must be ${formatValue(expected)}`);
  }
}

function expectIncludes(values: string[], expected: string, context: string): void {
  if (!values.includes(expected)) {
    fail(`${context} must include ${formatValue(expected)}`);
  }
}

function expectIncludesAll(values: string[], expectedValues: string[], context: string): void {
  for (const expected of expectedValues) {
    expectIncludes(values, expected, context);
  }
}

function requireNamedRecord(values: unknown[], name: string, context: string): Record<string, unknown> {
  const value = values.find((item) => isRecord(item) && item.name === name);
  if (value === undefined) {
    fail(`${context} must include an item named ${formatValue(name)}`);
  }
  return requireRecord(value, `${context}[name=${name}]`);
}

function metadataName(manifest: Manifest): string | undefined {
  if (!isRecord(manifest.metadata)) return undefined;
  return typeof manifest.metadata.name === "string" ? manifest.metadata.name : undefined;
}

function metadataNamespace(manifest: Manifest): string | undefined {
  if (!isRecord(manifest.metadata)) return undefined;
  return typeof manifest.metadata.namespace === "string" ? manifest.metadata.namespace : undefined;
}

function manifestKey(manifest: Manifest): string | undefined {
  if (typeof manifest.kind !== "string") return undefined;
  const name = metadataName(manifest);
  return name === undefined ? undefined : `${manifest.kind}/${name}`;
}

function readManifests(): Manifest[] {
  if (!existsSync(baseDir)) {
    fail(`Kubernetes manifest directory not found: ${relative(process.cwd(), baseDir)}`);
  }

  const files = readdirSync(baseDir, { withFileTypes: true })
    .filter((entry) => entry.isFile() && /\.ya?ml$/u.test(entry.name))
    .map((entry) => join(baseDir, entry.name))
    .sort();

  if (files.length === 0) {
    fail(`No YAML manifest files found in ${relative(process.cwd(), baseDir)}`);
  }

  const manifests: Manifest[] = [];

  for (const file of files) {
    const source = readFileSync(file, "utf8");
    const documents = parseAllDocuments(source);

    for (const document of documents) {
      if (document.errors.length > 0) {
        const messages = document.errors.map((error) => error.message).join("; ");
        fail(`Invalid YAML in ${relative(process.cwd(), file)}: ${messages}`);
      }

      const manifest = document.toJSON();
      if (manifest === null) continue;
      if (!isRecord(manifest)) {
        fail(`YAML document in ${relative(process.cwd(), file)} must be a mapping`);
      }
      manifests.push(manifest);
    }
  }

  return manifests;
}

const manifestsByKey = new Map<string, Manifest>();
for (const manifest of readManifests()) {
  const key = manifestKey(manifest);
  if (key === undefined) continue;
  if (manifestsByKey.has(key)) {
    fail(`Duplicate manifest resource: ${key}`);
  }
  manifestsByKey.set(key, manifest);
}

function requireManifest(kind: string, name: string, namespace = expectedNamespace): Manifest {
  const key = `${kind}/${name}`;
  const manifest = manifestsByKey.get(key);
  if (manifest === undefined) {
    fail(`Missing required manifest resource: ${key}`);
  }
  expectEqual(metadataNamespace(manifest), namespace, `${key} metadata.namespace`);
  return manifest;
}

function requireSpec(manifest: Manifest, key: string): Record<string, unknown> {
  return requireRecord(manifest.spec, `${key}.spec`);
}

function assertAppSelector(selector: Record<string, unknown>, context: string): void {
  expectEqual(selector["app.kubernetes.io/name"], "opendb", `${context}.app.kubernetes.io/name`);
  expectEqual(
    selector["app.kubernetes.io/instance"],
    expectedClusterName,
    `${context}.app.kubernetes.io/instance`
  );
}

function assertNoStaticPodSelector(selector: Record<string, unknown>, context: string): void {
  if (Object.prototype.hasOwnProperty.call(selector, "statefulset.kubernetes.io/pod-name")) {
    fail(
      `${context} must not include a static pod selector; remove statefulset.kubernetes.io/pod-name so readiness selects the leader`
    );
  }
}

function assertOnlyAppSelector(selector: Record<string, unknown>, context: string): void {
  assertAppSelector(selector, context);
  assertNoStaticPodSelector(selector, context);
  const keys = Object.keys(selector).sort();
  const expectedKeys = ["app.kubernetes.io/instance", "app.kubernetes.io/name"];
  if (keys.length !== expectedKeys.length || keys.some((key, index) => key !== expectedKeys[index])) {
    fail(`${context} must select exactly ${formatValue(expectedKeys)} so readiness can expose the elected leader`);
  }
}

function assertServicePort(
  ports: unknown[],
  name: string,
  port: number,
  targetPort: number,
  context: string
): void {
  const servicePort = requireNamedRecord(ports, name, context);
  expectEqual(servicePort.port, port, `${context}[name=${name}].port`);
  expectEqual(servicePort.targetPort, targetPort, `${context}[name=${name}].targetPort`);
}

function assertContainerPort(
  ports: unknown[],
  name: string,
  containerPort: number,
  context: string
): void {
  const port = requireNamedRecord(ports, name, context);
  expectEqual(port.containerPort, containerPort, `${context}[name=${name}].containerPort`);
}

function assertFieldRefEnv(env: unknown[], name: string, fieldPath: string, context: string): void {
  const envVar = requireNamedRecord(env, name, context);
  const valueFrom = requireRecordField(envVar, "valueFrom", `${context}[name=${name}]`);
  const fieldRef = requireRecordField(valueFrom, "fieldRef", `${context}[name=${name}].valueFrom`);
  expectEqual(fieldRef.fieldPath, fieldPath, `${context}[name=${name}].valueFrom.fieldRef.fieldPath`);
}

function assertValueEnv(env: unknown[], name: string, value: string, context: string): void {
  const envVar = requireNamedRecord(env, name, context);
  expectEqual(envVar.value, value, `${context}[name=${name}].value`);
}

function assertHttpProbe(
  container: Record<string, unknown>,
  probeName: "readinessProbe" | "livenessProbe",
  path: string,
  initialDelaySeconds: number,
  periodSeconds: number,
  failureThreshold?: number
): void {
  const probe = requireRecordField(container, probeName, "StatefulSet/opendb container opendb-node");
  const httpGet = requireRecordField(probe, "httpGet", `StatefulSet/opendb container opendb-node.${probeName}`);
  expectEqual(httpGet.path, path, `StatefulSet/opendb container opendb-node.${probeName}.httpGet.path`);
  expectEqual(httpGet.port, "health", `StatefulSet/opendb container opendb-node.${probeName}.httpGet.port`);
  expectEqual(
    probe.initialDelaySeconds,
    initialDelaySeconds,
    `StatefulSet/opendb container opendb-node.${probeName}.initialDelaySeconds`
  );
  expectEqual(probe.periodSeconds, periodSeconds, `StatefulSet/opendb container opendb-node.${probeName}.periodSeconds`);
  if (failureThreshold !== undefined) {
    expectEqual(
      probe.failureThreshold,
      failureThreshold,
      `StatefulSet/opendb container opendb-node.${probeName}.failureThreshold`
    );
  }
}

function assertRoleRules(role: Manifest): void {
  const rules = requireArray(role.rules, "Role/opendb-operator.rules");
  let hasOpenDbClusterStatusRule = false;
  let hasPodObservationRule = false;

  for (const [index, ruleValue] of rules.entries()) {
    const rule = requireRecord(ruleValue, `Role/opendb-operator.rules[${index}]`);
    const apiGroups = requireStringArrayField(rule, "apiGroups", `Role/opendb-operator.rules[${index}]`);
    const resources = requireStringArrayField(rule, "resources", `Role/opendb-operator.rules[${index}]`);
    const verbs = requireStringArrayField(rule, "verbs", `Role/opendb-operator.rules[${index}]`);

    if (
      apiGroups.includes("db.opendb.dev") &&
      resources.includes("opendbclusters") &&
      resources.includes("opendbclusters/status")
    ) {
      expectIncludesAll(
        verbs,
        ["get", "list", "watch", "update", "patch"],
        `Role/opendb-operator.rules[${index}].verbs`
      );
      hasOpenDbClusterStatusRule = true;
    }

    if (apiGroups.includes("") && resources.includes("pods")) {
      expectIncludesAll(verbs, ["get", "list", "watch"], `Role/opendb-operator.rules[${index}].verbs`);
      hasPodObservationRule = true;
    }
  }

  if (!hasOpenDbClusterStatusRule) {
    fail("Role/opendb-operator.rules must include db.opendb.dev resources opendbclusters and opendbclusters/status");
  }

  if (!hasPodObservationRule) {
    fail("Role/opendb-operator.rules must include core pods with get/list/watch for status reconciliation");
  }
}

function assertOpenDbCluster(): void {
  const cluster = requireManifest("OpenDbCluster", "opendb");
  const spec = requireSpec(cluster, "OpenDbCluster/opendb");
  expectEqual(spec.replicas, 3, "OpenDbCluster/opendb.spec.replicas");
  expectEqual(spec.image, "opendb-node:dev", "OpenDbCluster/opendb.spec.image");
  expectEqual(spec.storageClassName, "local-path", "OpenDbCluster/opendb.spec.storageClassName");
  expectEqual(spec.storageSize, "10Gi", "OpenDbCluster/opendb.spec.storageSize");
  expectEqual(spec.pgwirePort, 5432, "OpenDbCluster/opendb.spec.pgwirePort");
  expectEqual(spec.healthPort, 8080, "OpenDbCluster/opendb.spec.healthPort");
}

function assertOperatorDeployment(): void {
  const deployment = requireManifest("Deployment", "opendb-operator");
  const spec = requireSpec(deployment, "Deployment/opendb-operator");
  expectEqual(spec.replicas, 1, "Deployment/opendb-operator.spec.replicas");

  const selector = requireRecordField(spec, "selector", "Deployment/opendb-operator.spec");
  const matchLabels = requireRecordField(selector, "matchLabels", "Deployment/opendb-operator.spec.selector");
  expectEqual(matchLabels["app.kubernetes.io/name"], "opendb-operator", "Deployment/opendb-operator.spec.selector.matchLabels.app.kubernetes.io/name");

  const template = requireRecordField(spec, "template", "Deployment/opendb-operator.spec");
  const templateMetadata = requireRecordField(template, "metadata", "Deployment/opendb-operator.spec.template");
  const templateLabels = requireRecordField(templateMetadata, "labels", "Deployment/opendb-operator.spec.template.metadata");
  expectEqual(templateLabels["app.kubernetes.io/name"], "opendb-operator", "Deployment/opendb-operator.spec.template.metadata.labels.app.kubernetes.io/name");

  const templateSpec = requireRecordField(template, "spec", "Deployment/opendb-operator.spec.template");
  expectEqual(templateSpec.serviceAccountName, "opendb-operator", "Deployment/opendb-operator.spec.template.spec.serviceAccountName");

  const containers = requireArrayField(templateSpec, "containers", "Deployment/opendb-operator.spec.template.spec");
  const operatorContainer = requireNamedRecord(containers, "opendb-operator", "Deployment/opendb-operator.spec.template.spec.containers");
  expectEqual(operatorContainer.image, "opendb-operator:dev", "Deployment/opendb-operator container opendb-operator.image");
  expectEqual(operatorContainer.imagePullPolicy, "IfNotPresent", "Deployment/opendb-operator container opendb-operator.imagePullPolicy");
  expectIncludes(
    requireStringArrayField(operatorContainer, "args", "Deployment/opendb-operator container opendb-operator"),
    "run",
    "Deployment/opendb-operator container opendb-operator.args"
  );

  const env = requireArrayField(operatorContainer, "env", "Deployment/opendb-operator container opendb-operator");
  assertFieldRefEnv(env, "OPENDB_NAMESPACE", "metadata.namespace", "Deployment/opendb-operator container opendb-operator.env");
}

function assertService(
  name: "opendb-peer" | "opendb-pgwire",
  portName: "internal" | "pgwire",
  port: number,
  targetPort: number,
  options: { headless?: boolean; exactAppSelector?: boolean } = {}
): void {
  const key = `Service/${name}`;
  const service = requireManifest("Service", name);
  const spec = requireSpec(service, key);
  if (options.headless === true) {
    expectEqual(spec.clusterIP, "None", `${key}.spec.clusterIP`);
    expectEqual(spec.publishNotReadyAddresses, true, `${key}.spec.publishNotReadyAddresses`);
  }

  const selector = requireRecordField(spec, "selector", `${key}.spec`);
  if (options.exactAppSelector === true) {
    assertOnlyAppSelector(selector, `${key}.spec.selector`);
  } else {
    assertAppSelector(selector, `${key}.spec.selector`);
  }

  assertServicePort(requireArrayField(spec, "ports", `${key}.spec`), portName, port, targetPort, `${key}.spec.ports`);
}

function assertStatefulSet(): void {
  const statefulSet = requireManifest("StatefulSet", "opendb");
  const spec = requireSpec(statefulSet, "StatefulSet/opendb");
  expectEqual(spec.replicas, 3, "StatefulSet/opendb.spec.replicas");
  expectEqual(spec.serviceName, "opendb-peer", "StatefulSet/opendb.spec.serviceName");
  expectEqual(spec.podManagementPolicy, "Parallel", "StatefulSet/opendb.spec.podManagementPolicy");
  // §12.2 Rollout: /ready is true only on the leader, so the update must be
  // OnDelete (manual pod deletion), never RollingUpdate.
  const updateStrategy = requireRecordField(spec, "updateStrategy", "StatefulSet/opendb.spec");
  expectEqual(updateStrategy.type, "OnDelete", "StatefulSet/opendb.spec.updateStrategy.type");

  const selector = requireRecordField(spec, "selector", "StatefulSet/opendb.spec");
  const matchLabels = requireRecordField(selector, "matchLabels", "StatefulSet/opendb.spec.selector");
  assertAppSelector(matchLabels, "StatefulSet/opendb.spec.selector.matchLabels");

  const template = requireRecordField(spec, "template", "StatefulSet/opendb.spec");
  const templateMetadata = requireRecordField(template, "metadata", "StatefulSet/opendb.spec.template");
  const templateLabels = requireRecordField(templateMetadata, "labels", "StatefulSet/opendb.spec.template.metadata");
  assertAppSelector(templateLabels, "StatefulSet/opendb.spec.template.metadata.labels");

  const templateSpec = requireRecordField(template, "spec", "StatefulSet/opendb.spec.template");
  expectEqual(templateSpec.terminationGracePeriodSeconds, 30, "StatefulSet/opendb.spec.template.spec.terminationGracePeriodSeconds");

  const containers = requireArrayField(templateSpec, "containers", "StatefulSet/opendb.spec.template.spec");
  const nodeContainer = requireNamedRecord(containers, "opendb-node", "StatefulSet/opendb.spec.template.spec.containers");
  expectEqual(nodeContainer.image, "opendb-node:dev", "StatefulSet/opendb container opendb-node.image");
  expectEqual(nodeContainer.imagePullPolicy, "IfNotPresent", "StatefulSet/opendb container opendb-node.imagePullPolicy");
  // The image entrypoint is the node binary. A command would replace it, and a
  // shell command cannot start at all: the image carries no shell.
  if (nodeContainer.command !== undefined) {
    fail("StatefulSet/opendb container opendb-node.command must be absent: it replaces the image entrypoint");
  }

  const args = requireStringArrayField(nodeContainer, "args", "StatefulSet/opendb container opendb-node");
  expectIncludes(args, "--node-id=$(OPENDB_POD_NAME)", "StatefulSet/opendb container opendb-node.args");
  expectIncludes(args, "--internal-addr=$(OPENDB_INTERNAL_ADDR)", "StatefulSet/opendb container opendb-node.args");
  expectIncludes(args, "--advertise-addr=$(OPENDB_ADVERTISE_ADDR)", "StatefulSet/opendb container opendb-node.args");
  expectIncludes(args, "--initial-peers=$(OPENDB_INITIAL_PEERS)", "StatefulSet/opendb container opendb-node.args");
  expectIncludes(args, "--bootstrap-node-id=$(OPENDB_BOOTSTRAP_NODE_ID)", "StatefulSet/opendb container opendb-node.args");

  const env = requireArrayField(nodeContainer, "env", "StatefulSet/opendb container opendb-node");
  const envContext = "StatefulSet/opendb container opendb-node.env";
  assertFieldRefEnv(env, "OPENDB_POD_NAME", "metadata.name", envContext);
  assertFieldRefEnv(env, "OPENDB_POD_NAMESPACE", "metadata.namespace", envContext);
  assertValueEnv(env, "OPENDB_INTERNAL_ADDR", "0.0.0.0:7000", envContext);
  assertValueEnv(env, "OPENDB_ADVERTISE_ADDR", expectedAdvertiseAddr, envContext);
  assertValueEnv(env, "OPENDB_INITIAL_PEERS", expectedInitialPeers, envContext);
  assertValueEnv(env, "OPENDB_BOOTSTRAP_NODE_ID", "0", envContext);
  assertValueEnv(env, "OPENDB_DATA_DIR", "/var/lib/opendb", envContext);

  const ports = requireArrayField(nodeContainer, "ports", "StatefulSet/opendb container opendb-node");
  assertContainerPort(ports, "pgwire", 5432, "StatefulSet/opendb container opendb-node.ports");
  assertContainerPort(ports, "health", 8080, "StatefulSet/opendb container opendb-node.ports");
  assertContainerPort(ports, "internal", 7000, "StatefulSet/opendb container opendb-node.ports");

  assertHttpProbe(nodeContainer, "readinessProbe", "/ready", 2, 1, 1);
  assertHttpProbe(nodeContainer, "livenessProbe", "/live", 10, 10);

  const volumeMounts = requireArrayField(nodeContainer, "volumeMounts", "StatefulSet/opendb container opendb-node");
  const dataMount = requireNamedRecord(volumeMounts, "data", "StatefulSet/opendb container opendb-node.volumeMounts");
  expectEqual(dataMount.mountPath, "/var/lib/opendb", "StatefulSet/opendb container opendb-node.volumeMounts[name=data].mountPath");

  const volumeClaimTemplates = requireArrayField(spec, "volumeClaimTemplates", "StatefulSet/opendb.spec");
  const firstVolumeClaimTemplate = requireRecord(volumeClaimTemplates[0], "StatefulSet/opendb.spec.volumeClaimTemplates[0]");
  const metadata = requireRecordField(firstVolumeClaimTemplate, "metadata", "StatefulSet/opendb.spec.volumeClaimTemplates[0]");
  expectEqual(metadata.name, "data", "StatefulSet/opendb.spec.volumeClaimTemplates[0].metadata.name");

  const volumeSpec = requireRecordField(firstVolumeClaimTemplate, "spec", "StatefulSet/opendb.spec.volumeClaimTemplates[0]");
  expectIncludes(
    requireStringArrayField(volumeSpec, "accessModes", "StatefulSet/opendb.spec.volumeClaimTemplates[0].spec"),
    "ReadWriteOnce",
    "StatefulSet/opendb.spec.volumeClaimTemplates[0].spec.accessModes"
  );
  expectEqual(volumeSpec.storageClassName, "local-path", "StatefulSet/opendb.spec.volumeClaimTemplates[0].spec.storageClassName");

  const resources = requireRecordField(volumeSpec, "resources", "StatefulSet/opendb.spec.volumeClaimTemplates[0].spec");
  const requests = requireRecordField(resources, "requests", "StatefulSet/opendb.spec.volumeClaimTemplates[0].spec.resources");
  // Q4-A: the request is 10 GiB of headroom while the snapshot free-space
  // floor stays 1 GiB (DEFAULT_SNAPSHOT_MIN_FREE_BYTES), unchanged. This
  // static request does not prove provisioner enforcement or the free
  // space available when a snapshot runs.
  expectEqual(requests.storage, "10Gi", "StatefulSet/opendb.spec.volumeClaimTemplates[0].spec.resources.requests.storage");

  assertPgwireVerifier(templateSpec, nodeContainer, env);
}

// The node refuses to bind without a verifier file, so the pod has to carry the
// Secret, stage it at the one mode the loader reads and name it in the node's
// own environment. Each piece is asserted separately: losing any one of them
// leaves the manifest applicable but the cluster unusable.
function assertPgwireVerifier(
  templateSpec: Record<string, unknown>,
  nodeContainer: Record<string, unknown>,
  env: unknown[]
): void {
  const podContext = "StatefulSet/opendb.spec.template.spec";
  const podSecurity = requireRecordField(templateSpec, "securityContext", podContext);
  expectEqual(podSecurity.runAsNonRoot, true, `${podContext}.securityContext.runAsNonRoot`);
  for (const field of ["runAsUser", "runAsGroup", "fsGroup"] as const) {
    expectEqual(podSecurity[field], runtimeUid, `${podContext}.securityContext.${field}`);
  }
  const seccomp = requireRecordField(podSecurity, "seccompProfile", `${podContext}.securityContext`);
  expectEqual(seccomp.type, "RuntimeDefault", `${podContext}.securityContext.seccompProfile.type`);

  // The restricted Pod Security Standard pins every container, not only the
  // stager: no privilege escalation and no retained capability anywhere.
  const nodeContext = "StatefulSet/opendb container opendb-node";
  const nodeSecurity = requireRecordField(nodeContainer, "securityContext", nodeContext);
  expectEqual(nodeSecurity.allowPrivilegeEscalation, false, `${nodeContext}.securityContext.allowPrivilegeEscalation`);
  // The node reads the staged verifier and key as this UID, and the loader
  // refuses a secret another user owns, so the pod-level value is pinned here
  // too: an override that disagrees with the stager leaves the node unable to
  // start rather than quietly widening the audience.
  for (const field of ["runAsUser", "runAsGroup"] as const) {
    expectEqual(nodeSecurity[field], runtimeUid, `${nodeContext}.securityContext.${field}`);
  }
  expectEqual(nodeSecurity.runAsNonRoot, true, `${nodeContext}.securityContext.runAsNonRoot`);
  const nodeCapabilities = requireRecordField(nodeSecurity, "capabilities", `${nodeContext}.securityContext`);
  expectIncludes(
    requireStringArrayField(nodeCapabilities, "drop", `${nodeContext}.securityContext.capabilities`),
    "ALL",
    `${nodeContext}.securityContext.capabilities.drop`
  );

  const initContainers = requireArrayField(templateSpec, "initContainers", podContext);
  const initContext = `${podContext}.initContainers`;
  const stager = requireNamedRecord(initContainers, "pgwire-verifier", initContext);
  const stagerContext = `${initContext}[name=pgwire-verifier]`;
  // Two init containers: the pgwire-verifier stager and the peer-TLS
  // stager (ODB-RAFT-11j). Both are asserted separately.
  expectEqual(initContainers.length, 2, initContext);
  // `stage files` writes the copy at 0400 as the runtime UID itself, so it
  // owns the copy with no chown: that would need the root it no longer has.
  assertStageCommand(
    stager,
    [
      nodeBinaryPath,
      "stage",
      "files",
      `--copy=${verifierSecretMount}/${verifierFileName}=${verifierMountPath}`
    ],
    stagerContext
  );
  const stagerSecurity = requireRecordField(stager, "securityContext", stagerContext);
  expectEqual(stagerSecurity.runAsUser, runtimeUid, `${stagerContext}.securityContext.runAsUser`);
  expectEqual(stagerSecurity.runAsGroup, runtimeUid, `${stagerContext}.securityContext.runAsGroup`);
  expectEqual(stagerSecurity.runAsNonRoot, true, `${stagerContext}.securityContext.runAsNonRoot`);
  expectEqual(stagerSecurity.allowPrivilegeEscalation, false, `${stagerContext}.securityContext.allowPrivilegeEscalation`);
  expectEqual(stagerSecurity.readOnlyRootFilesystem, true, `${stagerContext}.securityContext.readOnlyRootFilesystem`);
  const stagerCapabilities = requireRecordField(stagerSecurity, "capabilities", `${stagerContext}.securityContext`);
  expectIncludes(
    requireStringArrayField(stagerCapabilities, "drop", `${stagerContext}.securityContext.capabilities`),
    "ALL",
    `${stagerContext}.securityContext.capabilities.drop`
  );
  const stagerMounts = requireArrayField(stager, "volumeMounts", stagerContext);
  const secretMount = requireNamedRecord(stagerMounts, "pgwire-verifier-secret", `${stagerContext}.volumeMounts`);
  expectEqual(secretMount.mountPath, verifierSecretMount, `${stagerContext}.volumeMounts[name=pgwire-verifier-secret].mountPath`);
  expectEqual(secretMount.readOnly, true, `${stagerContext}.volumeMounts[name=pgwire-verifier-secret].readOnly`);
  const stagedMount = requireNamedRecord(stagerMounts, "pgwire-verifier", `${stagerContext}.volumeMounts`);
  expectEqual(stagedMount.mountPath, PGWIRE_VERIFIER_MOUNT, `${stagerContext}.volumeMounts[name=pgwire-verifier].mountPath`);

  assertValueEnv(env, PGWIRE_VERIFIER_ENV, verifierMountPath, "StatefulSet/opendb container opendb-node.env");

  const nodeMounts = requireArrayField(nodeContainer, "volumeMounts", "StatefulSet/opendb container opendb-node");
  const nodeMount = requireNamedRecord(nodeMounts, "pgwire-verifier", "StatefulSet/opendb container opendb-node.volumeMounts");
  expectEqual(nodeMount.mountPath, PGWIRE_VERIFIER_MOUNT, "StatefulSet/opendb container opendb-node.volumeMounts[name=pgwire-verifier].mountPath");
  expectEqual(nodeMount.readOnly, true, "StatefulSet/opendb container opendb-node.volumeMounts[name=pgwire-verifier].readOnly");

  const volumes = requireArrayField(templateSpec, "volumes", podContext);
  const volumeContext = `${podContext}.volumes`;
  const secretVolume = requireNamedRecord(volumes, "pgwire-verifier-secret", volumeContext);
  const secretSpec = requireRecordField(secretVolume, "secret", `${volumeContext}[name=pgwire-verifier-secret]`);
  expectEqual(secretSpec.secretName, PGWIRE_VERIFIER_SECRET.name, `${volumeContext}[name=pgwire-verifier-secret].secret.secretName`);
  expectEqual(secretSpec.defaultMode, ownerReadOnlyMode, `${volumeContext}[name=pgwire-verifier-secret].secret.defaultMode`);
  const items = requireArrayField(secretSpec, "items", `${volumeContext}[name=pgwire-verifier-secret].secret`);
  const item = requireRecord(items[0], `${volumeContext}[name=pgwire-verifier-secret].secret.items[0]`);
  expectEqual(item.key, PGWIRE_VERIFIER_SECRET.key, `${volumeContext}[name=pgwire-verifier-secret].secret.items[0].key`);
  expectEqual(item.path, verifierFileName, `${volumeContext}[name=pgwire-verifier-secret].secret.items[0].path`);

  const stagedVolume = requireNamedRecord(volumes, "pgwire-verifier", volumeContext);
  const emptyDir = requireRecordField(stagedVolume, "emptyDir", `${volumeContext}[name=pgwire-verifier]`);
  expectEqual(emptyDir.medium, "Memory", `${volumeContext}[name=pgwire-verifier].emptyDir.medium`);
}

/**
 * A stager runs exactly one `opendb-node stage` argv. The whole list is
 * compared, so a shell, a chown or an extra copy cannot be added beside it,
 * and `args` is refused because Kubernetes appends it to `command`.
 */
function assertStageCommand(container: Record<string, unknown>, expected: string[], context: string): void {
  assertArgv(container, expected, context);
  if (container.args !== undefined) {
    fail(`${context}.args must be absent: Kubernetes appends it to command`);
  }
}

function assertArgv(record: Record<string, unknown>, expected: string[], context: string): void {
  const command = requireStringArrayField(record, "command", context);
  expectEqual(JSON.stringify(command), JSON.stringify(expected), `${context}.command`);
}

// The base manifests provision no credential of their own: a Secret committed
// here would put a password or a verifier in the repository, and an inline
// password environment entry would put one in the cluster's own history.
function assertNoCredentialLiterals(): void {
  for (const [key, manifest] of manifestsByKey) {
    if (manifest.kind === "Secret") {
      fail(`${key} must not carry a credential; provision it out of band as deploy/k8s/README.md describes`);
    }
    for (const entry of containerEnvironments(manifest)) {
      const name = typeof entry.name === "string" ? entry.name : "";
      if (entry.value !== undefined && credentialEnvPattern.test(name)) {
        fail(`${key} env ${formatValue(name)} must come from a Secret reference, not an inline value`);
      }
    }
  }
}

/** Every environment entry of every container and init container in one manifest. */
function containerEnvironments(manifest: Manifest): Array<Record<string, unknown>> {
  const spec = manifest.kind === "Pod" ? manifest.spec : undefined;
  const templateSpec = isRecord(manifest.spec) && isRecord(manifest.spec.template)
    ? manifest.spec.template.spec
    : spec;
  if (!isRecord(templateSpec)) {
    return [];
  }
  const containers = Array.isArray(templateSpec.containers) ? templateSpec.containers : [];
  const initContainers = Array.isArray(templateSpec.initContainers) ? templateSpec.initContainers : [];
  const entries: Array<Record<string, unknown>> = [];
  for (const container of [...containers, ...initContainers]) {
    if (!isRecord(container) || !Array.isArray(container.env)) {
      continue;
    }
    for (const entry of container.env) {
      if (isRecord(entry)) {
        entries.push(entry);
      }
    }
  }
  return entries;
}

// ODB-RAFT-11j (§12.2 Isolation): the base ships a NetworkPolicy
// restricting the peer and forward ports to the cluster's own pods.
// The forward port is 7400 (the OPENDB_FORWARD_ADDR default,
// crates/opendb-node/src/config.rs); the admin port 7300 binds loopback by
// default and is deliberately not opened (review P1-4).
const PEER_PORT = 7000;
const FORWARD_PORT = 7400;

/**
 * Named container ports of the StatefulSet's containers (name -> number),
 * so a NetworkPolicy rule written as `{port: "internal"}` resolves to
 * 7000 and cannot slip past the peer-port check (review R2-P2-4).
 */
function containerPortNames(): Map<string, number> {
  const statefulSet = requireManifest("StatefulSet", "opendb");
  const spec = requireRecordField(statefulSet, "spec", "StatefulSet/opendb.spec");
  const template = requireRecordField(spec, "template", "StatefulSet/opendb.spec.template");
  const templateSpec = requireRecordField(template, "spec", "StatefulSet/opendb.spec.template.spec");
  const names = new Map<string, number>();
  const containers = requireArrayField(templateSpec, "containers", "StatefulSet/opendb.spec.template.spec");
  for (const container of containers) {
    const record = requireRecord(container, "StatefulSet/opendb.spec.template.spec.containers[]");
    if (!Array.isArray(record.ports)) continue;
    for (const entry of record.ports) {
      if (!isRecord(entry)) continue;
      if (typeof entry.name === "string" && typeof entry.containerPort === "number") {
        names.set(entry.name, entry.containerPort);
      }
    }
  }
  return names;
}

function assertNetworkPolicy(policy: Manifest): void {
  const namedPorts = containerPortNames();
  const key = "NetworkPolicy/opendb-peer-isolation";
  const spec = requireRecordField(policy, "spec", key);
  const podSelector = requireRecordField(spec, "podSelector", `${key}.spec`);
  const matchLabels = requireRecordField(podSelector, "matchLabels", `${key}.spec.podSelector`);
  // Both labels scope the policy to this cluster's own pods (review P2-5:
  // the instance label, not only the app name).
  expectEqual(matchLabels[APP_LABEL_KEY], APP_LABEL_VALUE, `${key}.spec.podSelector.matchLabels`);
  expectEqual(matchLabels[INSTANCE_LABEL_KEY], expectedClusterName, `${key}.spec.podSelector.matchLabels`);

  const policyTypes = requireStringArrayField(spec, "policyTypes", `${key}.spec`);
  expectIncludes(policyTypes, "Ingress", `${key}.spec.policyTypes`);

  const ingress = requireArrayField(spec, "ingress", `${key}.spec`);
  // Every ingress rule is inspected (review P2-5): no rule may open the
  // peer or forward port broadly — a rule without `from`, or without
  // `ports`, or whose `from[]` entries are not all the cluster's own pods.
  let peerRule: Record<string, unknown> | undefined;
  for (const [index, rule] of ingress.entries()) {
    const ruleContext = `${key}.spec.ingress[${index}]`;
    const record = requireRecord(rule, ruleContext);
    const ports = record.ports === undefined
      ? undefined
      : requireArrayField(record, "ports", `${ruleContext}.ports`);
    // Resolve every entry to a numeric range (review R2-P2-4): numeric
    // ports directly, named ports via the StatefulSet container ports,
    // `endPort` ranges as [port, endPort]. A port-less entry opens every
    // port. Anything unresolvable fails closed — an unprovable port
    // spelling must not pass as "not the peer port".
    const ranges: Array<{ lo: number; hi: number }> = [];
    for (const [portIndex, entry] of (ports ?? []).entries()) {
      const portContext = `${ruleContext}.ports[${portIndex}]`;
      const portRecord = requireRecord(entry, portContext);
      const rawPort = portRecord.port;
      const rawEndPort = portRecord.endPort;
      let lo: number;
      if (rawPort === undefined) {
        lo = 0;
      } else if (typeof rawPort === "number") {
        lo = rawPort;
      } else if (typeof rawPort === "string") {
        const resolved = namedPorts.get(rawPort);
        if (resolved === undefined) {
          fail(`${portContext} port ${formatValue(rawPort)} does not name a container port of ` +
            "StatefulSet/opendb; cannot prove it is not the peer or forward port");
        }
        lo = resolved as number;
      } else {
        fail(`${portContext}.port must be a number or a named container port`);
      }
      let hi = lo;
      if (rawEndPort !== undefined) {
        if (typeof rawPort !== "number" || typeof rawEndPort !== "number") {
          fail(`${portContext}.endPort range requires numeric port and endPort`);
        }
        hi = rawEndPort;
        if (hi < lo) {
          fail(`${portContext}.endPort ${hi} is below port ${lo}`);
        }
      }
      ranges.push(rawPort === undefined ? { lo: 0, hi: 65535 } : { lo, hi });
    }
    const covers = (value: number): boolean => ranges.some((r) => r.lo <= value && value <= r.hi);
    const rangeText = ranges.map((r) => (r.lo === r.hi ? `${r.lo}` : `${r.lo}-${r.hi}`)).join(",");
    // Review r2 P2-3: `ports: []` (empty array) opens ALL ports exactly like
    // an omitted `ports` key — Kubernetes treats both as "no port
    // restriction".
    const opensPeerOrForward =
      ports === undefined ||
      ports.length === 0 ||
      covers(PEER_PORT) ||
      covers(FORWARD_PORT);
    if (!opensPeerOrForward) {
      continue;
    }
    // A rule that reaches the peer or forward port (or all ports) must
    // restrict every `from[]` entry to the cluster's own pods.
    const from = requireArrayField(record, "from", `${ruleContext}.from`);
    if (from.length === 0) {
      fail(`${ruleContext} opens port(s) ${ports === undefined ? "all" : rangeText} with an empty ` +
        "`from`: the peer and forward ports must stay inside the cluster's own pods");
    }
    for (const [fromIndex, entry] of from.entries()) {
      const fromContext = `${ruleContext}.from[${fromIndex}]`;
      const entryRecord = requireRecord(entry, fromContext);
      // Review r2 P2-3: a `from[]` entry that combines `podSelector`
      // with `namespaceSelector` or `ipBlock` widens the match beyond
      // this namespace's own pods (namespaceSelector can match pods in
      // other namespaces; ipBlock matches arbitrary IPs). Both keys are
      // rejected alongside podSelector on rules touching the peer or
      // forward ports (or all ports).
      if (entryRecord.namespaceSelector !== undefined) {
        fail(
          `${fromContext} must not combine podSelector with namespaceSelector on a rule ` +
            "touching the peer/forward ports: namespaceSelector can match pods outside " +
            "this cluster's namespace"
        );
      }
      if (entryRecord.ipBlock !== undefined) {
        fail(
          `${fromContext} must not combine podSelector with ipBlock on a rule ` +
            "touching the peer/forward ports: ipBlock matches arbitrary IPs, not just " +
            "this cluster's own pods"
        );
      }
      const fromPodSelector = requireRecordField(entryRecord, "podSelector", fromContext);
      const fromMatchLabels = requireRecordField(fromPodSelector, "matchLabels", `${fromContext}.podSelector`);
      expectEqual(fromMatchLabels[APP_LABEL_KEY], APP_LABEL_VALUE, `${fromContext}.podSelector.matchLabels`);
      expectEqual(fromMatchLabels[INSTANCE_LABEL_KEY], expectedClusterName, `${fromContext}.podSelector.matchLabels`);
    }
    if (covers(PEER_PORT) && covers(FORWARD_PORT)) {
      peerRule = record;
    }
  }
  if (peerRule === undefined) {
    fail(`${key}.spec.ingress must have a rule covering ports ${PEER_PORT} and ${FORWARD_PORT} ` +
      "restricted to the cluster's own pods");
  }
}

// ODB-RAFT-11j (§12.2 Staging): the peer-TLS stager native sidecar, the
// startup probe ON THE STAGER that gates the node on first publication
// (review r2 P1-B: the probe holds opendb-node in PodInitializing until
// the sidecar has started, which requires the `published` marker), the
// read-only node mount, and the features-off mode default.
function assertPeerTlsStaging(): void {
  const statefulSet = requireManifest("StatefulSet", "opendb");
  const spec = requireRecordField(statefulSet, "spec", "StatefulSet/opendb.spec");
  const template = requireRecordField(spec, "template", "StatefulSet/opendb.spec.template");
  const templateSpec = requireRecordField(template, "spec", "StatefulSet/opendb.spec.template.spec");
  const podContext = "StatefulSet/opendb.spec.template.spec";

  // The stager init container, running as a native sidecar (review P1-2:
  // restartPolicy Always keeps it watching rotations without a pod restart).
  const initContainers = requireArrayField(templateSpec, "initContainers", podContext);
  const stager = requireNamedRecord(initContainers, "peer-tls-stager", `${podContext}.initContainers`);
  const stagerContext = `${podContext}.initContainers[name=peer-tls-stager]`;
  expectEqual(stager.restartPolicy, "Always", `${stagerContext}.restartPolicy`);
  // Watch mode, so no `--once`: the sidecar would exit after the first
  // publication and be restarted instead of following rotations.
  assertStageCommand(
    stager,
    [
      nodeBinaryPath,
      "stage",
      "peer-tls",
      `--source=${peerTlsSecretMount}`,
      `--staging=${peerTlsStagingMount}`
    ],
    stagerContext
  );
  const stagerSecurity = requireRecordField(stager, "securityContext", stagerContext);
  expectEqual(stagerSecurity.runAsUser, runtimeUid, `${stagerContext}.securityContext.runAsUser`);
  expectEqual(stagerSecurity.runAsGroup, runtimeUid, `${stagerContext}.securityContext.runAsGroup`);
  expectEqual(stagerSecurity.runAsNonRoot, true, `${stagerContext}.securityContext.runAsNonRoot`);
  expectEqual(stagerSecurity.allowPrivilegeEscalation, false, `${stagerContext}.securityContext.allowPrivilegeEscalation`);
  expectEqual(stagerSecurity.readOnlyRootFilesystem, true, `${stagerContext}.securityContext.readOnlyRootFilesystem`);
  // Review P2-5: capabilities drop ALL and the seccomp profile are asserted
  // on the stager, not only on the node container.
  const capabilities = requireRecordField(stagerSecurity, "capabilities", `${stagerContext}.securityContext`);
  const drop = requireArrayField(capabilities, "drop", `${stagerContext}.securityContext.capabilities`);
  if (!drop.map(String).includes("ALL")) {
    fail(`${stagerContext}.securityContext.capabilities.drop must include "ALL"`);
  }
  const seccomp = requireRecordField(stagerSecurity, "seccompProfile", `${stagerContext}.securityContext`);
  expectEqual(seccomp.type, "RuntimeDefault", `${stagerContext}.securityContext.seccompProfile.type`);

  // Per ordinal (Q3-A base tier): the pod name selects this pod's
  // projected pair directory, exactly as the lab mounts its per-pod source.
  assertFieldRefEnv(
    requireArrayField(stager, "env", stagerContext),
    "OPENDB_POD_NAME",
    "metadata.name",
    `${stagerContext}.env`
  );
  const stagerMounts = requireArrayField(stager, "volumeMounts", stagerContext);
  const secretMount = requireNamedRecord(stagerMounts, "peer-tls-secret", `${stagerContext}.volumeMounts`);
  expectEqual(secretMount.mountPath, peerTlsSecretMount, `${stagerContext}.volumeMounts[name=peer-tls-secret].mountPath`);
  expectEqual(
    secretMount.subPathExpr,
    "$(OPENDB_POD_NAME)",
    `${stagerContext}.volumeMounts[name=peer-tls-secret].subPathExpr (per-ordinal pair directory)`
  );
  expectEqual(secretMount.readOnly, true, `${stagerContext}.volumeMounts[name=peer-tls-secret].readOnly`);
  const stagingMount = requireNamedRecord(stagerMounts, "peer-tls-staging", `${stagerContext}.volumeMounts`);
  expectEqual(stagingMount.mountPath, peerTlsStagingMount, `${stagerContext}.volumeMounts[name=peer-tls-staging].mountPath`);

  // Review r2 P1-B (§12.2 Staging): the startup probe sits ON THE STAGER
  // native sidecar. A sidecar init container stays in its startup phase
  // until its startup probe passes, and the kubelet holds every regular
  // container in PodInitializing until all sidecars have started — so
  // this probe is what holds opendb-node until the first generation is
  // published.
  const stagerStartupProbe = requireRecordField(stager, "startupProbe", stagerContext);
  const stagerProbeExec = requireRecordField(stagerStartupProbe, "exec", `${stagerContext}.startupProbe`);
  assertArgv(
    stagerProbeExec,
    [nodeBinaryPath, "stage", "probe", `--marker=${peerTlsStagingMount}/published`],
    `${stagerContext}.startupProbe.exec`
  );

  // The node container: read-only staging mount, features-off mode
  // default. The node must NOT carry the startup probe instead (review
  // r2 P1-B): a node-side probe lets the node process start executing
  // before the first publication instead of being held in
  // PodInitializing by the kubelet.
  const containers = requireArrayField(templateSpec, "containers", podContext);
  const nodeContainer = requireNamedRecord(containers, "opendb-node", `${podContext}.containers`);
  const nodeContext = `${podContext}.containers[name=opendb-node]`;
  if (nodeContainer.startupProbe !== undefined) {
    fail(
      `${nodeContext} must not carry a startupProbe: §12.2 places the first-publication ` +
        "startup probe on the peer-tls-stager native sidecar, which holds the node " +
        "container in PodInitializing until the first generation is published"
    );
  }

  const nodeMounts = requireArrayField(nodeContainer, "volumeMounts", nodeContext);
  const nodeStagingMount = requireNamedRecord(nodeMounts, "peer-tls-staging", `${nodeContext}.volumeMounts`);
  expectEqual(nodeStagingMount.readOnly, true, `${nodeContext}.volumeMounts[name=peer-tls-staging].readOnly`);

  const env = requireArrayField(nodeContainer, "env", nodeContext);
  assertValueEnv(env, "OPENDB_PEER_TLS_MODE", "off", `${nodeContext}.env`);
  assertValueEnv(env, "OPENDB_PEER_TLS_CERT", "/run/opendb/peer-tls/current/tls.crt", `${nodeContext}.env`);
  assertValueEnv(env, "OPENDB_PEER_TLS_KEY", "/run/opendb/peer-tls/current/tls.key", `${nodeContext}.env`);
  assertValueEnv(env, "OPENDB_PEER_TLS_CA", "/run/opendb/peer-tls/current/ca.crt", `${nodeContext}.env`);

  // Review P1-4: the forward container port is 7400 (the OPENDB_FORWARD_ADDR
  // default); the admin port 7300 binds loopback and is not exposed.
  const ports = requireArrayField(nodeContainer, "ports", nodeContext);
  const portNumbers = ports.map((p) => requireRecord(p, `${nodeContext}.ports[]`).containerPort);
  if (!portNumbers.includes(FORWARD_PORT)) {
    fail(`${nodeContext}.ports must include the forward port ${FORWARD_PORT}`);
  }
  if (portNumbers.includes(7300)) {
    fail(`${nodeContext}.ports must not expose the loopback admin port 7300`);
  }

  // The volumes: the Secret (provisioned out of band; one pair per ordinal
  // as FLAT keys plus the shared ca.crt, because a Secret volume cannot
  // carry symlinks, review P1-3) and the memory-backed staging volume. The
  // items project each pair into its per-pod directory; the stager mount
  // above selects only this pod's directory.
  const volumes = requireArrayField(templateSpec, "volumes", podContext);
  const volumeContext = `${podContext}.volumes`;
  const secretVolume = requireNamedRecord(volumes, "peer-tls-secret", volumeContext);
  const secretSpec = requireRecordField(secretVolume, "secret", `${volumeContext}[name=peer-tls-secret]`);
  expectEqual(secretSpec.secretName, "opendb-peer-tls", `${volumeContext}[name=peer-tls-secret].secret.secretName`);
  const items = requireArrayField(secretSpec, "items", `${volumeContext}[name=peer-tls-secret].secret.items`);
  const itemMappings = items
    .map((item) => {
      const record = requireRecord(item, `${volumeContext}[name=peer-tls-secret].secret.items[]`);
      return `${String(record.key)}=${String(record.path)}`;
    })
    .sort();
  expectEqual(
    JSON.stringify(itemMappings),
    JSON.stringify([
      "ca.crt=opendb-0/ca.crt",
      "ca.crt=opendb-1/ca.crt",
      "ca.crt=opendb-2/ca.crt",
      "opendb-0-tls.crt=opendb-0/tls.crt",
      "opendb-0-tls.key=opendb-0/tls.key",
      "opendb-1-tls.crt=opendb-1/tls.crt",
      "opendb-1-tls.key=opendb-1/tls.key",
      "opendb-2-tls.crt=opendb-2/tls.crt",
      "opendb-2-tls.key=opendb-2/tls.key"
    ]),
    `${volumeContext}[name=peer-tls-secret].secret.items key=path mappings (pair per ordinal projected into per-pod directories)`
  );
  const stagingVolume = requireNamedRecord(volumes, "peer-tls-staging", volumeContext);
  const emptyDir = requireRecordField(stagingVolume, "emptyDir", `${volumeContext}[name=peer-tls-staging]`);
  expectEqual(emptyDir.medium, "Memory", `${volumeContext}[name=peer-tls-staging].emptyDir.medium`);
}

const requiredResources: Array<[kind: string, name: string]> = [
  ["OpenDbCluster", "opendb"],
  ["Service", "opendb-peer"],
  ["Service", "opendb-pgwire"],
  ["StatefulSet", "opendb"],
  ["ServiceAccount", "opendb-operator"],
  ["Role", "opendb-operator"],
  ["RoleBinding", "opendb-operator"],
  ["Deployment", "opendb-operator"],
  ["NetworkPolicy", "opendb-peer-isolation"]
];

assertNoCredentialLiterals();

for (const [kind, name] of requiredResources) {
  requireManifest(kind, name);
}

assertRoleRules(requireManifest("Role", "opendb-operator"));
assertOpenDbCluster();
assertOperatorDeployment();
assertService("opendb-peer", "internal", 7000, 7000, { headless: true });
assertService("opendb-pgwire", "pgwire", 5432, 5432, { exactAppSelector: true });
assertStatefulSet();
assertNetworkPolicy(requireManifest("NetworkPolicy", "opendb-peer-isolation"));
assertPeerTlsStaging();

console.log("Kubernetes manifests passed static checks.");
