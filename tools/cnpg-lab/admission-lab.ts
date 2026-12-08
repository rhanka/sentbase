import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { setTimeout as sleep } from "node:timers/promises";
import { parse, stringify } from "yaml";
import { guardKubectlCommand, guardKubeTarget } from "@sentropic/sentbase-cloudnative/platform";
import { actors, admission, admissionJobsNamespace, catalog, catalogName, logicalPoolNamespaces, pluginName } from "./admission.js";
import { backupFixtures } from "./backup-fixtures.js";
import {
  atomic,
  childEnv,
  config,
  context,
  dir,
  exclusive,
  fail,
  hash,
  pins,
  preflight,
  server,
  type Pins,
} from "./common.js";
import { explicitTarget, readGuard, runLabKubectl } from "./guard.js";
import { liveIdentity } from "./identity.js";
import { installReleases } from "./install.js";
import { withDefaultConfigStamp } from "./k3d.js";

export type ActorKey = keyof typeof actors;
export type AdmissionStage = "warn" | "deny";

const exerciseActors = { ...actors, operator: "system:serviceaccount:lab-control:admission-operator" };

export interface AdmissionCase {
  id:
    | "valid-gatekeeper-write"
    | "tenant-direct-write"
    | `${"pool" | "shared-pool"}-${"shape-gatekeeper" | "tenant-direct-write" | "physical-backup"}`
    | "gatekeeper-bad-shape"
    | "tenant-policy-configmap-edit"
    | "tenant-objectstore-edit"
    | "servername-override"
    | "recovery-servername-source"
    | "foreign-prefix-recovery"
    | "job-unapproved-digest"
    | "operator-reconciliation";
  description: string;
  actor: ActorKey;
  verb: "apply";
  namespace: string;
  object: { apiVersion: string; kind: string; metadata: { name: string; namespace?: string; [k: string]: unknown }; [k: string]: unknown };
  expectAllow: boolean;
  expectedPolicy: "cnpg-lab-writer" | "cnpg-lab-shape" | "cnpg-lab-job-images" | null;
  expectedMessage: string | null;
}

export interface AdmissionCaseReceipt {
  caseId: AdmissionCase["id"];
  stage: AdmissionStage;
  actor: string;
  resource: { kind: string; namespace: string; name: string };
  decision: "accepted" | "warned" | "denied";
  expectedDecision: "accepted" | "warned" | "denied";
  matchedPolicy: string | null;
  matchedMessage: string | null;
  passed: boolean;
  recordedAt: string;
}

export function buildActorKubeconfig(baseRaw: string, actorPath: string, token: string): string {
  if (!token || /[\r\n\0\s]/.test(token)) throw new Error("Expected a single-line ServiceAccount token");
  const parsed = parse(baseRaw);
  const ca = parsed?.clusters?.[0]?.cluster?.["certificate-authority-data"];
  if (typeof ca !== "string" || !ca) throw new Error("Missing lab CA data in base kubeconfig");
  const doc = {
    apiVersion: "v1",
    kind: "Config",
    "current-context": context,
    clusters: [{ name: context, cluster: { server, "certificate-authority-data": ca } }],
    contexts: [{ name: context, context: { cluster: context, user: context } }],
    users: [{ name: context, user: { token } }],
  };
  const yaml = stringify(doc);
  guardKubeTarget({ kubeconfig: actorPath, context, expectedServerFingerprint: hash(server) }, yaml);
  return yaml;
}

export function admissionCases(versions: Pins): AdmissionCase[] {
  const group = "postgresql.cnpg.io";
  const apiVersion = group + "/v1";
  const namespace = "lab-dedicated";
  const validCluster = {
    apiVersion,
    kind: "Cluster",
    metadata: { name: "admission-probe", namespace, labels: { "sentbase.io/request": "req-probe-01" } },
    spec: {
      instances: 1,
      enableSuperuserAccess: false,
      imageCatalogRef: { apiGroup: group, kind: "ClusterImageCatalog", name: catalogName, major: 18 },
      storage: { storageClass: "lab-local", size: "1Gi" },
      resources: { requests: { cpu: "100m", memory: "256Mi" }, limits: { cpu: "100m", memory: "512Mi" } },
      plugins: [{ name: pluginName, isWALArchiver: true, parameters: { barmanObjectName: "tenant-a" } }],
    },
  };
  const badShapeCluster = {
    ...structuredClone(validCluster),
    metadata: { ...validCluster.metadata, name: "bad-shape-probe" },
    spec: { ...validCluster.spec, enableSuperuserAccess: true, instances: 2 },
  };
  const { plugins: _physical, ...logicalSpec } = validCluster.spec;
  const policyConfigMap = {
    apiVersion: "v1",
    kind: "ConfigMap",
    metadata: { name: "cnpg-lab-policy", namespace },
    data: {
      maxInstances: "9",
      maxStorage: "64Gi",
      requirePhysicalBackup: "false",
    },
  };
  const objectStoreBase = {
    apiVersion: "barmancloud.cnpg.io/v1",
    kind: "ObjectStore",
    metadata: { name: "tenant-a", namespace },
    spec: {
      configuration: {
        destinationPath: "s3://cnpg-lab/tenant-a",
        endpointURL: "http://10.43.0.9:9000",
        s3AddressingStyle: "path",
        s3Credentials: {
          accessKeyId: { name: "archive-auth", key: "accessKeyId" },
          secretAccessKey: { name: "archive-auth", key: "secretAccessKey" },
        },
      },
    },
  };
  const serverNameCluster = {
    ...structuredClone(validCluster),
    metadata: { ...validCluster.metadata, name: "servername-override-probe" },
    spec: {
      ...validCluster.spec,
      plugins: [
        {
          name: pluginName,
          isWALArchiver: true,
          parameters: { barmanObjectName: "tenant-a", serverName: "foreign-server-override" },
        },
      ],
    },
  };
  const validRecoveryCluster = {
    apiVersion,
    kind: "Cluster",
    metadata: { name: "valid-recovery-probe", namespace: "lab-recovery", labels: { "sentbase.io/request": "req-recovery-00" } },
    spec: {
      instances: 1,
      enableSuperuserAccess: false,
      imageCatalogRef: { apiGroup: group, kind: "ClusterImageCatalog", name: catalogName, major: 18 },
      storage: { storageClass: "lab-local", size: "1Gi" },
      resources: { requests: { cpu: "100m", memory: "256Mi" }, limits: { cpu: "100m", memory: "512Mi" } },
      bootstrap: { recovery: { source: "dedicated", recoveryTarget: { targetTime: "2026-11-28T20:52:57.377790Z" } } },
      externalClusters: [
        {
          name: "dedicated",
          plugin: {
            name: pluginName,
            parameters: { barmanObjectName: "tenant-a", serverName: "dedicated" },
          },
        },
      ],
    },
  };
  const foreignRecoveryCluster = {
    apiVersion,
    kind: "Cluster",
    metadata: { name: "foreign-recovery-probe", namespace: "lab-recovery", labels: { "sentbase.io/request": "req-recovery-01" } },
    spec: {
      instances: 1,
      enableSuperuserAccess: false,
      imageCatalogRef: { apiGroup: group, kind: "ClusterImageCatalog", name: catalogName, major: 18 },
      storage: { storageClass: "lab-local", size: "1Gi" },
      resources: { requests: { cpu: "100m", memory: "256Mi" }, limits: { cpu: "100m", memory: "512Mi" } },
      bootstrap: { recovery: { source: "origin" } },
      externalClusters: [
        {
          name: "origin",
          barmanObjectStore: {
            destinationPath: "s3://cnpg-lab/tenant-b",
            s3Credentials: { inheritFromIAMRole: true },
          },
        },
      ],
    },
  };
  const d4Image = versions.images.find((i) => i.admission === "d4-admitted-python")!;
  const unapprovedTenantJob = {
    apiVersion: "batch/v1",
    kind: "Job",
    metadata: { name: "tenant-unapproved-job", namespace: admissionJobsNamespace },
    spec: { template: { spec: {
      automountServiceAccountToken: false,
      restartPolicy: "Never",
      containers: [{ name: "probe", image: d4Image.repository + "@" + d4Image.digest, command: ["pg_isready"] }],
    } } },
  };
  const operatorReconcileJob = {
    ...unapprovedTenantJob,
    metadata: {
      name: "operator-initdb-reconcile",
      namespace: admissionJobsNamespace,
      labels: { "cnpg.io/cluster": "admission-probe", "cnpg.io/jobRole": "initdb" },
    },
  };

  return [
    {
      id: "valid-gatekeeper-write",
      description: "Valid gatekeeper write accepted",
      actor: "gatekeeper",
      verb: "apply",
      namespace,
      object: validCluster,
      expectAllow: true,
      expectedPolicy: null,
      expectedMessage: null,
    },
    {
      id: "tenant-direct-write",
      description: "Tenant direct write denied",
      actor: "tenant",
      verb: "apply",
      namespace,
      object: { ...structuredClone(validCluster), metadata: { ...validCluster.metadata, name: "tenant-direct-probe" } },
      expectAllow: false,
      expectedPolicy: "cnpg-lab-writer",
      expectedMessage: "CNPG writer identity required",
    },
    ...logicalPoolNamespaces.flatMap((namespace, index): AdmissionCase[] => {
      const prefix = index === 0 ? "pool" : "shared-pool";
      const poolCluster = {
        ...validCluster,
        metadata: { ...validCluster.metadata, name: "pool-tenant-probe", namespace },
        spec: { ...logicalSpec, imageCatalogRef: { ...logicalSpec.imageCatalogRef, major: index === 0 ? 16 : 17 } },
      };
      return [
        {
          id: `${prefix}-shape-gatekeeper`,
          description: "Logical-only Cluster accepted for the gatekeeper",
          actor: "gatekeeper", verb: "apply", namespace, object: poolCluster,
          expectAllow: true, expectedPolicy: null, expectedMessage: null,
        },
        {
          id: `${prefix}-tenant-direct-write`,
          description: "Tenant direct write to the logical-only pool denied",
          actor: "tenant", verb: "apply", namespace, object: poolCluster,
          expectAllow: false, expectedPolicy: "cnpg-lab-writer", expectedMessage: "CNPG writer identity required",
        },
        {
          id: `${prefix}-physical-backup`,
          description: "Physical backup in the logical-only pool denied",
          actor: "gatekeeper", verb: "apply", namespace,
          object: {
            apiVersion, kind: "Backup", metadata: { name: "pool-backup-probe", namespace },
            spec: { cluster: { name: "pool-tenant-probe" }, method: "plugin", pluginConfiguration: { name: pluginName } },
          },
          expectAllow: false, expectedPolicy: "cnpg-lab-shape",
          expectedMessage: "Physical backups require the assigned cluster archive backend",
        },
      ];
    }),
    {
      id: "gatekeeper-bad-shape",
      description: "Bad shape from the gatekeeper denied",
      actor: "gatekeeper",
      verb: "apply",
      namespace,
      object: badShapeCluster,
      expectAllow: false,
      expectedPolicy: "cnpg-lab-shape",
      expectedMessage: "Instance cap exceeded",
    },
    {
      id: "tenant-policy-configmap-edit",
      description: "Policy ConfigMap edit by tenant denied",
      actor: "tenant",
      verb: "apply",
      namespace,
      object: policyConfigMap,
      expectAllow: false,
      expectedPolicy: "cnpg-lab-writer",
      expectedMessage: "CNPG writer identity required",
    },
    {
      id: "tenant-objectstore-edit",
      description: "ObjectStore edit by tenant denied",
      actor: "tenant",
      verb: "apply",
      namespace,
      object: objectStoreBase,
      expectAllow: false,
      expectedPolicy: "cnpg-lab-writer",
      expectedMessage: "CNPG writer identity required",
    },
    {
      id: "servername-override",
      description: "serverName override denied",
      actor: "gatekeeper",
      verb: "apply",
      namespace,
      object: serverNameCluster,
      expectAllow: false,
      expectedPolicy: "cnpg-lab-shape",
      expectedMessage: "Unexpected archive plugin or ObjectStore",
    },
    {
      id: "recovery-servername-source",
      description: "Recovery serverName equal to source accepted",
      actor: "gatekeeper",
      verb: "apply",
      namespace: "lab-recovery",
      object: validRecoveryCluster,
      expectAllow: true,
      expectedPolicy: null,
      expectedMessage: null,
    },
    {
      id: "foreign-prefix-recovery",
      description: "Recovery from a foreign prefix denied",
      actor: "gatekeeper",
      verb: "apply",
      namespace: "lab-recovery",
      object: foreignRecoveryCluster,
      expectAllow: false,
      expectedPolicy: "cnpg-lab-shape",
      expectedMessage: "External clusters require an assigned archive source",
    },
    {
      id: "job-unapproved-digest",
      description: "Job with a non-approved digest denied",
      actor: "tenant",
      verb: "apply",
      namespace: admissionJobsNamespace,
      object: unapprovedTenantJob,
      expectAllow: false,
      expectedPolicy: "cnpg-lab-job-images",
      expectedMessage: "Every container and init container requires an approved image digest",
    },
    {
      id: "operator-reconciliation",
      description: "Operator reconciliation unaffected",
      actor: "operator",
      verb: "apply",
      namespace: admissionJobsNamespace,
      object: operatorReconcileJob,
      expectAllow: true,
      expectedPolicy: null,
      expectedMessage: null,
    },
  ];
}

export function evaluateCaseOutcome(
  stage: AdmissionStage,
  testCase: AdmissionCase,
  status: number,
  stderr: string,
  now = new Date().toISOString(),
): AdmissionCaseReceipt {
  const policies = [...new Set(stderr.match(/\bcnpg-lab-(?:writer|shape|job-images)\b/g))];
  const policyMatch = policies[0] ?? null;
  const warned = status === 0 && (policyMatch !== null || /Warning:.*ValidatingAdmissionPolicy/i.test(stderr));
  const decision: AdmissionCaseReceipt["decision"] =
    status !== 0 ? "denied" : warned ? "warned" : "accepted";
  const expectedDecision: AdmissionCaseReceipt["expectedDecision"] = testCase.expectAllow
    ? "accepted"
    : stage === "warn"
      ? "warned"
      : "denied";
  const messageMatched =
    testCase.expectedMessage === null ? policyMatch === null : stderr.includes(testCase.expectedMessage);
  const policyMatched = policies.length <= 1 && policyMatch === testCase.expectedPolicy;
  const passed = decision === expectedDecision && policyMatched && messageMatched;
  if (!passed) {
    throw new Error(
      `Admission case ${testCase.id} (${stage}) failed: got decision=${decision} policies=${policies.join(",") || "none"}, expected decision=${expectedDecision} policy=${testCase.expectedPolicy ?? "none"}`,
    );
  }
  return {
    caseId: testCase.id,
    stage,
    actor: exerciseActors[testCase.actor],
    resource: {
      kind: testCase.object.kind,
      namespace: testCase.namespace,
      name: testCase.object.metadata.name,
    },
    decision,
    expectedDecision,
    matchedPolicy: policyMatch,
    matchedMessage: testCase.expectedMessage,
    passed: true,
    recordedAt: now,
  };
}

export interface AdmissionLabRunnerDeps {
  applyStage(stage: AdmissionStage, bundle: ReturnType<typeof admission>): Promise<void>;
  executeCase(testCase: AdmissionCase, stage: AdmissionStage): Promise<{ status: number; stderr: string }>;
  writeReceipt(filename: string, receipt: unknown): Promise<void>;
  now?: () => string;
}

export async function runAdmissionMatrix(versions: Pins, deps: AdmissionLabRunnerDeps) {
  const cases = admissionCases(versions);
  const receipts: AdmissionCaseReceipt[] = [];
  for (const stage of ["warn", "deny"] as const) {
    const bundle = admission(versions, stage, exerciseActors.operator);
    await deps.applyStage(stage, bundle);
    for (const testCase of cases) {
      const { status, stderr } = await deps.executeCase(testCase, stage);
      const receipt = evaluateCaseOutcome(stage, testCase, status, stderr, deps.now?.());
      receipts.push(receipt);
      await deps.writeReceipt(`admission-${stage}-${testCase.id}.json`, receipt);
    }
  }
  const summary = {
    stages: ["warn", "deny"] as const,
    totalCases: receipts.length,
    passedCases: receipts.filter((r) => r.passed).length,
    receipts,
  };
  await deps.writeReceipt("admission-summary.json", summary);
  return summary;
}

const exerciseRole = "cnpg-lab-admission-exercise";
const exerciseNamespaces = [admissionJobsNamespace, "lab-dedicated", ...logicalPoolNamespaces, "lab-recovery"];
export function labRbacManifests() {
  const namespaces = ["lab-control", ...exerciseNamespaces, "lab-moves", "cnpg-system"];
  const items: { kind: string; metadata: { name: string; namespace?: string }; [key: string]: unknown }[] = namespaces.map((name) => ({
    apiVersion: "v1",
    kind: "Namespace",
    metadata: { name, labels: { "kubernetes.io/metadata.name": name } },
  }));
  for (const identity of Object.values(exerciseActors)) {
    const [, , namespace, name] = identity.split(":");
    items.push({ apiVersion: "v1", kind: "ServiceAccount", metadata: { name: name!, namespace } });
  }
  const applyRule = (group: string, resource: string, existingName?: string) => ({
    apiGroups: [group], resources: [resource],
    ...(existingName ? { resourceNames: [existingName], verbs: ["get", "patch"] } : { verbs: ["get", "create", "patch"] }),
  });
  const cluster = applyRule("postgresql.cnpg.io", "clusters");
  const job = applyRule("batch", "jobs");
  for (const [namespace, actor, rules] of [
    ["lab-dedicated", "gatekeeper", [cluster]],
    ["lab-dedicated", "tenant", [cluster,
      applyRule("", "configmaps", "cnpg-lab-policy"), applyRule("barmancloud.cnpg.io", "objectstores", "tenant-a")]],
    [admissionJobsNamespace, "tenant", [job]],
    [admissionJobsNamespace, "operator", [job]],
    ...logicalPoolNamespaces.flatMap(namespace => [
      [namespace, "tenant", [cluster]],
      [namespace, "gatekeeper", [cluster, applyRule("postgresql.cnpg.io", "backups")]],
    ] as const),
    ["lab-recovery", "gatekeeper", [cluster]],
  ] as const) {
    const name = exerciseRole + "-" + actor;
    const apiGroup = "rbac.authorization.k8s.io";
    const [, , subjectNamespace, subjectName] = exerciseActors[actor].split(":");
    const metadata = { namespace, name };
    items.push(
      { apiVersion: apiGroup + "/v1", kind: "Role", metadata, rules },
      { apiVersion: apiGroup + "/v1", kind: "RoleBinding", metadata, roleRef: { apiGroup, kind: "Role", name },
        subjects: [{ kind: "ServiceAccount", namespace: subjectNamespace, name: subjectName }] },
    );
  }
  return items;
}

const dryRunGuard = "cnpg-lab-exercise-dry-run";
const canary = "cnpg-lab-exercise-canary";
const canaryNamespace = "lab-admission-canary";
const admissionPolicyNames = ["cnpg-lab-writer", "cnpg-lab-shape", "cnpg-lab-job-images"] as const;
const guardSpec = {
  failurePolicy: "Fail",
  matchConstraints: {
    resourceRules: ([
      ["postgresql.cnpg.io", ["clusters", "backups"]],
      ["", ["configmaps"]],
      ["barmancloud.cnpg.io", ["objectstores"]],
      ["batch", ["jobs"]],
    ] as const).map(([group, resources]) => ({
      apiGroups: [group], apiVersions: ["*"], resources, scope: "Namespaced",
      operations: ["CREATE", "UPDATE", "DELETE"],
    })),
  },
  matchConditions: [
    { name: "exercise-identity", expression: "request.userInfo.username in " + JSON.stringify(Object.values(exerciseActors)) },
    { name: "exercise-namespace", expression: "request.namespace in " + JSON.stringify([...exerciseNamespaces, canaryNamespace]) },
  ],
};
const dryRunValidation = "request.dryRun == true";
const guardRevision = hash(JSON.stringify([guardSpec, dryRunValidation]));
const guardMessage = "Admission exercise mutations require dry-run (" + guardRevision + ")";

export async function provisionAdmissionExerciseGuard(apply: (items: readonly object[]) => Promise<void>) {
  const apiVersion = "admissionregistration.k8s.io/v1";
  const metadata = { name: dryRunGuard };
  await apply([
    {
      apiVersion, kind: "ValidatingAdmissionPolicy", metadata,
      spec: { ...guardSpec, validations: [{ expression: dryRunValidation, message: guardMessage }] },
    },
    {
      apiVersion, kind: "ValidatingAdmissionPolicyBinding", metadata,
      spec: { policyName: dryRunGuard, validationActions: ["Deny"] },
    },
  ]);
}

export function admissionExercisePrerequisites() {
  const apiGroup = "rbac.authorization.k8s.io";
  const apiVersion = apiGroup + "/v1";
  const metadata = { name: canary, namespace: canaryNamespace };
  return [
    ...labRbacManifests().filter(item => item.kind === "Namespace" || item.kind === "ServiceAccount"),
    { apiVersion: "v1", kind: "Namespace", metadata: { name: canaryNamespace } },
    { apiVersion: "v1", kind: "ConfigMap", metadata },
    { apiVersion, kind: "Role", metadata,
      rules: [{ apiGroups: [""], resources: ["configmaps"], verbs: ["get", "patch"], resourceNames: [canary] }] },
    { apiVersion, kind: "RoleBinding", metadata, roleRef: { apiGroup, kind: "Role", name: canary },
      subjects: Object.values(exerciseActors).map(identity => {
        const [, , namespace, name] = identity.split(":");
        return { kind: "ServiceAccount", namespace, name };
      }) },
  ];
}

export async function installAdmissionExerciseRbac(apply: (items: readonly object[]) => Promise<void>,
  probe: (actor: ActorKey) => Promise<{ status: number; stderr: string }>, pause: (ms: number) => Promise<void> = sleep) {
  const denial = `ValidatingAdmissionPolicy '${dryRunGuard}' with binding '${dryRunGuard}' denied request: ${guardMessage}`;
  const pending = new Set(Object.keys(exerciseActors) as ActorKey[]);
  for (let attempt = 0; attempt < 12 && pending.size; attempt++) {
    if (attempt > 0) await pause(1000);
    await Promise.all([...pending].map(async actor => {
      const { status, stderr } = await probe(actor);
      if (status !== 0 && stderr.trim().endsWith(denial)) pending.delete(actor);
    }));
  }
  if (pending.size) throw Error("Admission exercise dry-run guard unverified");
  const receipt = { policy: dryRunGuard, revision: guardRevision, actors: Object.values(exerciseActors) };
  await apply(labRbacManifests().filter(item => item.kind === "Role" || item.kind === "RoleBinding"));
  return receipt;
}

export async function withAdmissionExercise(kube: (...args: string[]) => Promise<string>, exercise: () => Promise<void>) {
  const names = Object.keys(actors).map(actor => exerciseRole + "-" + actor);
  const ignore = "--ignore-not-found";
  async function cleanup() {
    // Include every previous namespaced grant and the legacy cluster-wide grant.
    await kube("delete", "clusterrolebinding", exerciseRole, ignore);
    for (const namespace of exerciseNamespaces)
      await kube("-n", namespace, "delete", "rolebinding", ...names, ignore);
    await kube("delete", "validatingadmissionpolicybinding", ...admissionPolicyNames, ignore);
    await kube("delete", "validatingadmissionpolicy", ...admissionPolicyNames, ignore);
    for (const namespace of exerciseNamespaces)
      await kube("-n", namespace, "delete", "role", ...names, ignore);
    await kube("delete", "clusterrole", exerciseRole, ignore);
  }
  await cleanup();
  try {
    await exercise();
  } finally {
    await cleanup();
  }
}

async function main() {
  const target = explicitTarget(process.argv.slice(2));
  await readGuard(target);
  await liveIdentity();
  await preflight();
  const versions = await pins();
  const scratch = await mkdtemp(join(dir, "admission-lab-"));
  async function applyList(items: readonly object[]) {
    const path = join(scratch, "apply.json");
    await preflight();
    await atomic(path, JSON.stringify({ apiVersion: "v1", kind: "List", items }));
    await runLabKubectl(target, ["apply", "--server-side", "--force-conflicts", "-f", path]);
  }
  await withAdmissionExercise((...cmd) => runLabKubectl(target, cmd), async () => {
    try {
      await runLabKubectl(target, ["get", "crd", "clusters.postgresql.cnpg.io", "objectstores.barmancloud.cnpg.io"]);
    } catch {
      await installReleases(target, false);
    }
    await provisionAdmissionExerciseGuard(applyList);
    await applyList(admissionExercisePrerequisites());
    await applyList([
      catalog(versions, "standard"),
      catalog(versions, "postgis"),
      ...backupFixtures(versions, "10.43.0.9").items,
    ]);
    const baseRaw = await readFile(config, "utf8");
    const actorConfigs: Record<ActorKey, string> = {
      gatekeeper: join(scratch, "kubeconfig-gatekeeper"),
      tenant: join(scratch, "kubeconfig-tenant"),
      operator: join(scratch, "kubeconfig-operator"),
    };
    for (const actor of Object.keys(actorConfigs) as ActorKey[]) {
      const [, , ns, sa] = exerciseActors[actor].split(":");
      const token = (await runLabKubectl(target, ["create", "token", sa!, "-n", ns!])).trim();
      const yaml = buildActorKubeconfig(baseRaw, actorConfigs[actor], token);
      await atomic(actorConfigs[actor], yaml);
    }

    async function runActor(actor: ActorKey, cmd: string[]) {
      guardKubectlCommand(cmd);
      await readGuard(target);
      await liveIdentity();
      const actorConfig = actorConfigs[actor];
      guardKubeTarget(
        { kubeconfig: actorConfig, context, expectedServerFingerprint: hash(server) },
        await readFile(actorConfig, "utf8"),
      );
      return new Promise<{ status: number; stderr: string }>(resolve => {
        execFile("kubectl", ["--kubeconfig", actorConfig, "--context", context, ...cmd],
          { env: childEnv, timeout: 60_000, maxBuffer: 2_000_000 },
          (error, _stdout, stderr) => resolve({ status: error ? 1 : 0, stderr: stderr ?? "" }));
      });
    }
    const guardReceipt = await installAdmissionExerciseRbac(applyList, actor => runActor(actor, [
      "-n", canaryNamespace, "patch", "configmap", canary, "--type=merge", "--request-timeout=5s",
      "-p", JSON.stringify({ metadata: { annotations: { "sentbase.io/exercise-canary": randomUUID() } } }),
    ]));
    await atomic(join(dir, "admission-exercise-guard.json"), JSON.stringify(guardReceipt, null, 2));

    await runAdmissionMatrix(versions, {
      async applyStage(stage, bundle) {
        if (stage === "warn") await applyList(bundle.items.filter(item => item.kind === "ConfigMap"));
        await applyList(bundle.items.filter(item => item.kind !== "ConfigMap"));
        await sleep(2000);
        console.log("Installed admission stage", stage);
      },
      async executeCase(testCase) {
        const manifestPath = join(scratch, `case-${testCase.id}.json`);
        await atomic(manifestPath, JSON.stringify(testCase.object));
        return runActor(testCase.actor, ["-n", testCase.namespace, "apply", "--dry-run=server", "-f", manifestPath]);
      },
      async writeReceipt(filename, receipt) {
        await atomic(join(dir, filename), JSON.stringify(receipt, null, 2));
      },
    });
  }).finally(() => rm(scratch, { recursive: true, force: true }));
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href)
  exclusive(() => withDefaultConfigStamp(main)).catch(fail);
