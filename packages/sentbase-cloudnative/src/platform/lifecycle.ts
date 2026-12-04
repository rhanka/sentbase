import { digest, isDigest, namedRef } from "../contracts/outcome.js";
import type {
  ConditionalObjectChange, ConditionalObjectDelete, ConditionalObjectPatch, NamedRef, PatchOperation, SafeObservation, UidAndVersion,
} from "../contracts/ports.js";
import { dnsLabel } from "../contracts/request.js";
import { physicalBackupSpec } from "./backup.js";
import { isolationPolicyVersion, matchesPolicyInventory } from "./isolation.js";
import type { PolicyInstallation } from "./policy-installation.js";
import type { ClusterTarget } from "./render.js";

export type LifecycleChange =
  | { verb: "apply"; change: ConditionalObjectChange }
  | { verb: "patch"; change: ConditionalObjectPatch }
  | { verb: "delete"; change: ConditionalObjectDelete; podLabels?: Record<string, string> };
export function lifecyclePlanDigest(action: string, steps: LifecycleChange[], evidenceHash?: string) {
  const usesIsolation = steps.some(step => step.verb === "apply" && ["Cluster", "NetworkPolicy"].includes(step.change.object.kind));
  const inputs = [action, steps, evidenceHash];
  return digest(usesIsolation ? [isolationPolicyVersion, ...inputs] : inputs);
}
export function lifecycle(action: string, steps: LifecycleChange[], evidenceHash?: string) {
  return { action, steps, evidenceHash, planDigest: lifecyclePlanDigest(action, steps, evidenceHash) };
}
export type LifecyclePlan = ReturnType<typeof lifecycle>;
export function planBackupTrigger(target: Pick<ClusterTarget, "name" | "namespace" | "assignedStore">, backupName: string) {
  if (!dnsLabel.test(backupName)) throw new Error("Invalid backup name");
  return lifecycle("backup-trigger", [{ verb: "apply", change: { expected: "absent", object: {
    apiVersion: "postgresql.cnpg.io/v1", kind: "Backup",
    metadata: { name: backupName, namespace: target.namespace, labels: { "cnpg.io/cluster": target.name } },
    spec: physicalBackupSpec(target),
  } } }]);
}
export interface ObservedTarget<K extends string = string> {
  ref: NamedRef & { kind: K };
  expected: UidAndVersion;
}
function observed({ ref, expected }: ObservedTarget) {
  return dnsLabel.test(ref.namespace) && dnsLabel.test(ref.name) && !!expected.uid && !!expected.resourceVersion;
}
export function planScheduleSuspend(schedule: ObservedTarget<"ScheduledBackup">, suspend: boolean) {
  if (!observed(schedule) || schedule.ref.kind !== "ScheduledBackup" || typeof suspend !== "boolean")
    throw new Error("Expected an observed backup schedule");
  const { ref, expected } = schedule;
  return lifecycle(suspend ? "schedule-suspend" : "schedule-resume", [{ verb: "patch", change: {
    ref: namedRef(ref), patch: [
      { op: "test", path: "/metadata/uid", value: expected.uid },
      { op: "test", path: "/metadata/resourceVersion", value: expected.resourceVersion },
      { op: "add", path: "/spec/suspend", value: suspend },
    ],
  } }]);
}

export interface TeardownTarget {
  cluster: ObservedTarget<"Cluster">;
  approvedObjects: readonly ObservedTarget[];
  // Retain the trusted installer's current receipt after provisioning or updating isolation.
  policyInstallation: PolicyInstallation;
}
function teardown(action: string, { cluster, approvedObjects, policyInstallation }: TeardownTarget, evidence: string) {
  if (!isDigest(evidence) || cluster.ref.kind !== "Cluster" || !observed(cluster))
    throw new Error("Expected scoped evidence and an observed Cluster");
  const policies = policyInstallation?.policies;
  if (!policies || !isDigest(policyInstallation.planDigest) ||
      !matchesPolicyInventory(cluster.ref, action === "scratch-teardown", policies) ||
      approvedObjects.filter(({ ref }) => ref.kind === "NetworkPolicy").length !== policies.length)
    throw new Error("Expected the complete installed NetworkPolicy inventory");
  const seen = new Set<string>();
  let includesCluster = false;
  const steps: LifecycleChange[] = [];
  // Stop the Cluster before retiring approved Jobs so it cannot replace them.
  const order = ["ScheduledBackup", "Backup", "Database", "Cluster", "Job", "NetworkPolicy"];
  for (const { ref, expected } of [...approvedObjects].sort((a, b) =>
    order.indexOf(a.ref.kind) - order.indexOf(b.ref.kind) || a.ref.name.localeCompare(b.ref.name))) {
    const key = ref.kind + "/" + ref.name;
    if (!observed({ ref, expected }) || ref.namespace !== cluster.ref.namespace || seen.has(key))
      throw new Error("Invalid approved teardown object");
    seen.add(key);
    if (ref.kind === "Cluster") {
      if (ref.name !== cluster.ref.name || expected.uid !== cluster.expected.uid ||
          expected.resourceVersion !== cluster.expected.resourceVersion) throw new Error("Cluster revision mismatch");
      includesCluster = true;
    } else if (!order.includes(ref.kind)) {
      throw new Error("Object outside gatekeeper teardown");
    }
    const change: ConditionalObjectDelete = {
      ref: namedRef(ref), expected: { ...expected },
      propagationPolicy: ref.kind === "Job" ? "Foreground" : "Orphan",
    };
    if (ref.kind === "NetworkPolicy") {
      const entry = policies.find(policy => policy.ref.name === ref.name);
      if (entry?.uid !== expected.uid || entry.resourceVersion !== expected.resourceVersion)
        throw new Error("NetworkPolicy revision is outside the installed inventory");
      steps.push({ verb: "delete", change, podLabels: { ...entry.podLabels } });
    } else {
      steps.push({ verb: "delete", change });
    }
  }
  if (!includesCluster) throw new Error("Cluster missing from approved objects");
  return lifecycle(action, steps, evidence);
}
export function planScratchTeardown(input: TeardownTarget & { drillEvidenceHash: string }) {
  return teardown("scratch-teardown", input, input.drillEvidenceHash);
}
export function planRetirement(input: TeardownTarget & { acceptanceEvidenceHash: string }) {
  return teardown("retirement", input, input.acceptanceEvidenceHash);
}

function clusterPatch(action: string, cluster: SafeObservation, changes: PatchOperation[]) {
  if (cluster.ref.kind !== "Cluster" || !observed({ ref: cluster.ref, expected: cluster }))
    throw new Error("Expected an observed Cluster revision");
  return lifecycle(action, [{ verb: "patch", change: { ref: namedRef(cluster.ref), patch: [
    { op: "test", path: "/metadata/uid", value: cluster.uid },
    { op: "test", path: "/metadata/resourceVersion", value: cluster.resourceVersion },
    ...changes,
  ] } }]);
}

export interface WriterLogin {
  name: string;
  // Approved pre-fence limit, including absence. Retain for the matching unfence.
  connectionLimit?: number;
}
export function planRoleFence(cluster: SafeObservation, writers: readonly WriterLogin[], fence: boolean) {
  const roles = cluster.managedRoles;
  if (!roles || !writers.length || new Set(writers.map(w => w.name)).size !== writers.length)
    throw new Error("Expected observed managed roles and distinct app writers");
  const changes: PatchOperation[] = [];
  for (const { name, connectionLimit } of writers) {
    const index = roles.findIndex(role => role.name === name);
    const preFence = connectionLimit ?? -1;
    const observedLimit = roles[index]?.connectionLimit ?? -1;
    if (index < 0 || roles.filter(r => r.name === name).length !== 1 || !/^[a-z][a-z0-9_]{0,62}$/.test(name) ||
        /_ro$/.test(name) || (connectionLimit !== undefined &&
          (!Number.isSafeInteger(connectionLimit) || connectionLimit < -1 || connectionLimit === 0)) ||
        observedLimit !== (fence ? preFence : 0))
      throw new Error("Unexpected writer role or connection limit");
    const path = "/spec/managed/roles/" + index;
    changes.push({ op: "test", path: path + "/name", value: name });
    changes.push(!fence && connectionLimit === undefined ? { op: "remove", path: path + "/connectionLimit" } :
      { op: "add", path: path + "/connectionLimit", value: fence ? 0 : preFence });
  }
  return clusterPatch(fence ? "role-fence" : "role-unfence", cluster, changes);
}

export function planHibernation(cluster: SafeObservation, hibernate: boolean) {
  // CNPG hibernate/resume behavior, PVC retention and released requests remain unverified on the pinned lab.
  const annotations = cluster.annotations;
  if (annotations === undefined) throw new Error("Expected observed Cluster annotations");
  const value = hibernate ? "on" : "off";
  const change: PatchOperation = annotations === null
    ? { op: "add", path: "/metadata/annotations", value: { "cnpg.io/hibernation": value } }
    : { op: "add", path: "/metadata/annotations/cnpg.io~1hibernation", value };
  return clusterPatch(hibernate ? "hibernate" : "resume", cluster, [change]);
}
