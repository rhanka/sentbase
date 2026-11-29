import { digest, isDigest, namedRef } from "../contracts/outcome.js";
import type {
  ConditionalObjectChange, ConditionalObjectDelete, ConditionalObjectPatch, NamedRef, UidAndVersion,
} from "../contracts/ports.js";
import { dnsLabel } from "../contracts/request.js";
import { physicalBackupSpec } from "./backup.js";
import type { ClusterTarget } from "./render.js";

export type LifecycleChange =
  | { verb: "apply"; change: ConditionalObjectChange }
  | { verb: "patch"; change: ConditionalObjectPatch }
  | { verb: "delete"; change: ConditionalObjectDelete };
function lifecycle(action: string, steps: LifecycleChange[], evidenceHash?: string) {
  return { action, steps, evidenceHash, planDigest: digest([action, steps, evidenceHash]) };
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
}
function teardown(action: string, { cluster, approvedObjects }: TeardownTarget, evidence: string) {
  if (!isDigest(evidence) || cluster.ref.kind !== "Cluster" || !observed(cluster))
    throw new Error("Expected scoped evidence and an observed Cluster");
  const seen = new Set<string>();
  let includesCluster = false;
  const steps: LifecycleChange[] = [];
  for (const { ref, expected } of approvedObjects) {
    const key = ref.kind + "/" + ref.name;
    if (!observed({ ref, expected }) || ref.namespace !== cluster.ref.namespace || seen.has(key))
      throw new Error("Invalid approved teardown object");
    seen.add(key);
    if (ref.kind === "Cluster") {
      if (ref.name !== cluster.ref.name || expected.uid !== cluster.expected.uid ||
          expected.resourceVersion !== cluster.expected.resourceVersion) throw new Error("Cluster revision mismatch");
      includesCluster = true;
    } else if (!["Database", "ScheduledBackup", "Backup", "NetworkPolicy"].includes(ref.kind)) {
      throw new Error("Object outside gatekeeper teardown");
    }
    steps.push({ verb: "delete", change: { ref: namedRef(ref), expected: { ...expected }, propagationPolicy: "Orphan" } });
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
