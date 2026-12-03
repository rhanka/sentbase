import { digest, namedRef, outcome } from "./outcome.js";
import type { KubeReadPort, NamedRef, Operation, ProjectedResourceRef, SafeObservation } from "./ports.js";

type Ref<K extends ProjectedResourceRef["kind"]> = NamedRef & { kind: K };
function condition(observed: SafeObservation, type: string): boolean | null {
  const status = observed.conditions.find(c => c.type === type)?.status;
  return status === "True" ? true : status === "False" ? false : null;
}
function instant(value?: string) {
  return value && Number.isFinite(Date.parse(value)) ? new Date(value).toISOString() : null;
}
function revision({ uid, resourceVersion }: SafeObservation) {
  if (!uid || !resourceVersion) throw new Error("Missing observed revision");
  return { uid, resourceVersion };
}
async function read<K extends "Cluster" | "Database", T>(port: Pick<KubeReadPort, "observe">, kind: K, ref: Ref<K>,
  operation: Operation | undefined, project: (obj: SafeObservation) => Promise<{ status: T; objects: readonly SafeObservation[] }>) {
  const step = "read-" + kind.toLowerCase() + "-status";
  const id = digest([step, namedRef(ref)]);
  const op = operation ?? { operationId: id, planDigest: id };
  try {
    if (ref.kind !== kind) throw new Error("Incorrect projection");
    const obj = await port.observe(ref);
    if (!obj || obj.ref.kind !== kind || ref.namespace !== obj.ref.namespace || ref.name !== obj.ref.name)
      throw new Error("Unexpected observed resource");
    const { status, objects } = await project(obj);
    return { observation: status, execution: outcome(op, step, "observed",
      objects.map(o => namedRef(o.ref)), objects.map(o => digest(revision(o)))) };
  } catch {
    return { observation: null, execution: outcome(op, step, "failed") };
  }
}

export function readDatabaseStatus(port: Pick<KubeReadPort, "observe">, ref: Ref<"Database">, op?: Operation) {
  return read(port, "Database", ref, op, async obj => ({
    objects: [obj],
    status: { ref: namedRef(ref), ...revision(obj), applied: obj.applied ?? null, ready: condition(obj, "Ready") ?? obj.applied ?? null },
  }));
}
export function readClusterStatus(port: Pick<KubeReadPort, "observe" | "list">, ref: Ref<"Cluster">, op?: Operation) {
  return read(port, "Cluster", ref, op, async obj => {
    async function members(kind: "Backup" | "ScheduledBackup" | "Pod") {
      const rows = await port.list({ kind, namespace: ref.namespace, labels: { "cnpg.io/cluster": ref.name,
        ...(kind === "Pod" && { "cnpg.io/podRole": "instance" }) } });
      if (rows.some(r => r.ref.kind !== kind || r.ref.namespace !== ref.namespace || r.clusterName !== ref.name))
        throw new Error("Unexpected cluster member");
      return rows;
    }
    const [backups, schedules, pods] = await Promise.all([members("Backup"), members("ScheduledBackup"), members("Pod")]);
    const successful = [instant(obj.lastSuccessfulBackup),
      ...backups.filter(b => b.phase === "completed").map(b => instant(b.stoppedAt))].filter(t => t !== null).sort();
    return {
      objects: [obj, ...backups, ...schedules, ...pods],
      status: {
        ref: namedRef(ref), ...revision(obj), ready: condition(obj, "Ready"),
        archiveHealthy: condition(obj, "ContinuousArchiving"),
        lastSuccessfulBackup: successful.at(-1) ?? null,
        earliestRecoveryTime: instant(obj.firstRecoverabilityPoint),
        schedules: schedules.map(s => ({ ref: namedRef(s.ref), suspended: s.suspended ?? null })),
        instances: pods.map(p => ({ ref: namedRef(p.ref), ready: condition(p, "Ready") })),
      },
    };
  });
}
