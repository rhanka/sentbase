import { dnsLabel } from "../contracts/request.js";
import { digest, namedRef, outcome } from "../contracts/outcome.js";
import { ConditionalWriteConflict } from "../contracts/ports.js";
import type { ClockPort, ConditionalObjectPatch, ExecutionOutcome, KubeWritePort, Operation, SafeObservation, ScopedCallerContext } from "../contracts/ports.js";

export const maxMaintenanceWindowMs = 60 * 60 * 1000;

export interface MaintenanceCluster {
  kind: "Cluster";
  metadata: {
    name: string;
    namespace: string;
    uid: string;
    resourceVersion: string;
    annotations: Readonly<Record<string, string>> | null;
  };
  spec: { instances: number; enablePDB?: boolean };
}
function instant(input: string) {
  if (
    !/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,3})?(?:Z|[+-]\d\d:\d\d)$/.test(input) ||
    !Number.isFinite(Date.parse(input)) ||
    new Date(input.slice(0, 10) + "T00:00:00Z").toISOString().slice(0, 10) !== input.slice(0, 10)
  )
    throw new Error("Expected a dated maintenance instant with timezone");
  return new Date(input).toISOString();
}
export interface MaintenanceWindowInput {
  cluster: SafeObservation | MaintenanceCluster;
  start: string;
  end: string;
  reason: string;
  clock: ClockPort;
}
export function planMaintenanceWindow({
  cluster,
  start,
  end,
  reason,
  clock,
}: MaintenanceWindowInput) {
  const observation = "ref" in cluster ? cluster : {
    ref: { name: cluster.metadata.name, namespace: cluster.metadata.namespace, kind: cluster.kind },
    ...cluster.metadata, ...cluster.spec,
  };
  const { uid, resourceVersion, annotations, instances, enablePDB } = observation;
  const { name, namespace, kind } = observation.ref;
  const from = instant(start),
    until = instant(end);
  const annotation = "sentbase.io/maintenance-window";
  if (
    kind !== "Cluster" ||
    !dnsLabel.test(name) ||
    !dnsLabel.test(namespace) ||
    !uid ||
    !resourceVersion ||
    annotations === undefined ||
    instances !== 1 ||
    enablePDB === false ||
    annotations?.[annotation] !== undefined
  )
    throw new Error("Maintenance requires an observed, protected single-instance Cluster");
  const duration = Date.parse(until) - Date.parse(from);
  const now = clock.now().getTime();
  if (!Number.isFinite(now) || Date.parse(until) <= now || duration <= 0 || duration > maxMaintenanceWindowMs || !reason.trim())
    throw new Error("Expected a bounded, unexpired maintenance window and reason");
  const ref = { apiVersion: "postgresql.cnpg.io/v1", kind: "Cluster", namespace, name };
  const marker = JSON.stringify({ start: from, end: until, reason: reason.trim() });
  const path = "/metadata/annotations/sentbase.io~1maintenance-window";
  const identity = { op: "test", path: "/metadata/uid", value: uid } as const;
  const pdb = "/spec/enablePDB";
  const steps = {
    ref,
    reason: reason.trim(),
    relax: {
      ref,
      at: from,
      expiresAt: until,
      patch: [
        identity,
        { op: "test", path: "/metadata/resourceVersion", value: resourceVersion },
        annotations === null
          ? { op: "add", path: "/metadata/annotations", value: { [annotation]: marker } }
          : { op: "add", path, value: marker },
        { op: "add", path: pdb, value: false },
      ] satisfies ConditionalObjectPatch["patch"],
    },
    restore: {
      ref,
      at: until,
      patch: [
        identity,
        { op: "test", path, value: marker },
        { op: "test", path: pdb, value: false },
        enablePDB === undefined
          ? { op: "remove", path: pdb }
          : { op: "replace", path: pdb, value: true },
        { op: "remove", path },
      ] satisfies ConditionalObjectPatch["patch"],
    },
  };
  return { ...steps, planDigest: digest(steps) };
}

export async function applyMaintenanceStep(window: ReturnType<typeof planMaintenanceWindow>, phase: "relax" | "restore",
  ports: { clock: ClockPort; kubeWrite: Pick<KubeWritePort, "patch"> },
  context: ScopedCallerContext & Operation): Promise<ExecutionOutcome> {
  const { planDigest, ...steps } = structuredClone(window);
  const stepId = "maintenance-" + phase;
  const refuse = () => outcome(context, stepId, "refused");
  if (context.planDigest !== planDigest || digest(steps) !== planDigest ||
      !context.allowedNamespaces.includes(steps.ref.namespace)) return refuse();
  const now = ports.clock.now().getTime();
  // restore.at is the deadline. An overdue restore must still be able to reinstate protection.
  if (!Number.isFinite(now) || now < Date.parse(steps.relax.at) ||
      (phase === "relax" && now >= Date.parse(steps.relax.expiresAt))) return refuse();
  const { ref, patch } = steps[phase];
  try {
    const { uid, resourceVersion, disposition } = await ports.kubeWrite.patch({ ref, patch });
    const state = !uid || !resourceVersion || disposition === "pending" ? "partial" : disposition;
    return outcome(context, stepId, state, [namedRef(ref)], uid && resourceVersion ? [digest([uid, resourceVersion])] : []);
  } catch (error) {
    return outcome(context, stepId, error instanceof ConditionalWriteConflict ? "refused" : "failed");
  }
}
