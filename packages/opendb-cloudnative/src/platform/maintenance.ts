import { dnsLabel } from "../contracts/request.js";
import type { ClockPort, ConditionalObjectPatch, KubeWritePort } from "../contracts/ports.js";

export const maxMaintenanceWindowMs = 60 * 60 * 1000;

interface MaintenanceCluster {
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
export function planMaintenanceWindow({
  cluster,
  start,
  end,
  reason,
  clock,
}: {
  cluster: MaintenanceCluster;
  start: string;
  end: string;
  reason: string;
  clock: ClockPort;
}) {
  const { name, namespace, uid, resourceVersion, annotations } = cluster.metadata;
  const from = instant(start),
    until = instant(end);
  const annotation = "opendb.io/maintenance-window";
  if (
    cluster.kind !== "Cluster" ||
    !dnsLabel.test(name) ||
    !dnsLabel.test(namespace) ||
    !uid ||
    !resourceVersion ||
    annotations === undefined ||
    cluster.spec.instances !== 1 ||
    cluster.spec.enablePDB === false ||
    annotations?.[annotation] !== undefined
  )
    throw new Error("Maintenance requires an observed, protected single-instance Cluster");
  const duration = Date.parse(until) - Date.parse(from);
  const now = clock.now().getTime();
  if (!Number.isFinite(now) || Date.parse(until) <= now || duration <= 0 || duration > maxMaintenanceWindowMs || !reason.trim())
    throw new Error("Expected a bounded, unexpired maintenance window and reason");
  const ref = { apiVersion: "postgresql.cnpg.io/v1", kind: "Cluster", namespace, name };
  const marker = JSON.stringify({ start: from, end: until, reason: reason.trim() });
  const path = "/metadata/annotations/opendb.io~1maintenance-window";
  const identity = { op: "test", path: "/metadata/uid", value: uid } as const;
  const pdb = "/spec/enablePDB";
  return {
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
        cluster.spec.enablePDB === undefined
          ? { op: "remove", path: pdb }
          : { op: "replace", path: pdb, value: true },
        { op: "remove", path },
      ] satisfies ConditionalObjectPatch["patch"],
    },
  };
}

export function applyMaintenanceStep(window: ReturnType<typeof planMaintenanceWindow>, phase: "relax" | "restore",
  ports: { clock: ClockPort; kubeWrite: Pick<KubeWritePort, "patch"> }) {
  const now = ports.clock.now().getTime();
  if (!Number.isFinite(now) || now < Date.parse(window[phase].at) ||
      (phase === "relax" && now >= Date.parse(window.relax.expiresAt)))
    throw new Error("Maintenance step outside its execution window");
  const { ref, patch } = window[phase];
  return ports.kubeWrite.patch({ ref, patch });
}
