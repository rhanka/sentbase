import { dnsLabel } from "../contracts/request.js";

interface MaintenanceCluster {
  kind: "Cluster";
  metadata: {
    name: string;
    namespace: string;
    uid: string;
    resourceVersion: string;
    annotations?: Record<string, string>;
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
}: {
  cluster: MaintenanceCluster;
  start: string;
  end: string;
  reason: string;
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
    cluster.spec.instances !== 1 ||
    cluster.spec.enablePDB === false ||
    annotations?.[annotation] !== undefined
  )
    throw new Error("Maintenance requires an observed, protected single-instance Cluster");
  if (from >= until || !reason.trim()) throw new Error("Expected an ordered maintenance window and reason");
  const ref = { apiVersion: "postgresql.cnpg.io/v1", kind: "Cluster", namespace, name };
  const marker = JSON.stringify({ start: from, end: until, reason: reason.trim() });
  const path = "/metadata/annotations/opendb.io~1maintenance-window";
  const identity = { op: "test", path: "/metadata/uid", value: uid };
  const pdb = "/spec/enablePDB";
  return {
    ref,
    reason: reason.trim(),
    relax: {
      at: from,
      expiresAt: until,
      patch: [
        identity,
        { op: "test", path: "/metadata/resourceVersion", value: resourceVersion },
        ...(annotations ? [] : [{ op: "add", path: "/metadata/annotations", value: {} }]),
        { op: "add", path, value: marker },
        { op: "add", path: pdb, value: false },
      ],
    },
    restore: {
      at: until,
      patch: [
        identity,
        { op: "test", path, value: marker },
        { op: "test", path: pdb, value: false },
        cluster.spec.enablePDB === undefined
          ? { op: "remove", path: pdb }
          : { op: "replace", path: pdb, value: true },
        { op: "remove", path },
      ],
    },
  };
}
