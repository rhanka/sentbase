import { expect, it, vi } from "vitest";
import {
  InsufficientQuota,
  plan,
  planMaintenanceWindow,
  preflightQuota,
  quotaSnapshot,
  type NamespaceResourceQuota,
} from "@sentropic/opendb-cloudnative/platform";
import { tenantJobRequests } from "@sentropic/opendb-cloudnative/tenant";
import { policy, quota, request, zero } from "./fixtures.js";

const Mi = 1024 ** 2,
  Gi = 1024 ** 3;
const r = {
  ...request(),
  size: { cpuRequest: "100m", memoryRequest: "256Mi", memoryLimit: "512Mi", storage: "1Gi" },
  migration: { method: "dump-restore", from: "old" },
};
const source = {
  state: "planned",
  capacity: { pods: 1, pvcs: 1, cpuMillis: 100, memoryBytes: 256 * Mi, storageBytes: Gi },
} as const;
const resources: NamespaceResourceQuota = {
  metadata: { namespace: "geo-preprod" },
  status: {
    hard: { pods: "8", persistentvolumeclaims: "4", "requests.cpu": "1", "requests.memory": "2Gi" },
    used: { pods: "5", persistentvolumeclaims: "0", "requests.cpu": "750m", "requests.memory": "1472Mi" },
  },
};
it("accounts for the two live instances and their move client at the 8-pod / 2-PVC peak", () => {
  const snapshot = quotaSnapshot(resources);
  expect(tenantJobRequests).toEqual({ cpu: "50m", memory: "64Mi" });
  const planned = plan(r, policy(), resources, source);
  expect(planned.quota.peak).toEqual({
    pods: 8,
    pvcs: 2,
    cpuMillis: 1000,
    memoryBytes: 2 * Gi,
    storageBytes: 2 * Gi,
  });
  expect(planned.quota.delta).toEqual({
    pods: 3,
    pvcs: 2,
    cpuMillis: 250,
    memoryBytes: 576 * Mi,
    storageBytes: 2 * Gi,
  });
  expect(planned.quota.shortfall).toEqual(zero);
  expect(planned.required).toEqual(planned.quota.delta);
  const existing = {
    ...snapshot,
    used: { pods: 6, pvcs: 1, cpuMillis: 850, memoryBytes: 1728 * Mi, storageBytes: Gi },
  };
  const allocated = plan(r, policy(), existing, { ...source, state: "in-use" });
  expect(allocated.peak).toEqual(planned.peak);
  expect(allocated.quota.delta.pods).toBe(2);
  expect(plan(r, policy(), snapshot, { state: "external" }).quota.delta.pvcs).toBe(1);
  expect(() => plan(r, policy(), snapshot)).toThrow(/Move preflight/);
});
it("charges only the move client when both instances already consume the namespace quota", () => {
  const existing = { state: "in-use", capacity: source.capacity } as const;
  const usage = quota();
  usage.used = { pods: 7, pvcs: 2, cpuMillis: 950, memoryBytes: 960 * Mi, storageBytes: 2 * Gi };
  expect(preflightQuota(usage, usage.namespace, existing, existing)).toMatchObject({
    delta: { ...zero, pods: 1, cpuMillis: 50, memoryBytes: 64 * Mi },
    peak: { pods: 8, pvcs: 2, cpuMillis: 1000, memoryBytes: Gi, storageBytes: 2 * Gi },
  });
  expect(() => preflightQuota({ ...usage, used: zero }, usage.namespace, existing, existing)).toThrow(
    /missing/,
  );
});
it("reports every exact shortage on a fully used 8-pod / 4-PVC tenant quota before apply", () => {
  const snapshot = quotaSnapshot({
    ...resources,
    status: { ...resources.status, used: resources.status.hard },
  });
  const apply = vi.fn();
  let error: unknown;
  try {
    plan(r, policy(), snapshot, { ...source, state: "in-use" }).changes.forEach(apply);
  } catch (e) {
    error = e;
  }
  expect(error).toBeInstanceOf(InsufficientQuota);
  expect((error as InsufficientQuota).report).toMatchObject({
    peak: { pods: 10, pvcs: 5, cpuMillis: 1150, memoryBytes: 2 * Gi + 320 * Mi },
    shortfall: { pods: 2, pvcs: 1, cpuMillis: 150, memoryBytes: 320 * Mi, storageBytes: 0 },
  });
  expect(apply).not.toHaveBeenCalled();
  expect(() => quotaSnapshot({ ...resources, status: { ...resources.status, used: {} } })).toThrow(/Missing/);
  expect(() => plan(r, policy(), { ...resources, spec: { hard: { pods: "7" } } }, source)).toThrow(/stale/);
});
const cluster = {
  ...plan(request(), policy(), quota()).cluster,
  metadata: { name: "geo", namespace: "geo-preprod", uid: "observed-uid", resourceVersion: "42" },
};
const window = {
  cluster,
  start: "2026-12-01T03:00:00Z",
  end: "2026-12-01T03:30:00Z",
  reason: "Drain worker 2",
};
it.each([undefined, true])(
  "pairs an explicit relaxation with a guarded restoration of enablePDB=%s",
  (enablePDB) => {
    const result = planMaintenanceWindow({
      ...window,
      cluster: { ...cluster, spec: { ...cluster.spec, enablePDB } },
    });
    expect(result.ref).toMatchObject({ kind: "Cluster", namespace: "geo-preprod", name: "geo" });
    expect(result.relax.at).toBe("2026-12-01T03:00:00.000Z");
    expect(result.restore.at).toBe(result.relax.expiresAt);
    expect(result.relax.patch).toContainEqual({ op: "add", path: "/spec/enablePDB", value: false });
    expect(result.relax.patch).toContainEqual({ op: "test", path: "/metadata/resourceVersion", value: "42" });
    expect(result.restore.patch).toContainEqual(
      enablePDB === undefined
        ? { op: "remove", path: "/spec/enablePDB" }
        : { op: "replace", path: "/spec/enablePDB", value: true },
    );
    expect(result.restore.patch).toContainEqual(
      expect.objectContaining({ op: "test", value: expect.stringContaining(window.reason) }),
    );
    expect(cluster.spec).not.toHaveProperty("enablePDB");
  },
);
it.each([
  { reason: " " },
  { start: "03:00" },
  { start: "2026-11-31T03:00:00Z" },
  { end: window.start },
  { cluster: { ...cluster, spec: { instances: 2 } } },
  { cluster: { ...cluster, spec: { instances: 1, enablePDB: false } } },
])("refuses an inapplicable maintenance window %j", (change) => {
  expect(() => planMaintenanceWindow({ ...window, ...change })).toThrow();
});
