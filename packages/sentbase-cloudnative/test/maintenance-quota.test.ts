import { expect, it, vi } from "vitest";
import {
  ConditionalWriteConflict,
  InsufficientQuota,
  applyMaintenanceStep,
  maxMaintenanceWindowMs,
  plan,
  planMaintenanceWindow,
  preflightQuota,
  quotaSnapshot,
  type MaintenanceCluster,
  type MaintenanceWindowInput,
  type NamespaceResourceQuota,
} from "@sentropic/sentbase-cloudnative/platform";
import { tenantJobRequests } from "@sentropic/sentbase-cloudnative/tenant";
import type { KubeWritePort, SafeObservation } from "@sentropic/sentbase-cloudnative/contracts";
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
  capacity: { pods: 1, pvcs: 1, cpuMillis: 100, memoryBytes: 256 * Mi, storageBytes: Gi, cpuLimitMillis: 100, memoryLimitBytes: 512 * Mi },
} as const;
const resources: NamespaceResourceQuota = {
  metadata: { namespace: "geo-preprod" },
  status: {
    hard: { pods: "9", persistentvolumeclaims: "4", "requests.cpu": "1.1", "requests.memory": "2200Mi" },
    used: { pods: "5", persistentvolumeclaims: "0", "requests.cpu": "750m", "requests.memory": "1472Mi" },
  },
};
it("reserves both planned instances, the initdb pod and the move client", () => {
  const snapshot = quotaSnapshot(resources);
  expect(tenantJobRequests).toEqual({ cpu: "50m", memory: "64Mi" });
  const planned = plan(r, policy(), resources, source);
  expect(planned.quota.peak).toEqual({
    pods: 9,
    pvcs: 2,
    cpuMillis: 1030,
    memoryBytes: 2080 * Mi,
    cpuLimitMillis: 950,
    memoryLimitBytes: 1536 * Mi,
    storageBytes: 2 * Gi,
  });
  expect(planned.quota.delta).toEqual({
    pods: 4,
    pvcs: 2,
    cpuMillis: 280,
    memoryBytes: 608 * Mi,
    cpuLimitMillis: 950,
    memoryLimitBytes: 1536 * Mi,
    storageBytes: 2 * Gi,
  });
  expect(planned.quota.shortfall).toEqual(zero);
  expect(planned.required).toEqual(planned.quota.delta);
  const existing = {
    ...snapshot,
    used: { pods: 6, pvcs: 1, cpuMillis: 850, memoryBytes: 1728 * Mi, storageBytes: Gi, cpuLimitMillis: 100, memoryLimitBytes: 512 * Mi },
  };
  const allocated = plan(r, policy(), existing, { ...source, state: "in-use" });
  expect(allocated.peak).toEqual(planned.peak);
  expect(allocated.quota.delta.pods).toBe(3);
  expect(plan(r, policy(), snapshot, { state: "external" }).quota.delta.pvcs).toBe(1);
  expect(() => plan(r, policy(), snapshot)).toThrow(/Move preflight/);
});
it("charges only the move client when both instances already consume the namespace quota", () => {
  const existing = { state: "in-use", capacity: source.capacity } as const;
  const usage = quota();
  usage.used = { pods: 7, pvcs: 2, cpuMillis: 950, memoryBytes: 960 * Mi, storageBytes: 2 * Gi };
  expect(preflightQuota(usage, usage.namespace, existing, existing)).toMatchObject({
    delta: { ...zero, pods: 1, cpuMillis: 50, memoryBytes: 64 * Mi, cpuLimitMillis: 250, memoryLimitBytes: 256 * Mi },
    peak: { pods: 8, pvcs: 2, cpuMillis: 1000, memoryBytes: Gi, storageBytes: 2 * Gi },
  });
  expect(() => preflightQuota({ ...usage, used: zero }, usage.namespace, existing, existing)).toThrow(
    /missing/,
  );
});
it("reports every shortage on a fully used tenant quota before apply", () => {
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
    peak: { pods: 12, pvcs: 5, cpuMillis: 1280, memoryBytes: 2200 * Mi + 352 * Mi },
    shortfall: { pods: 3, pvcs: 1, cpuMillis: 180, memoryBytes: 352 * Mi, storageBytes: 0 },
  });
  expect(apply).not.toHaveBeenCalled();
  expect(() => quotaSnapshot({ ...resources, status: { ...resources.status, used: {} } })).toThrow(/Missing/);
  expect(() => plan(r, policy(), { ...resources, spec: { hard: { pods: "7" } } }, source)).toThrow(/stale/);
});
const cluster: MaintenanceCluster = {
  ...plan(request(), policy(), quota()).cluster,
  metadata: { name: "geo", namespace: "geo-preprod", uid: "observed-uid", resourceVersion: "42", annotations: { "cnpg.io/existing": "untouched" } },
};
const observedCluster: SafeObservation = {
  ref: { kind: "Cluster", namespace: "geo-preprod", name: "geo" },
  uid: "observed-uid",
  resourceVersion: "42",
  conditions: [{ type: "Ready", status: "True" }],
  annotations: { "cnpg.io/existing": "untouched" },
  instances: 1,
};
const window: MaintenanceWindowInput = {
  clock: { now: () => new Date("2026-12-01T02:55:00Z") },
  cluster,
  start: "2026-12-01T03:00:00Z",
  end: "2026-12-01T03:30:00Z",
  reason: "Drain worker 2",
};
function callerContext(planDigest: string) {
  return {
    tenantId: "geo",
    environment: "preprod",
    allowedNamespaces: ["geo-preprod"],
    operationId: "maint-01",
    planDigest,
  };
}
it.each([undefined, true])(
  "pairs an explicit relaxation with a guarded restoration of enablePDB=%s from SafeObservation or MaintenanceCluster",
  (enablePDB) => {
    const result = planMaintenanceWindow({
      ...window,
      cluster: { ...cluster, spec: { ...cluster.spec, enablePDB } },
    });
    const fromObservation = planMaintenanceWindow({
      ...window,
      cluster: { ...observedCluster, enablePDB },
    });
    expect(fromObservation).toEqual(result);
    expect(result.ref).toMatchObject({ kind: "Cluster", namespace: "geo-preprod", name: "geo" });
    expect(result.relax.at).toBe("2026-12-01T03:00:00.000Z");
    expect(result.restore.at).toBe(result.relax.expiresAt);
    expect(result.relax.patch).toContainEqual({ op: "add", path: "/spec/enablePDB", value: false });
    expect(result.relax.patch).toContainEqual({ op: "test", path: "/metadata/resourceVersion", value: "42" });
    expect(result.relax.patch.some(p => p.path === "/metadata/annotations")).toBe(false);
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
  { clock: { now: () => new Date(window.end) } },
  { end: new Date(Date.parse(window.start) + maxMaintenanceWindowMs + 1).toISOString() },
  { cluster: { ...cluster, metadata: { ...cluster.metadata, annotations: { "sentbase.io/maintenance-window": "active" } } } },
  { cluster: { ...cluster, spec: { instances: 2 } } },
  { cluster: { ...cluster, spec: { instances: 1, enablePDB: false } } },
])("refuses an inapplicable maintenance window %j", (change) => {
  expect(() => planMaintenanceWindow({ ...window, ...change })).toThrow();
});

it("distinguishes observed absence from unknown annotations, allows early restore after relax, and expires relax at window end", async () => {
  const without: MaintenanceCluster = { ...cluster, metadata: { ...cluster.metadata, annotations: null } };
  expect(() => planMaintenanceWindow({ ...window, cluster: {
    ...without, metadata: { ...without.metadata, annotations: undefined as unknown as null },
  } })).toThrow(/observed/);
  const planned = planMaintenanceWindow({ ...window, cluster: without });
  const context = callerContext(planned.planDigest);
  expect(planned.relax.patch).toContainEqual({ op: "add", path: "/metadata/annotations", value: {
    "sentbase.io/maintenance-window": expect.stringContaining(window.reason),
  } });
  let now = Date.parse(window.start) - 1;
  const ports = {
    clock: { now: () => new Date(now) },
    kubeWrite: { patch: vi.fn().mockResolvedValue({ uid: "observed-uid", resourceVersion: "43", disposition: "applied" }) },
  };
  expect((await applyMaintenanceStep(planned, "relax", ports, context)).outcome).toBe("refused");
  expect((await applyMaintenanceStep(planned, "restore", ports, context)).outcome).toBe("refused");
  now++;
  expect((await applyMaintenanceStep(planned, "relax", ports, { ...context, allowedNamespaces: ["other"] })).outcome).toBe("refused");
  expect((await applyMaintenanceStep(planned, "relax", ports, { ...context, planDigest: "0".repeat(64) })).outcome).toBe("refused");
  expect((await applyMaintenanceStep(planned, "relax", ports, context)).outcome).toBe("applied");
  expect(ports.kubeWrite.patch).toHaveBeenLastCalledWith({ ref: planned.ref, patch: planned.relax.patch });
  // Early restore inside [start, end) is allowed as soon as drain completes.
  now = Date.parse(window.start) + 5 * 60 * 1000;
  expect((await applyMaintenanceStep(planned, "restore", ports, context)).outcome).toBe("applied");
  expect(ports.kubeWrite.patch).toHaveBeenLastCalledWith({ ref: planned.ref, patch: planned.restore.patch });
  // At or after window.end, relax is expired/refused while overdue restore remains permitted.
  now = Date.parse(window.end);
  expect((await applyMaintenanceStep(planned, "relax", ports, context)).outcome).toBe("refused");
  expect((await applyMaintenanceStep(planned, "restore", ports, context)).outcome).toBe("applied");
});

it("projects decimal, binary, exponent and fractional quantities without losing headroom", () => {
  const hard = { "limits.memory": "1.5Gi", "limits.cpu": "+.25", "requests.cpu": "900u", "requests.storage": "1Ei", "count/pods": "1e1" };
  const used = { "limits.memory": "0Gi", "limits.cpu": "1e-1", "requests.cpu": "400000n", "requests.storage": "1e9", "count/pods": "2." };
  expect(quotaSnapshot({ metadata: resources.metadata, status: { hard, used } })).toMatchObject({
    used: { memoryLimitBytes: 0, cpuLimitMillis: 100, cpuMillis: 1, storageBytes: 1e9, pods: 2 },
    hard: { memoryLimitBytes: 1.5 * Gi, cpuLimitMillis: 250, cpuMillis: 1, storageBytes: String(2n ** 60n), pods: 10 },
  });
  for (const bad of ["-1Gi", "1GiB", "1.2.3", "1e"]) {
    expect(() => quotaSnapshot({ metadata: resources.metadata, status: { hard: { ...hard, "limits.memory": bad }, used } })).toThrow();
  }
});
it("preserves concurrent annotations, rejects stale relaxation and restores only its own window", async () => {
  const planned = planMaintenanceWindow(window);
  const context = callerContext(planned.planDigest);
  const marker = "/metadata/annotations/sentbase.io~1maintenance-window";
  const state = new Map<string, unknown>([
    ["/metadata/uid", cluster.metadata.uid], ["/metadata/resourceVersion", "43"],
    ["/metadata/annotations/cnpg.io~1existing", "keep"],
  ]);
  const patch: KubeWritePort["patch"] = async change => {
    for (const op of change.patch)
      if (op.op === "test" && state.get(op.path) !== op.value) throw new ConditionalWriteConflict("Precondition failed");
    for (const op of change.patch) {
      if (op.op === "remove") state.delete(op.path);
      else if (op.op !== "test") state.set(op.path, op.value);
    }
    return { uid: cluster.metadata.uid, resourceVersion: "44", disposition: "applied" };
  };
  const ports = { kubeWrite: { patch }, clock: { now: () => new Date(window.start) } };
  expect((await applyMaintenanceStep(planned, "relax", ports, context)).outcome).toBe("refused");
  expect(state.has("/spec/enablePDB")).toBe(false);
  state.set("/metadata/resourceVersion", "42");
  expect((await applyMaintenanceStep(planned, "relax", ports, context)).outcome).toBe("applied");
  expect(state.get("/spec/enablePDB")).toBe(false);
  const owned = state.get(marker);
  state.set("/metadata/resourceVersion", "45");
  state.set("/metadata/annotations/cnpg.io~1existing", "concurrent edit");
  state.set(marker, "different window");
  ports.clock.now = () => new Date(Date.parse(window.start) + 60_000);
  expect((await applyMaintenanceStep(planned, "restore", ports, context)).outcome).toBe("refused");
  expect(state.get(marker)).toBe("different window");
  state.set(marker, owned);
  expect((await applyMaintenanceStep(planned, "restore", ports, context)).outcome).toBe("applied");
  expect(state.get("/metadata/annotations/cnpg.io~1existing")).toBe("concurrent edit");
  expect(state.has(marker)).toBe(false);
  expect(state.has("/spec/enablePDB")).toBe(false);
});
it("rejects independently exhausted CPU/memory limits and pod count with an external move source", () => {
  const hard = { "limits.cpu": "300m", "limits.memory": "512Mi", "count/pods": "2" };
  const used = { "limits.cpu": "0m", "limits.memory": "0Gi", "count/pods": "0" };
  try {
    plan(r, policy(), { metadata: resources.metadata, status: { hard, used } }, { state: "external" });
    expect.fail("accepted an over-quota move");
  } catch (error) {
    expect(error).toBeInstanceOf(InsufficientQuota);
    expect((error as InsufficientQuota).report.shortfall).toMatchObject({ pods: 1, cpuLimitMillis: 550, memoryLimitBytes: 512 * Mi });
  }
});
