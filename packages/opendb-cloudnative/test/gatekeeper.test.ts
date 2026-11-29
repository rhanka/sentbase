import { expect, it, vi } from "vitest";
import {
  ConditionalWriteConflict, createGatekeeperService, planBackupTrigger, planRetirement, planScheduleSuspend,
  planScratchTeardown, type GatekeeperPorts, type TargetExecutionContext,
} from "@sentropic/opendb-cloudnative/platform";
import {
  readClusterStatus, readDatabaseStatus, type ConditionalObjectChange, type ConditionalObjectDelete, type ConditionalObjectPatch,
  type ExpectedSecretRef, type NamedRef, type SafeObservation, type UidAndVersion, type WriteResult,
} from "@sentropic/opendb-cloudnative/contracts";
import { policy, quota, request } from "./fixtures.js";

const namespace = "geo-preprod";
const key = (r: NamedRef) => [r.namespace, r.kind, r.name].join("/");
const version = { uid: "observed-uid", resourceVersion: "14" };
function memoryKube() {
  const objects = new Map<string, UidAndVersion>();
  const observations = new Map<string, SafeObservation>();
  const secretMetadata = vi.fn(async (ref: ExpectedSecretRef) => {
    const found = objects.get(key(ref));
    if (!found) throw Error("synthetic credential canary");
    return found;
  });
  const kubeRead: GatekeeperPorts["kubeRead"] = {
    secretMetadata, observe: vi.fn(async r => observations.get(key(r))!),
    list: vi.fn(async q => [...observations.values()].filter(o =>
      o.ref.kind === q.kind && o.ref.namespace === q.namespace && o.clusterName === q.labels["cnpg.io/cluster"])),
  };
  const apply = vi.fn(async ({ object, expected }: ConditionalObjectChange): Promise<WriteResult> => {
    const id = key({ ...object.metadata, kind: object.kind });
    if (expected !== "absent" || objects.has(id)) throw new ConditionalWriteConflict();
    const created = { uid: "uid-" + object.metadata.name, resourceVersion: "1" };
    objects.set(id, created);
    return { ...created, disposition: "applied" };
  });
  const patch = vi.fn(async (p: ConditionalObjectPatch): Promise<WriteResult> => {
    const live = objects.get(key(p.ref));
    if (p.patch[0].value !== live?.uid || p.patch[1].value !== live?.resourceVersion)
      throw new ConditionalWriteConflict();
    const changed = { uid: live!.uid, resourceVersion: String(Number(live!.resourceVersion) + 1) };
    objects.set(key(p.ref), changed);
    return { ...changed, disposition: "applied" };
  });
  const remove = vi.fn(async (target: ConditionalObjectDelete): Promise<WriteResult> => {
    const live = objects.get(key(target.ref));
    if (!live || live.uid !== target.expected.uid || live.resourceVersion !== target.expected.resourceVersion)
      throw new ConditionalWriteConflict();
    objects.delete(key(target.ref));
    return { ...live, disposition: "applied" };
  });
  const service = createGatekeeperService({ kubeRead, kubeWrite: { apply, patch, delete: remove } });
  const plan = service.plan(request(), policy(), quota());
  const expectedSecrets = plan.secretIntents.map(({ namespace, name }) => ({ kind: "Secret" as const, namespace, name, ...version }));
  for (const secret of expectedSecrets) objects.set(key(secret), version);
  const context: TargetExecutionContext = {
    tenantId: "geo", environment: "preprod", allowedNamespaces: [namespace], operationId: "provision-123",
    planDigest: plan.planDigest, expectedSecrets,
  };
  return { service, plan, objects, observations, kubeRead, secretMetadata, apply, patch, remove, context };
}
it("validates and plans offline, then checks named Secret revisions before the first conditional write", async () => {
  const { service, plan, context, secretMetadata, apply } = memoryKube();
  expect(service.validate(request()).ok).toBe(true);
  expect(service.validate({}).ok).toBe(false);
  expect(secretMetadata).not.toHaveBeenCalled();
  const result = await service.applyTarget(plan, context);
  expect(result).toMatchObject({ outcome: "applied", operationId: context.operationId, stepId: "apply-target", planDigest: plan.planDigest });
  expect(secretMetadata.mock.calls.map(([ref]) => ref)).toEqual(context.expectedSecrets.map(({ kind, namespace, name }) => ({ kind, namespace, name })));
  expect(secretMetadata.mock.invocationCallOrder.at(-1)!).toBeLessThan(apply.mock.invocationCallOrder[0]!);
  expect(apply.mock.calls.map(([change]) => change)).toEqual(plan.changes);
  expect(result.writes?.map(w => w.ref.kind)).toEqual(["NetworkPolicy", "Cluster", "Database", "ScheduledBackup"]);
  expect(result.metadataHashes).toHaveLength(plan.changes.length);
  expect(result.metadataHashes.every(s => /^[a-f0-9]{64}$/.test(s))).toBe(true);
  expect((await service.applyTarget(plan, context)).outcome).toBe("refused");
});
it.each(["scope", "digest", "manifest", "secret-name", "secret-version", "secret-uid", "missing"])(
  "refuses %s drift before submitting a write", async change => {
    const { service, plan, context, apply } = memoryKube();
    const secret = context.expectedSecrets.at(-1)!;
    if (change === "digest") context.planDigest = "0".repeat(64);
    if (change === "manifest") plan.changes[0]!.object.spec = {};
    if (change === "secret-name") secret.name = "other-secret";
    if (change === "secret-version") secret.resourceVersion = "changed";
    if (change === "secret-uid") secret.uid = "recreated";
    if (change === "missing") context.expectedSecrets = [];
    expect((await service.applyTarget(plan, change === "scope" ? { ...context, allowedNamespaces: [] } : context)).outcome).toBe("refused");
    expect(apply).not.toHaveBeenCalled();
  },
);
it("stops at pending and failed writes and exposes only safe references and revision hashes", async () => {
  for (const pending of [true, false]) {
    const { service, plan, context, apply } = memoryKube();
    apply.mockResolvedValueOnce({ ...version, disposition: "applied" });
    if (pending) apply.mockResolvedValueOnce({ ...version, disposition: "pending" });
    else apply.mockRejectedValueOnce(new Error("CREDENTIAL_CANARY"));
    const result = await service.applyTarget(plan, context);
    expect(result.outcome).toBe("partial");
    expect(result.writes?.map(w => w.disposition)).toEqual(pending ? ["applied", "pending"] : ["applied"]);
    expect(JSON.stringify(result)).not.toContain("CREDENTIAL_CANARY");
    expect(apply).toHaveBeenCalledTimes(2);
  }
  const { service, plan, context, apply } = memoryKube();
  apply.mockResolvedValue({ ...version, disposition: "unchanged" });
  expect((await service.applyTarget(plan, context)).outcome).toBe("unchanged");
});
it("renders just one CNPG six-field physical schedule at the shortest pool cadence", () => {
  const { service } = memoryKube();
  for (const [cadence, schedule] of [["hourly", "0 0 * * * *"], ["daily", "0 0 0 * * *"], ["weekly", "0 0 0 * * 0"]] as const) {
    const r = request();
    r.backup.schedule = cadence;
    const result = service.plan([r, { ...request(), name: "maps", backup: { ...r.backup, schedule: "weekly" } }],
      policy("same-tenant-pool"), quota());
    expect(result.scheduledBackup).toMatchObject({ kind: "ScheduledBackup", spec: {
      cluster: { name: result.target.name }, schedule, method: "plugin", pluginConfiguration: { name: "barman-cloud.cloudnative-pg.io" },
    } });
    expect(result.changes.filter(c => c.object.kind === "ScheduledBackup")).toHaveLength(1);
  }
  const p = policy("cross-tenant-pool");
  expect(service.plan(request(), p, quota(p.namespacePolicy.namespace)).scheduledBackup).toBeUndefined();
});
it("allows offline physical planning before the archive Secret is bound and refuses execution until it is named", async () => {
  const { service, context, apply } = memoryKube();
  const physical = policy();
  delete physical.namespacePolicy.credentialSecret;
  const pending = service.plan(request(), physical, quota());
  expect(pending.scheduledBackup).toBeDefined();
  const result = await service.applyTarget(pending, {
    ...context, planDigest: pending.planDigest,
    expectedSecrets: context.expectedSecrets.filter(s => s.name !== "archive-auth"),
  });
  expect(result.outcome).toBe("refused");
  expect(apply).not.toHaveBeenCalled();
});
it("projects Cluster readiness, WAL, successful backup, recovery point, schedules and instance health", async () => {
  const { service, observations, kubeRead } = memoryKube();
  const ref = { namespace, name: "geo", kind: "Cluster" as const };
  const time = "2026-06-20T01:00:00.000Z";
  const rows: SafeObservation[] = [
    { ref, ...version, conditions: [{ type: "Ready", status: "True" }, { type: "ContinuousArchiving", status: "False" }],
      firstRecoverabilityPoint: time, annotations: { private: "CREDENTIAL_CANARY" } },
    { ref: { ...ref, kind: "Backup", name: "good" }, ...version, conditions: [], clusterName: ref.name, phase: "completed", stoppedAt: time },
    { ref: { ...ref, kind: "Backup", name: "bad" }, ...version, conditions: [], clusterName: ref.name, phase: "failed", stoppedAt: "2026-06-21T03:00:00Z" },
    { ref: { ...ref, kind: "ScheduledBackup" }, ...version, conditions: [], clusterName: ref.name, suspended: true },
    { ref: { ...ref, kind: "Pod", name: "geo-1" }, ...version, conditions: [{ type: "Ready", status: "True" }], clusterName: ref.name },
  ];
  for (const row of rows) observations.set(key(row.ref), row);
  const result = await service.readClusterStatus(ref);
  expect(result.observation).toMatchObject({ ready: true, archiveHealthy: false, lastSuccessfulBackup: time, earliestRecoveryTime: time,
    schedules: [{ suspended: true }], instances: [{ ready: true }] });
  expect(result.execution.outcome).toBe("observed");
  expect(JSON.stringify(result)).not.toContain("CREDENTIAL_CANARY");
  expect(kubeRead.list).toHaveBeenCalledTimes(3);
  vi.mocked(kubeRead.list).mockResolvedValueOnce([{ ...rows[1]!, clusterName: "other" }]);
  expect((await readClusterStatus(kubeRead, ref)).execution.outcome).toBe("failed");
});
it("projects a single Database without listing its pool or reading Secret metadata", async () => {
  const { kubeRead, observations, service } = memoryKube();
  const ref = { namespace, name: "app", kind: "Database" as const };
  const db = { ref, ...version, conditions: [], applied: true, annotations: { secret: "CANARY" } };
  observations.set(key(ref), db);
  expect((await service.readDatabaseStatus(ref)).observation).toEqual({ ref, ...version, applied: true, ready: true });
  expect(kubeRead.list).not.toHaveBeenCalled();
  expect(kubeRead.secretMetadata).not.toHaveBeenCalled();
  vi.mocked(kubeRead.observe).mockResolvedValueOnce({ ...db, ref: { ...ref, namespace: "other" } });
  expect((await readDatabaseStatus(kubeRead, ref)).observation).toBeNull();
});
it("triggers only an assigned physical archive and applies suspend/resume at the observed schedule revision", async () => {
  const { service, context, plan, objects, patch, apply } = memoryKube();
  const trigger = planBackupTrigger(plan.target, "drill-001");
  expect(() => planBackupTrigger({ ...plan.target, assignedStore: undefined }, "drill-001")).toThrow();
  await service.applyLifecycle(trigger, { ...context, planDigest: trigger.planDigest });
  expect(apply.mock.calls[0]![0]).toMatchObject({ expected: "absent", object: { kind: "Backup", spec: plan.scheduledBackup && {
    cluster: { name: plan.target.name }, method: "plugin", pluginConfiguration: plan.scheduledBackup.spec.pluginConfiguration,
  } } });
  const ref = { kind: "ScheduledBackup" as const, namespace, name: "schedule" };
  objects.set(key(ref), version);
  for (const suspend of [true, false]) {
    const action = planScheduleSuspend({ ref, expected: objects.get(key(ref))! }, suspend);
    const op = { ...context, planDigest: action.planDigest };
    expect((await service.applyLifecycle(action, op)).outcome).toBe("applied");
    expect(patch.mock.lastCall![0].patch.at(-1)).toEqual({ op: "add", path: "/spec/suspend", value: suspend });
    expect((await service.applyLifecycle(action, op)).outcome).toBe("refused");
  }
});
it.each(["scratch", "retire"])("orphan-deletes only approved revisions with %s evidence and retains PVCs", async purpose => {
  const { service, context, objects, remove } = memoryKube();
  const cluster = { ref: { kind: "Cluster" as const, namespace, name: "geo" }, expected: version };
  const db = { ref: { kind: "Database", namespace, name: "maps" }, expected: version };
  const pvc = { ref: { kind: "PersistentVolumeClaim", namespace, name: "geo-1" }, expected: version };
  const build = (approvedObjects: typeof db[], evidence: string) => purpose === "scratch"
    ? planScratchTeardown({ cluster, approvedObjects, drillEvidenceHash: evidence })
    : planRetirement({ cluster, approvedObjects, acceptanceEvidenceHash: evidence });
  const evidence = "a".repeat(64);
  for (const target of [db, cluster, pvc]) objects.set(key(target.ref), version);
  expect(() => build([db, cluster], "")).toThrow();
  expect(() => build([db], evidence)).toThrow();
  expect(() => build([cluster, pvc], evidence)).toThrow();
  expect(() => build([cluster, { ...db, ref: { ...db.ref, namespace: "other" } }], evidence)).toThrow();
  const action = build([db, cluster], evidence);
  const op = { ...context, planDigest: action.planDigest };
  expect((await service.applyLifecycle(action, { ...op, planDigest: "unapproved" })).outcome).toBe("refused");
  expect(remove).not.toHaveBeenCalled();
  expect((await service.applyLifecycle(action, op)).outcome).toBe("applied");
  expect(remove.mock.calls.map(([s]) => s)).toEqual([db, cluster].map(t => ({ ...t, propagationPolicy: "Orphan" })));
  expect(objects.has(key(pvc.ref))).toBe(true);
  expect((await service.applyLifecycle(action, op)).outcome).toBe("refused");
});
