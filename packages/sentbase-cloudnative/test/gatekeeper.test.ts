import { expect, it, vi } from "vitest";
import {
  cleanupNetworkPolicies, ConditionalWriteConflict, createGatekeeperService, installNetworkPolicies, lifecycle, planBackupTrigger, planHibernation, planMerge,
  planPooledAppRestoreTarget, planRecovery, planRetirement, planRoleFence, planScheduleSuspend,
  planScratchTeardown, planSplit, renderBackupFixtures, type GatekeeperPorts, type PendingPolicyWrite,
  type PolicyInstallationJournal, type TargetExecutionContext, type TeardownFencePort, type TeardownJobPort,
} from "@sentropic/sentbase-cloudnative/platform";
import {
  readClusterStatus, readDatabaseStatus, type ConditionalObjectChange, type ConditionalObjectDelete, type ConditionalObjectPatch,
  type ExpectedSecretRef, type NamedRef, type SafeObservation, type UidAndVersion, type WriteResult,
} from "@sentropic/sentbase-cloudnative/contracts";
import { digest } from "../src/contracts/outcome.js";
import { policyPodLabels, targetPlanDigest } from "../src/platform/isolation.js";
import { policy, quota, request } from "./fixtures.js";

const namespace = "geo-preprod";
const key = (r: NamedRef) => [r.namespace, r.kind, r.name].join("/");
const version = { uid: "observed-uid", resourceVersion: "14" };
const installerPort = (apply: (change: ConditionalObjectChange) => Promise<WriteResult>) => ({
  apply, observe: async () => undefined, journal: { read: async () => undefined,
    begin: async (_digest: string, _ref: NamedRef, pending: PendingPolicyWrite) => pending,
    record: async () => {}, save: async () => {} },
});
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
      o.ref.kind === q.kind && o.ref.namespace === q.namespace && Object.entries(q.labels).every(([label, value]) =>
        (o.labels?.[label] ?? (label === "cnpg.io/cluster" ? o.clusterName : undefined)) === value))),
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
    observations.delete(key(target.ref));
    return { ...live, disposition: "applied" };
  });
  const service = createGatekeeperService({ kubeRead, kubeWrite: { apply, patch, delete: remove } });
  const plan = service.plan(request(), policy(), quota());
  const policyInstallation = installPolicies(plan, observations);
  const expectedSecrets = plan.secretIntents.map(({ namespace, name }) => ({ kind: "Secret" as const, namespace, name, ...version }));
  for (const secret of expectedSecrets) objects.set(key(secret), version);
  const context: TargetExecutionContext = {
    tenantId: "geo", environment: "preprod", allowedNamespaces: [namespace], operationId: "provision-123",
    planDigest: plan.planDigest, expectedSecrets, policyInstallation,
  };
  return { service, plan, objects, observations, kubeRead, secretMetadata, apply, patch, remove, context };
}
function fencePort() {
  return {
    fence: vi.fn<TeardownFencePort["fence"]>(async () => {}),
    unfence: vi.fn<TeardownFencePort["unfence"]>(async () => {}),
  };
}
function installPolicies(plan: { planDigest: string; changes: readonly ConditionalObjectChange[] }, observations: Map<string, SafeObservation>) {
  const policies = plan.changes.filter(({ object }) => object.kind === "NetworkPolicy").map(({ object, expected }) => {
    const ref = { kind: "NetworkPolicy" as const, ...object.metadata };
    const live = {
      ref, uid: expected === "absent" ? version.uid : expected.uid,
      resourceVersion: "20", conditions: [], networkPolicySpec: object.spec, deletionTimestamp: null,
    };
    observations.set(key(ref), live);
    return { ref, uid: live.uid, resourceVersion: live.resourceVersion, podLabels: policyPodLabels(object.spec)! };
  });
  return { planDigest: plan.planDigest, policies };
}
it.each(["missing", "drift", "ready"])("verifies installer-owned NetworkPolicies before provisioning (%s)", async mode => {
  const { service, plan, context, observations, apply } = memoryKube();
  const id = key({ kind: "NetworkPolicy", ...plan.clusterEgress.metadata });
  if (mode === "missing") observations.delete(id);
  if (mode === "drift") observations.set(id, { ...observations.get(id)!, networkPolicySpec: {} });
  const result = await service.applyTarget(plan, context);
  expect(result.outcome).toBe(mode === "ready" ? "applied" : "refused");
  expect(apply.mock.calls.map(([{ object }]) => object.kind)).toEqual(
    mode === "ready" ? ["Cluster", "Database", "ScheduledBackup"] : [],
  );
});
it.each(["lost create race", "revision conflict", "post-write drift", "terminating", "unobserved deletion", "wrong digest"])(
  "refuses a policy handoff with %s", async scenario => {
    const { service, plan, context, observations, apply } = memoryKube();
    if (scenario === "revision conflict") {
      plan.changes[0]!.expected = version;
      plan.planDigest = targetPlanDigest(plan.requestDigest, plan.policyDigest, plan.changes, plan.secretIntents);
    }
    const first = observations.values().next().value!;
    if (scenario === "post-write drift") first.resourceVersion = "21";
    if (scenario === "terminating") Object.assign(first, { deletionTimestamp: "2026-12-03T12:00:00Z" });
    if (scenario === "unobserved deletion") Reflect.deleteProperty(first, "deletionTimestamp");
    const handoff = scenario === "wrong digest" ? { ...context.policyInstallation!, planDigest: "0".repeat(64) }
      : scenario === "lost create race" || scenario === "revision conflict" ? undefined : context.policyInstallation;
    const result = await service.applyTarget(plan, { ...context, planDigest: plan.planDigest, policyInstallation: handoff });
    expect(result.outcome).toBe("refused");
    expect(apply).not.toHaveBeenCalled();
    if (!handoff) {
      const reject = vi.fn(async () => { throw new ConditionalWriteConflict(); });
      await expect(installNetworkPolicies(plan, { ...context, planDigest: plan.planDigest }, installerPort(reject)))
        .rejects.toBeInstanceOf(ConditionalWriteConflict);
      expect(reject).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({
        expected: plan.changes[0]!.expected, object: expect.objectContaining({ spec: plan.changes[0]!.object.spec }),
      }));
    }
  },
);
it("accepts the installer's post-write revision for a conditional policy update", async () => {
  const { service, plan, context, observations } = memoryKube();
  plan.changes[0]!.expected = version;
  plan.planDigest = targetPlanDigest(plan.requestDigest, plan.policyDigest, plan.changes, plan.secretIntents);
  const policyInstallation = installPolicies(plan, observations);
  const write = vi.fn(async ({ object }: ConditionalObjectChange) => ({
    ...observations.get(key({ kind: object.kind, ...object.metadata }))!, disposition: "applied" as const,
  }));
  const receipt = await installNetworkPolicies(plan, { ...context, planDigest: plan.planDigest }, installerPort(write));
  expect(receipt).toEqual(policyInstallation);
  expect(write.mock.calls.map(([change]) => change.expected)).toEqual([version, "absent"]);
  expect((await service.applyTarget(plan, { ...context, planDigest: plan.planDigest, policyInstallation: receipt })).outcome).toBe("applied");
});
it.each(["owned", "foreign", "replaced", "revised", "different spec"])(
  "resumes an interrupted fresh-target policy installation only with the exact journaled write (%s)", async ownership => {
    const { service, plan, context, observations, kubeRead } = memoryKube();
    const fresh = service.plan(request(), policy(), quota());
    expect(fresh.planDigest).toBe(plan.planDigest);
    observations.clear();
    const receipts = new Map<string, UidAndVersion>();
    const pending = new Map<string, PendingPolicyWrite>();
    const journal = {
      read: async (digest: string, ref: NamedRef) => receipts.get(digest + "/" + key(ref)) ?? pending.get(digest + "/" + key(ref)),
      begin: async (digest: string, ref: NamedRef, entry: PendingPolicyWrite) => {
        pending.set(digest + "/" + key(ref), entry);
        return entry;
      },
      record: async () => {},
      save: async (digest: string, ref: NamedRef, revision: UidAndVersion) => {
        receipts.set(digest + "/" + key(ref), revision);
        pending.delete(digest + "/" + key(ref));
      },
    };
    let interrupt = true;
    const apply = vi.fn(async ({ object }: ConditionalObjectChange): Promise<WriteResult> => {
      const ref = { namespace: object.metadata.namespace, name: object.metadata.name, kind: "NetworkPolicy" as const };
      if (observations.has(key(ref))) throw new ConditionalWriteConflict();
      if (interrupt && object.metadata.name.endsWith("-egress")) throw Error("second write failed");
      observations.set(key(ref), { ref, ...version, conditions: [], deletionTimestamp: null, networkPolicySpec: object.spec });
      return { ...version, disposition: "applied" };
    });
    const run = (input: typeof plan) => installNetworkPolicies(input, context, { apply, observe: kubeRead.observe, journal });
    await expect(run(plan)).rejects.toThrow("second write failed");
    expect(receipts.size).toBe(1);
    interrupt = false;
    const ingress = observations.values().next().value!;
    if (ownership === "foreign") receipts.clear();
    if (ownership === "replaced") ingress.uid = "replacement";
    if (ownership === "revised") ingress.resourceVersion = "99";
    if (ownership === "different spec") ingress.networkPolicySpec = {};
    apply.mockClear();
    if (ownership !== "owned") {
      await expect(run(fresh)).rejects.toBeInstanceOf(ConditionalWriteConflict);
      expect(apply.mock.calls.map(([change]) => change.object.metadata.name)).not.toContain(plan.clusterEgress.metadata.name);
    } else {
      const policyInstallation = await run(fresh);
      expect(apply).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({
        expected: fresh.changes[1]!.expected, object: expect.objectContaining({ spec: fresh.changes[1]!.object.spec }),
      }));
      expect((await service.applyTarget(fresh, { ...context, policyInstallation })).outcome).toBe("applied");
    }
  },
);
it.each(["lost response", "failed save", "failed save after create", "foreign marker", "foreign UID", "spec drift", "owner drift"] as const)(
  "reconciles a pending NetworkPolicy write after %s", async failure => {
    const { plan, context, observations, kubeRead } = memoryKube();
    const expected = failure === "lost response" || failure === "failed save after create" ? "absent" : version;
    plan.changes[0]!.expected = expected;
    plan.planDigest = targetPlanDigest(plan.requestDigest, plan.policyDigest, plan.changes, plan.secretIntents);
    const execution = { ...context, planDigest: plan.planDigest };
    const entries = new Map<string, UidAndVersion | PendingPolicyWrite>();
    let interrupted = true;
    const journal: PolicyInstallationJournal = {
      read: async (_digest: string, ref: NamedRef) => entries.get(key(ref)),
      begin: async (_digest, ref, pending) => {
        const old = entries.get(key(ref));
        if (old) return old;
        entries.set(key(ref), pending);
        return pending;
      },
      // The API's persisted create response is durable evidence on the pending entry.
      record: async (_digest, ref, revision, pendingId) => {
        const entry = entries.get(key(ref));
        if (!entry || !("state" in entry) || entry.state !== "pending" || entry.id !== pendingId)
          throw Error("record without its pending entry");
        entries.set(key(ref), { ...entry, created: revision });
      },
      save: async (_digest, ref, revision, pendingId) => {
        expect(entries.get(key(ref))).toMatchObject({ id: pendingId });
        if (interrupted) throw Error("journal save failed");
        entries.set(key(ref), revision);
      },
    };
    const ref = { kind: "NetworkPolicy" as const, ...plan.networkPolicy.metadata };
    observations.delete(key({ kind: "NetworkPolicy", ...plan.clusterEgress.metadata }));
    if (expected === "absent") observations.delete(key(ref));
    else observations.get(key(ref))!.resourceVersion = version.resourceVersion;
    const apply = vi.fn(async (change: ConditionalObjectChange): Promise<WriteResult> => {
      const { object } = change;
      const ref = { kind: object.kind, namespace: object.metadata.namespace, name: object.metadata.name };
      expect(entries.get(key(ref))).toMatchObject({
        state: "pending", id: object.metadata.annotations?.["sentbase.io/policy-operation"], expected: change.expected,
      });
      if (ref.name !== plan.networkPolicy.metadata.name) return { ...version, disposition: "applied" };
      const current = observations.get(key(ref));
      if (change.expected === "absent" ? current : current?.resourceVersion !== change.expected.resourceVersion)
        throw new ConditionalWriteConflict();
      const revision = { uid: version.uid, resourceVersion: "21" };
      observations.set(key(ref), { ref, ...revision, annotations: object.metadata.annotations,
        deletionTimestamp: null, conditions: [], networkPolicySpec: object.spec });
      if (failure === "lost response") throw Error("response lost after write");
      return { ...revision, disposition: "applied" };
    });
    const run = () => installNetworkPolicies(plan, execution, { apply, observe: kubeRead.observe, journal });
    await expect(run()).rejects.toThrow(failure === "lost response" ? "response lost after write" : "journal save failed");
    interrupted = false;
    const live = observations.get(key(ref))!;
    if (failure === "foreign marker") live.annotations = { ...live.annotations, "sentbase.io/policy-operation": "foreign" };
    if (failure === "foreign UID") live.uid = "foreign";
    if (failure === "spec drift") live.networkPolicySpec = {};
    if (failure === "owner drift") live.annotations = { ...live.annotations, "sentbase.io/policy-plan-digest": "foreign" };
    const result = run();
    if (failure === "failed save" || failure === "failed save after create") {
      expect((await result).policies[0]).toMatchObject({ ref, uid: version.uid, resourceVersion: "21" });
      expect(entries.get(key(ref))).toEqual({ uid: version.uid, resourceVersion: "21" });
      expect(apply).toHaveBeenCalledTimes(2);
    } else {
      // A lost create response leaves identity unestablished: the operation is refused and
      // stays pending for explicit reapproval instead of adopting the live object.
      await expect(result).rejects.toBeInstanceOf(ConditionalWriteConflict);
      expect(entries.get(key(ref))).toMatchObject({ state: "pending", expected });
      expect(apply).toHaveBeenCalledTimes(1);
    }
  },
);

it("refuses a same-name replacement after a lost create response until explicit reapproval", async () => {
  const { plan, context, observations, kubeRead } = memoryKube();
  plan.changes[0]!.expected = "absent";
  plan.planDigest = targetPlanDigest(plan.requestDigest, plan.policyDigest, plan.changes, plan.secretIntents);
  const execution = { ...context, planDigest: plan.planDigest };
  const entries = new Map<string, UidAndVersion | PendingPolicyWrite>();
  const journal: PolicyInstallationJournal = {
    read: async (_digest: string, ref: NamedRef) => entries.get(key(ref)),
    begin: async (_digest, ref, pending) => {
      const old = entries.get(key(ref));
      if (old) return old;
      entries.set(key(ref), pending);
      return pending;
    },
    record: async () => {},
    save: async (_digest, ref, revision) => { entries.set(key(ref), revision); },
  };
  const ref = { kind: "NetworkPolicy" as const, ...plan.networkPolicy.metadata };
  observations.delete(key({ kind: "NetworkPolicy", ...plan.clusterEgress.metadata }));
  observations.delete(key(ref));
  const apply = vi.fn(async (change: ConditionalObjectChange): Promise<WriteResult> => {
    const { object } = change;
    const target = { kind: object.kind, namespace: object.metadata.namespace, name: object.metadata.name };
    if (target.name !== plan.networkPolicy.metadata.name) return { ...version, disposition: "applied" };
    // The API persists the create but the response is lost in transit.
    observations.set(key(target), { ref, uid: "created-uid", resourceVersion: "21", conditions: [],
      annotations: object.metadata.annotations, labels: object.metadata.labels, deletionTimestamp: null,
      networkPolicySpec: object.spec });
    throw Error("response lost after write");
  });
  const run = () => installNetworkPolicies(plan, execution, { apply, observe: kubeRead.observe, journal });
  await expect(run()).rejects.toThrow("response lost after write");
  // The created policy is replaced by a foreign same-name copy with the same markers and spec.
  const created = observations.get(key(ref))!;
  const replacement = { uid: "replacement-uid", resourceVersion: "40" };
  observations.set(key(ref), { ...created, ...replacement });
  await expect(run()).rejects.toBeInstanceOf(ConditionalWriteConflict);
  expect(entries.get(key(ref))).toMatchObject({ state: "pending", expected: "absent" });
  expect(entries.get(key(ref))).not.toMatchObject({ uid: "replacement-uid" });
  expect(apply).toHaveBeenCalledTimes(1);
  // Explicit reapproval of the verified replacement revision confirms it as the installation.
  entries.set(key(ref), replacement);
  const receipt = await run();
  expect(receipt.policies[0]).toMatchObject({ ref, ...replacement });
});
it.each(["mismatched bytes", "out-of-scope second policy", "unrelated second policy"])(
  "refuses %s before any installer policy write", async scenario => {
    const { plan, context } = memoryKube();
    const second = plan.changes[1]!.object;
    if (scenario === "mismatched bytes") Object.assign(second.spec, { egress: [] });
    if (scenario === "out-of-scope second policy") second.metadata.namespace = "foreign";
    if (scenario === "unrelated second policy") second.metadata.name = "other-cluster-egress";
    const approved = scenario === "mismatched bytes" ? context.planDigest :
      targetPlanDigest(plan.requestDigest, plan.policyDigest, plan.changes, plan.secretIntents);
    plan.planDigest = approved;
    const write = vi.fn(async () => ({ ...version, disposition: "applied" as const }));
    const result = installNetworkPolicies(plan, { ...context, planDigest: approved }, installerPort(write));
    await expect(result).rejects.toThrow(/approved|isolation/i);
    expect(write).not.toHaveBeenCalled();
  },
);
it("refuses an intact ingress-only target digest on execution and retry", async () => {
  const { service, plan, context, observations, kubeRead, apply } = memoryKube();
  plan.changes = plan.changes.filter(c => c.object.metadata.name !== plan.clusterEgress.metadata.name);
  plan.planDigest = targetPlanDigest(plan.requestDigest, plan.policyDigest, plan.changes, plan.secretIntents);
  const policyInstallation = installPolicies(plan, observations);
  for (let attempt = 0; attempt < 2; attempt++)
    expect((await service.applyTarget(plan, { ...context, planDigest: plan.planDigest, policyInstallation })).outcome).toBe("refused");
  expect(kubeRead.observe).not.toHaveBeenCalled();
  expect(apply).not.toHaveBeenCalled();
});

it.each(["target", "lifecycle"])("requires replanning a pre-fix %s with explicit egress", async kind => {
  const { service, plan, context, observations, apply } = memoryKube();
  const { apiService, apiEndpoint, apiPort = 6443 } = policy().egress;
  const [dns, , , intraCluster] = plan.clusterEgress.spec.egress;
  // Reproduce the aecac85 renderer: both API ports on both peers, with an unassigned S3 range.
  plan.clusterEgress.spec.egress = [dns!, {
    to: [{ ipBlock: { cidr: apiService + "/32" } }, { ipBlock: { cidr: apiEndpoint + "/32" } }],
    ports: [{ protocol: "TCP", port: 443 }, { protocol: "TCP", port: apiPort }],
  }, intraCluster!, { to: [{ ipBlock: { cidr: "192.0.2.0/24" } }], ports: [{ protocol: "TCP", port: 443 }] }];
  const steps = plan.changes.map(change => ({ verb: "apply" as const, change }));
  const historical: typeof plan | ReturnType<typeof lifecycle> = kind === "target" ? {
    ...plan, planDigest: digest([plan.requestDigest, plan.policyDigest, plan.changes, plan.secretIntents]),
  } : {
    action: "provision", steps, evidenceHash: undefined, planDigest: digest(["provision", steps, undefined]),
  };
  const { planDigest } = historical;
  const policyInstallation = installPolicies({ planDigest, changes: plan.changes }, observations);
  const execution = { ...context, planDigest, policyInstallation };
  const write = vi.fn(async () => ({ ...version, disposition: "applied" as const }));
  const result = "steps" in historical ? await service.applyLifecycle(historical, execution)
    : await service.applyTarget(historical, execution);
  await expect(installNetworkPolicies(historical, execution, installerPort(write))).rejects.toThrow(/replan/i);
  expect(result.outcome).toBe("refused");
  expect(write).not.toHaveBeenCalled();
  expect(apply).not.toHaveBeenCalled();
});

it("refuses recovery without its planned scratch network baseline", async () => {
  const { service, plan, context, observations, kubeRead, apply } = memoryKube();
  const ingressOnly = lifecycle("pitr-recovery", [
    { verb: "apply", change: { object: plan.networkPolicy, expected: "absent" } },
    { verb: "apply", change: { object: plan.cluster, expected: "absent" } },
  ]);
  const legacyHandoff = installPolicies({ ...ingressOnly, changes: [
    { object: plan.networkPolicy, expected: "absent" },
  ] }, observations);
  expect((await service.applyLifecycle(ingressOnly, {
    ...context, planDigest: ingressOnly.planDigest, policyInstallation: legacyHandoff,
  })).outcome).toBe("refused");
  expect(kubeRead.observe).not.toHaveBeenCalled();

  const drill = { ...plan.clusterEgress, metadata: { namespace, name: plan.cluster.metadata.name + "-drill-egress" },
    spec: { ...plan.clusterEgress.spec, podSelector: { matchLabels: { "sentbase.io/role": "recovery-drill" } } } };
  const approved = lifecycle("pitr-recovery", [
    { verb: "apply", change: { object: plan.networkPolicy, expected: "absent" } },
    { verb: "apply", change: { object: plan.clusterEgress, expected: "absent" } },
    { verb: "apply", change: { object: drill, expected: "absent" } },
    { verb: "apply", change: { object: plan.cluster, expected: "absent" } },
  ]);
  const policyInstallation = installPolicies({
    ...approved, changes: approved.steps.flatMap(step => step.verb === "apply" ? [step.change] : []),
  }, observations);
  const egressId = key({ kind: "NetworkPolicy", ...plan.clusterEgress.metadata });
  const egress = observations.get(egressId)!;
  observations.delete(egressId);
  const op = { ...context, planDigest: approved.planDigest, policyInstallation };
  expect((await service.applyLifecycle(approved, op)).outcome).toBe("refused");
  expect(apply).not.toHaveBeenCalled();
  observations.set(egressId, egress);
  expect((await service.applyLifecycle(approved, op)).outcome).toBe("applied");
});
it("validates and plans offline, then checks named Secret revisions before the first conditional write", async () => {
  const { service, plan, context, secretMetadata, apply } = memoryKube();
  expect(service.validate(request()).ok).toBe(true);
  expect(service.validate({}).ok).toBe(false);
  expect(secretMetadata).not.toHaveBeenCalled();
  const result = await service.applyTarget(plan, context);
  expect(result).toMatchObject({ outcome: "applied", operationId: context.operationId, stepId: "apply-target", planDigest: plan.planDigest });
  expect(secretMetadata.mock.calls.map(([ref]) => ref)).toEqual(context.expectedSecrets.map(({ kind, namespace, name }) => ({ kind, namespace, name })));
  expect(secretMetadata.mock.invocationCallOrder.at(-1)!).toBeLessThan(apply.mock.invocationCallOrder[0]!);
  const stamped = plan.changes.filter(c => c.object.kind !== "NetworkPolicy").map((c) => ({
    ...c,
    object: {
      ...c.object,
      metadata: {
        ...c.object.metadata,
        labels: { ...c.object.metadata.labels, "sentbase.io/owner": plan.requestDigest.slice(0, 32) },
        annotations: { ...c.object.metadata.annotations, "sentbase.io/plan-digest": plan.planDigest },
      },
    },
  }));
  expect(apply.mock.calls.map(([change]) => change)).toEqual(stamped);
  expect(result.writes?.map(w => w.ref.kind)).toEqual(["Cluster", "Database", "ScheduledBackup"]);
  expect(result.metadataHashes).toHaveLength(stamped.length);
  expect(result.metadataHashes.every(s => /^[a-f0-9]{64}$/.test(s))).toBe(true);
  expect((await service.applyTarget(plan, context)).outcome).toBe("refused");
});
it("reconciles a partial apply on retry when already-created objects match the owner label and plan digest", async () => {
  const { service, plan, context, objects, observations, apply } = memoryKube();
  let callCount = 0;
  apply.mockImplementation(async ({ object, expected }: ConditionalObjectChange): Promise<WriteResult> => {
    callCount++;
    const ref = { kind: object.kind, namespace: object.metadata.namespace, name: object.metadata.name };
    const id = key(ref);
    if (expected !== "absent" || objects.has(id)) throw new ConditionalWriteConflict();
    if (callCount === 2) throw new Error("transient kube API timeout");
    const created = { uid: "uid-" + object.metadata.name, resourceVersion: "1" };
    objects.set(id, created);
    observations.set(id, {
      ref,
      ...created,
      conditions: [],
      labels: object.metadata.labels,
      annotations: object.metadata.annotations ?? null,
    });
    return { ...created, disposition: "applied" };
  });
  const first = await service.applyTarget(plan, context);
  expect(first.outcome).toBe("partial");
  expect(first.writes?.map((w) => w.ref.kind)).toEqual(["Cluster"]);
  const retry = await service.applyTarget(plan, context);
  expect(retry.outcome).toBe("applied");
  expect(retry.writes?.map((w) => [w.ref.kind, w.disposition])).toEqual([
    ["Cluster", "unchanged"],
    ["Database", "applied"],
    ["ScheduledBackup", "applied"],
  ]);
  // A foreign object without the matching plan-digest annotation is refused.
  const firstRef = {
    kind: plan.cluster.kind,
    namespace: plan.cluster.metadata.namespace,
    name: plan.cluster.metadata.name,
  };
  observations.set(key(firstRef), {
    ...observations.get(key(firstRef))!,
    annotations: { "sentbase.io/plan-digest": "0".repeat(64) },
  });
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
it("renders just one CNPG six-field physical schedule with immediate=true and pitrDays retention", () => {
  const { service } = memoryKube();
  for (const [cadence, schedule] of [["hourly", "0 0 * * * *"], ["daily", "0 0 0 * * *"], ["weekly", "0 0 0 * * 0"]] as const) {
    const r = { ...request(), backup: { ...request().backup, schedule: cadence, pitrDays: 7 } };
    const result = service.plan([r, { ...request(), name: "maps", backup: { ...r.backup, schedule: "weekly", pitrDays: 3 } }],
      policy("same-tenant-pool"), quota());
    expect(result.scheduledBackup).toMatchObject({ kind: "ScheduledBackup", spec: {
      cluster: { name: result.target.name }, schedule, immediate: true, suspend: false, method: "plugin",
      pluginConfiguration: { name: "barman-cloud.cloudnative-pg.io" },
    } });
    expect(result.cluster.spec.backup).toEqual({ retentionPolicy: "7d" });
    expect(result.archiveStoreIntent?.retentionPolicy).toBe("7d");
    expect(result.changes.filter(c => c.object.kind === "ScheduledBackup")).toHaveLength(1);
  }
  const [, store] = renderBackupFixtures(policy().namespacePolicy, {
    parameterName: "sentbase-cnpg-policy",
    credentialSecret: "archive-auth",
    retentionPolicy: "7d",
  });
  expect(store?.spec?.retentionPolicy).toBe("7d");
  expect(() =>
    renderBackupFixtures(policy().namespacePolicy, {
      parameterName: "sentbase-cnpg-policy",
      credentialSecret: "archive-auth",
      retentionPolicy: "0d",
    }),
  ).toThrow(/retention/);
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
    { ref: { ...ref, kind: "Pod", name: "geo-1" }, ...version, conditions: [{ type: "Ready", status: "True" }], clusterName: ref.name, labels: { "cnpg.io/podRole": "instance" } },
    { ref: { ...ref, kind: "Pod", name: "geo-1-initdb-xyz" }, ...version, conditions: [{ type: "Ready", status: "False" }], clusterName: ref.name, labels: { "job-name": "geo-1-initdb" } },
  ];
  for (const row of rows) observations.set(key(row.ref), row);
  const result = await service.readClusterStatus(ref);
  expect(result.observation).toMatchObject({ ready: true, archiveHealthy: false, lastSuccessfulBackup: time, earliestRecoveryTime: time,
    schedules: [{ suspended: true }], instances: [{ ready: true }] });
  expect(result.observation?.instances).toHaveLength(1);
  expect(kubeRead.list).toHaveBeenCalledWith({
    kind: "Pod",
    namespace,
    labels: { "cnpg.io/cluster": ref.name, "cnpg.io/podRole": "instance" },
  });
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
function teardownInventory(name: string, scratch = false) {
  const policies = ["ingress", "egress", ...(scratch ? ["drill-egress"] : [])].map(suffix => ({
    ref: { kind: "NetworkPolicy" as const, namespace, name: name + "-" + suffix }, ...version,
    podLabels: suffix === "drill-egress" ? { "job-name": name + "-drill" } as Record<string, string> : { "cnpg.io/cluster": name },
  }));
  const policyInstallation = { planDigest: "b".repeat(64), policies };
  const approvedObjects = policies.map(({ ref, uid, resourceVersion }) => ({ ref, expected: { uid, resourceVersion } }));
  return { policyInstallation, approvedObjects };
}

it.each(["omitted egress", "foreign policy", "Cluster only"])("refuses teardown approval with %s", async defect => {
  const { service, context, remove } = memoryKube();
  const cluster = { ref: { kind: "Cluster" as const, namespace, name: "geo" }, expected: version };
  const { policyInstallation, approvedObjects } = teardownInventory("geo");
  const policies = defect === "omitted egress" ? approvedObjects.slice(0, 1)
    : defect === "foreign policy" ? [...approvedObjects, ...teardownInventory("maps").approvedObjects] : [];
  expect(() => planRetirement({
    cluster, approvedObjects: [cluster, ...policies], policyInstallation, acceptanceEvidenceHash: "a".repeat(64),
  })).toThrow(/inventory/i);
  const forged = lifecycle("retirement", [cluster, ...policies].map(target => ({
    verb: "delete", change: { ...target, propagationPolicy: "Orphan" },
  })), "a".repeat(64));
  expect((await service.applyLifecycle(forged, { ...context, planDigest: forged.planDigest })).outcome).toBe("refused");
  expect(remove).not.toHaveBeenCalled();
});

it("retains every scratch policy while a drill-only pod is running", async () => {
  const { context, kubeRead, objects, observations, remove } = memoryKube();
  const cluster = { ref: { kind: "Cluster" as const, namespace, name: "geo" }, expected: version };
  const { policyInstallation, approvedObjects } = teardownInventory("geo", true);
  for (const { ref, podLabels } of policyInstallation.policies) {
    objects.set(key(ref), version);
    observations.set(key(ref), { ref, ...version, conditions: [], deletionTimestamp: null,
      networkPolicySpec: { podSelector: { matchLabels: podLabels } } });
  }
  const plan = planScratchTeardown({
    cluster, approvedObjects: [cluster, ...approvedObjects], policyInstallation, drillEvidenceHash: "a".repeat(64),
  });
  const pod = { ref: { kind: "Pod" as const, namespace, name: "inspect" }, ...version, conditions: [],
    labels: { "job-name": "geo-drill" } };
  observations.set(key(pod.ref), pod);
  const contextForCleanup = { ...context, planDigest: plan.planDigest };
  const fence = fencePort();
  expect(await cleanupNetworkPolicies(plan, contextForCleanup, kubeRead, { delete: remove, fence })).toBeUndefined();
  expect(remove).not.toHaveBeenCalled();
  observations.delete(key(pod.ref));
  // A plan without approved Jobs reconciles a surviving grant of this cluster but never
  // grants Job DELETE, even when the adapter supplies the worker port on every cleanup.
  const jobs = {
    actor: "system:serviceaccount:platform-control:teardown-worker",
    grant: vi.fn<TeardownJobPort["grant"]>(async () => {}),
    revoke: vi.fn<TeardownJobPort["revoke"]>(async () => {}),
    delete: vi.fn(remove),
  };
  expect(await cleanupNetworkPolicies(plan, contextForCleanup, kubeRead, { delete: remove, jobs, fence })).toBeDefined();
  expect(remove).toHaveBeenCalledTimes(3);
  expect(jobs.grant).not.toHaveBeenCalled();
  expect(jobs.revoke).toHaveBeenCalledTimes(1);
  expect(jobs.revoke.mock.calls[0]![0].items[0]!.metadata.labels).toMatchObject({
    "sentbase.io/teardown-namespace": namespace, "sentbase.io/teardown-cluster": "geo",
  });
});

it.each(["CronJob", "Deployment", "StatefulSet", "ReplicaSet", "DaemonSet", "ReplicationController", "Cluster"] as const)(
  "keeps isolation while a matching %s can produce a pod with no children", async kind => {
    const { context, kubeRead, objects, observations, remove } = memoryKube();
    const cluster = { ref: { kind: "Cluster" as const, namespace, name: "geo" }, expected: version };
    const { policyInstallation, approvedObjects } = teardownInventory("geo", true);
    for (const { ref, podLabels } of policyInstallation.policies) {
      objects.set(key(ref), version);
      observations.set(key(ref), { ref, ...version, conditions: [], deletionTimestamp: null,
        networkPolicySpec: { podSelector: { matchLabels: podLabels } } });
    }
    const producer = { ref: { kind, namespace, name: "later" }, ...version, conditions: [],
      podTemplateLabels: { "job-name": "geo-drill" } };
    observations.set(key(producer.ref), producer);
    const plan = planScratchTeardown({
      cluster, approvedObjects: [cluster, ...approvedObjects], policyInstallation, drillEvidenceHash: "a".repeat(64),
    });
    const execution = { ...context, planDigest: plan.planDigest };
    const fence = fencePort();
    expect(await cleanupNetworkPolicies(plan, execution, kubeRead, { delete: remove, fence })).toBeUndefined();
    expect(remove).not.toHaveBeenCalled();
    observations.set(key(producer.ref), { ...producer, podTemplateLabels: { app: "sibling" } });
    expect(await cleanupNetworkPolicies(plan, execution, kubeRead, { delete: remove, fence })).toBeDefined();
    expect(remove).toHaveBeenCalledTimes(3);
  },
);

it.each(["geo-drill", "geo-full-recovery"])("retains all policies while a podless %s can retry", async name => {
  const { context, kubeRead, objects, observations, remove, service } = memoryKube();
  const cluster = { ref: { kind: "Cluster" as const, namespace, name: "geo" }, expected: version };
  const { policyInstallation, approvedObjects } = teardownInventory("geo", true);
  for (const { ref, podLabels } of policyInstallation.policies) {
    objects.set(key(ref), version);
    observations.set(key(ref), { ref, ...version, conditions: [], deletionTimestamp: null,
      networkPolicySpec: { podSelector: { matchLabels: podLabels } } });
  }
  const ref = { kind: "Job" as const, namespace, name };
  const job = { ref, expected: version };
  const live: SafeObservation = { ref, ...version, conditions: [],
    jobPodLabels: name.endsWith("drill") ? {} : { "cnpg.io/cluster": "geo" } };
  objects.set(key(ref), version);
  observations.set(key(ref), live);
  const build = (targets: Parameters<typeof planScratchTeardown>[0]["approvedObjects"]) => planScratchTeardown({
    cluster, approvedObjects: [cluster, ...targets], policyInstallation, drillEvidenceHash: "a".repeat(64),
  });
  const omitted = build(approvedObjects);
  expect(await cleanupNetworkPolicies(omitted, { ...context, planDigest: omitted.planDigest }, kubeRead, { delete: remove, fence: fencePort() }))
    .toBeUndefined();
  expect(remove).not.toHaveBeenCalled();
  const plan = build([...approvedObjects, job]);
  const execution = { ...context, planDigest: plan.planDigest };
  expect((await service.applyLifecycle(plan, execution)).outcome).toBe("partial");
  expect(remove).not.toHaveBeenCalled();
  expect(await cleanupNetworkPolicies(plan, execution, kubeRead, { delete: remove })).toBeUndefined();
  const active = new Map<string, readonly { resourceNames: string[] }[]>();
  const expectedGrantName = "sentbase-teardown-" + digest({ namespace, name: "geo" }).slice(0, 45);
  const jobs = {
    actor: "system:serviceaccount:platform-control:teardown-worker",
    grant: vi.fn<TeardownJobPort["grant"]>(async ({ items }) => {
      const [role, binding] = items;
      expect(binding).toMatchObject({ kind: "RoleBinding", roleRef: { name: role!.metadata.name },
        subjects: [{ kind: "ServiceAccount", namespace: "platform-control", name: "teardown-worker" }] });
      expect(role).toMatchObject({ kind: "Role", metadata: { namespace }, rules: [
        { apiGroups: ["batch"], resources: ["jobs"], verbs: ["delete"], resourceNames: [name] },
      ] });
      active.set(role.metadata.name, role.rules);
    }),
    revoke: vi.fn<TeardownJobPort["revoke"]>(async ({ items }) => {
      active.delete(items[0].metadata.name);
    }),
    delete: vi.fn(async (target: ConditionalObjectDelete) => {
      const allows = (name: string) => [...active.values()].flat().some(rule => rule.resourceNames.includes(name));
      expect(allows(target.ref.name)).toBe(true);
      expect(allows("sibling")).toBe(false);
      return remove(target);
    }),
  };
  const installer = { delete: remove, jobs, fence: fencePort() };
  const schedule = { ref: { kind: "CronJob" as const, namespace, name: "scheduled-drill" }, ...version,
    conditions: [], podTemplateLabels: { "job-name": "geo-drill" } };
  observations.set(key(schedule.ref), schedule);
  expect(await cleanupNetworkPolicies(plan, execution, kubeRead, installer)).toBeUndefined();
  expect(jobs.grant).not.toHaveBeenCalled();
  // A surviving grant of this cluster is reconciled before any teardown work, Job or not.
  expect(jobs.revoke).toHaveBeenCalledTimes(1);
  expect(remove).not.toHaveBeenCalled();
  observations.delete(key(schedule.ref));
  remove.mockResolvedValueOnce({ ...version, disposition: "pending" });
  expect(await cleanupNetworkPolicies(plan, execution, kubeRead, installer)).toBeUndefined();
  expect(remove).toHaveBeenCalledExactlyOnceWith({ ...job, propagationPolicy: "Foreground" });
  expect(active.size).toBe(0);
  objects.set(key(ref), { ...version, resourceVersion: "15" });
  await expect(cleanupNetworkPolicies(plan, execution, kubeRead, installer)).rejects.toBeInstanceOf(ConditionalWriteConflict);
  expect(active.size).toBe(0);
  objects.set(key(ref), version);
  expect((await service.applyLifecycle(plan, execution)).outcome).toBe("partial");
  expect(await cleanupNetworkPolicies(plan, execution, kubeRead, installer)).toBeDefined();
  expect(active.size).toBe(0);
  // Every run first reconciles the cluster-keyed grant before granting anew.
  expect(jobs.revoke).toHaveBeenCalledTimes(jobs.grant.mock.calls.length + 4);
  expect(jobs.grant.mock.calls.every(([grant]) =>
    grant.items.every(item => item.metadata.name === expectedGrantName))).toBe(true);
  expect(jobs.revoke.mock.calls.every(([grant]) =>
    grant.items[0].metadata.annotations?.["sentbase.io/teardown-plan"] === plan.planDigest)).toBe(true);
  expect(remove.mock.calls.slice(3).map(([target]) => target.ref.kind)).toEqual(["NetworkPolicy", "NetworkPolicy", "NetworkPolicy"]);
});

it("expires and reconciles the teardown Job grant across an interrupted run", async () => {
  const { context, kubeRead, objects, observations, remove } = memoryKube();
  const cluster = { ref: { kind: "Cluster" as const, namespace, name: "geo" }, expected: version };
  const { policyInstallation, approvedObjects } = teardownInventory("geo", true);
  for (const { ref, podLabels } of policyInstallation.policies) {
    objects.set(key(ref), version);
    observations.set(key(ref), { ref, ...version, conditions: [], deletionTimestamp: null,
      networkPolicySpec: { podSelector: { matchLabels: podLabels } } });
  }
  const ref = { kind: "Job" as const, namespace, name: "geo-drill" };
  const job = { ref, expected: version };
  objects.set(key(ref), version);
  const live: SafeObservation = { ref, ...version, conditions: [], jobPodLabels: {} };
  observations.set(key(ref), live);
  const plan = planScratchTeardown({ cluster, approvedObjects: [cluster, ...approvedObjects, job],
    policyInstallation, drillEvidenceHash: "a".repeat(64) });
  const execution = { ...context, planDigest: plan.planDigest };
  const active = new Map<string, readonly { resourceNames: string[] }[]>();
  let lostRevocation = true;
  const jobs = {
    actor: "system:serviceaccount:platform-control:teardown-worker",
    grant: vi.fn<TeardownJobPort["grant"]>(async ({ items }) => {
      const [role, binding] = items;
      // The grant identity is tied to the approved plan and carries its own bounded expiry.
      expect(role!.metadata.annotations).toMatchObject({ "sentbase.io/teardown-plan": plan.planDigest });
      expect(binding!.metadata.annotations).toMatchObject({ "sentbase.io/teardown-plan": plan.planDigest });
      const expires = Date.parse(role!.metadata.annotations!["sentbase.io/teardown-expires"]!);
      expect(expires).toBeGreaterThan(Date.now());
      expect(expires).toBeLessThanOrEqual(Date.now() + 16 * 60_000);
      active.set(role!.metadata.name, role!.rules);
    }),
    revoke: vi.fn<TeardownJobPort["revoke"]>(async ({ items }) => {
      // Process loss: revoking the grant that is currently active is what gets lost.
      if (lostRevocation && active.has(items[0].metadata.name)) throw Error("binding delete refused");
      active.delete(items[0].metadata.name);
    }),
    delete: vi.fn(async (target: ConditionalObjectDelete) => {
      const allows = (name: string) => [...active.values()].flat().some(rule => rule.resourceNames.includes(name));
      expect(allows(target.ref.name)).toBe(true);
      return remove(target);
    }),
  };
  // First run: the Job delete is granted, then the process is lost before revocation.
  await expect(cleanupNetworkPolicies(plan, execution, kubeRead, { delete: remove, jobs, fence: fencePort() }))
    .rejects.toThrow(/binding delete refused/);
  expect(active.size).toBe(1);
  const grantName = jobs.grant.mock.calls[0]![0].items[0]!.metadata.name;
  expect(grantName).toMatch(/^sentbase-teardown-[a-f0-9]{45}$/);
  // Retry with the Job already gone: the surviving grant is revoked before any new teardown.
  lostRevocation = false;
  const receipt = await cleanupNetworkPolicies(plan, execution, kubeRead, { delete: remove, jobs, fence: fencePort() });
  expect(receipt).toBeDefined();
  expect(jobs.grant).toHaveBeenCalledTimes(1);
  expect(jobs.revoke).toHaveBeenCalledWith(expect.objectContaining({
    items: [expect.objectContaining({ metadata: expect.objectContaining({ name: grantName }) }),
      expect.objectContaining({ metadata: expect.objectContaining({ name: grantName }) })],
  }));
  expect(active.size).toBe(0);
  expect(remove.mock.calls.map(([target]) => target.ref.kind)).toEqual(["Job", "NetworkPolicy", "NetworkPolicy", "NetworkPolicy"]);
});

it("revokes the prior grant and fence when a replanned teardown approves no Job", async () => {
  const { context, kubeRead, objects, observations, remove } = memoryKube();
  const cluster = { ref: { kind: "Cluster" as const, namespace, name: "geo" }, expected: version };
  const { policyInstallation, approvedObjects } = teardownInventory("geo", true);
  for (const { ref, podLabels } of policyInstallation.policies) {
    objects.set(key(ref), version);
    observations.set(key(ref), { ref, ...version, conditions: [], deletionTimestamp: null,
      networkPolicySpec: { podSelector: { matchLabels: podLabels } } });
  }
  // The interrupted run saw the drill Job live; the replanned run no longer does.
  const jobRef = { kind: "Job" as const, namespace, name: "geo-drill" };
  objects.set(key(jobRef), version);
  observations.set(key(jobRef), { ref: jobRef, ...version, conditions: [], jobPodLabels: {} });
  const withJob = planScratchTeardown({ cluster, approvedObjects: [cluster, ...approvedObjects,
    { ref: jobRef, expected: version }], policyInstallation, drillEvidenceHash: "a".repeat(64) });
  // A concurrent revision change replans the teardown after the Job was already deleted.
  const replanned = planScratchTeardown({ cluster, approvedObjects: [cluster, ...approvedObjects],
    policyInstallation, drillEvidenceHash: "b".repeat(64) });
  expect(replanned.planDigest).not.toBe(withJob.planDigest);
  const grants = new Map<string, { plan: string }>();
  const jobs = {
    actor: "system:serviceaccount:platform-control:teardown-worker",
    grant: vi.fn<TeardownJobPort["grant"]>(async ({ items }) => {
      grants.set(items[0]!.metadata.name, { plan: items[0]!.metadata.annotations!["sentbase.io/teardown-plan"]! });
    }),
    revoke: vi.fn<TeardownJobPort["revoke"]>(async ({ items }) => {
      grants.delete(items[0]!.metadata.name);
    }),
    delete: vi.fn(remove),
  };
  // Run 1 granted for the first plan, deleted the Job, then lost the process before revoking:
  // the grant survives under the cluster identity the replanned teardown resolves to.
  const priorName = "sentbase-teardown-" + digest({ namespace, name: "geo" }).slice(0, 45);
  grants.set(priorName, { plan: withJob.planDigest });
  // Run 1 deleted the Job before it was lost, so the replanned plan approves none.
  objects.delete(key(jobRef));
  observations.delete(key(jobRef));
  // The replanned run approves no Job, so its grant names no Job DELETE; it must still revoke
  // the grant the interrupted plan left under the same cluster identity before a receipt.
  const fence = fencePort();
  const receipt = await cleanupNetworkPolicies(replanned, { ...context, planDigest: replanned.planDigest },
    kubeRead, { delete: remove, jobs, fence });
  expect(receipt).toBeDefined();
  // A job-less plan never grants, but its reconciliation revoke removes the survivor.
  expect(jobs.grant).not.toHaveBeenCalled();
  expect(jobs.revoke).toHaveBeenCalledTimes(1);
  expect(grants.size).toBe(0);
  const revoked = jobs.revoke.mock.calls[0]![0];
  expect(revoked.items[0]!.metadata.name).toBe(priorName);
  // The revoke is scoped to the cluster and carries the current plan that performs it.
  expect(revoked.items[0]!.metadata.annotations).toMatchObject({
    "sentbase.io/teardown-plan": replanned.planDigest,
  });
  expect(revoked.items[0]!.metadata.labels).toMatchObject({
    "sentbase.io/teardown-namespace": namespace, "sentbase.io/teardown-cluster": "geo",
  });
  expect(revoked.items[0]!.rules[0]!.resourceNames).not.toContain(jobRef.name);
  // The replanned fence is keyed to the retiring cluster, so it removes the fence of either plan.
  const fenceName = "sentbase-teardown-fence-" + digest({ namespace, name: "geo" }).slice(0, 39);
  expect(fence.fence.mock.calls[0]![0].items[0]!.metadata).toMatchObject({ name: fenceName,
    annotations: { "sentbase.io/teardown-plan": replanned.planDigest } });
  expect(fence.unfence.mock.calls[0]![0].items[0]!.metadata.name).toBe(fenceName);
  // Only policy deletion runs through the installer port; the drain used the worker grant.
  expect(remove.mock.calls.map(([target]) => target.ref.kind))
    .toEqual(["NetworkPolicy", "NetworkPolicy", "NetworkPolicy"]);
});

it("fences workload admission between the final pod check and policy deletion", async () => {
  const { context, kubeRead, objects, observations, remove } = memoryKube();
  const cluster = { ref: { kind: "Cluster" as const, namespace, name: "geo" }, expected: version };
  const { policyInstallation, approvedObjects } = teardownInventory("geo", true);
  for (const { ref, podLabels } of policyInstallation.policies) {
    objects.set(key(ref), version);
    observations.set(key(ref), { ref, ...version, conditions: [], deletionTimestamp: null,
      networkPolicySpec: { podSelector: { matchLabels: podLabels } } });
  }
  const plan = planScratchTeardown({ cluster, approvedObjects: [cluster, ...approvedObjects],
    policyInstallation, drillEvidenceHash: "a".repeat(64) });
  const execution = { ...context, planDigest: plan.planDigest };
  const admission = { ref: { kind: "Job" as const, namespace, name: "raced" }, ...version,
    conditions: [], jobPodLabels: { "cnpg.io/cluster": "geo" } };
  let fenced = false;
  const deleting = vi.fn(async (target: ConditionalObjectDelete): Promise<WriteResult> => {
    // A pod-producing workload is admitted right after the final pod check, at the first
    // policy deletion: the fence must refuse it, so no matching workload can appear.
    if (target.ref.kind === "NetworkPolicy" && !fenced && !observations.has(key(admission.ref)))
      observations.set(key(admission.ref), admission);
    return remove(target);
  });
  const fence = {
    fence: vi.fn<TeardownFencePort["fence"]>(async rendered => {
      const [vap, binding] = rendered.items;
      const name = "sentbase-teardown-fence-" + digest({ namespace, name: "geo" }).slice(0, 39);
      expect(vap).toMatchObject({
        kind: "ValidatingAdmissionPolicy",
        metadata: { name },
        spec: {
          failurePolicy: "Fail",
          matchConstraints: {
            namespaceSelector: { matchLabels: { "kubernetes.io/metadata.name": namespace } },
            resourceRules: [
              { apiGroups: [""], resources: ["replicationcontrollers"], operations: ["CREATE"] },
              { apiGroups: [""], resources: ["pods", "pods/status"], operations: ["CREATE", "UPDATE"] },
              { apiGroups: ["batch"], resources: ["jobs", "cronjobs"], operations: ["CREATE"] },
              { apiGroups: ["apps"], resources: ["deployments", "statefulsets", "replicasets", "daemonsets"], operations: ["CREATE"] },
              { apiGroups: ["postgresql.cnpg.io"], resources: ["clusters"], operations: ["CREATE"] },
            ],
          },
          validations: [
            { expression: "false", message: "Workload admission is frozen during teardown" },
            {
              // REST PATCH arrives as UPDATE; only a label change on an existing pod is refused.
              expression:
                "request.operation != 'CREATE' && has(object.metadata.labels) == has(oldObject.metadata.labels) && (!has(object.metadata.labels) || object.metadata.labels == oldObject.metadata.labels)",
              message: "Pod labels are frozen during teardown",
            },
          ],
        },
      });
      expect(binding).toMatchObject({ kind: "ValidatingAdmissionPolicyBinding",
        metadata: { name }, spec: { policyName: name, validationActions: ["Deny", "Audit"] } });
      fenced = true;
    }),
    unfence: vi.fn<TeardownFencePort["unfence"]>(async rendered => {
      expect(rendered.items.every(({ metadata }) => metadata.name ===
        "sentbase-teardown-fence-" + digest({ namespace, name: "geo" }).slice(0, 39))).toBe(true);
      expect(rendered.items.every(({ metadata }) => metadata.annotations?.["sentbase.io/teardown-plan"] === plan.planDigest))
        .toBe(true);
      fenced = false;
    }),
  };
  const receipt = await cleanupNetworkPolicies(plan, execution, kubeRead, { delete: deleting, fence });
  expect(receipt).toBeDefined();
  expect(observations.has(key(admission.ref))).toBe(false);
  expect(remove).toHaveBeenCalledTimes(3);
  expect(fence.fence).toHaveBeenCalledTimes(1);
  expect(fence.unfence).toHaveBeenCalledTimes(1);
  // The fence is installed before the final pod check and removed after the last policy deletion.
  const order = (mock: { mock: { invocationCallOrder: number[] } }) => mock.mock.invocationCallOrder[0]!;
  const list = vi.mocked(kubeRead.list);
  const listOrder = list.mock.invocationCallOrder[list.mock.calls.findIndex(([q]) => q.kind === "Pod")]!;
  expect(order(fence.fence)).toBeLessThan(listOrder);
  const lastPolicy = remove.mock.calls.filter(([target]) => target.ref.kind === "NetworkPolicy").length - 1;
  const lastDelete = deleting.mock.invocationCallOrder[lastPolicy]!;
  expect(order(fence.unfence)).toBeGreaterThan(lastDelete);
});

it("keeps the admission fence installed until every policy deletion is confirmed", async () => {
  const { context, kubeRead, objects, observations, remove } = memoryKube();
  const cluster = { ref: { kind: "Cluster" as const, namespace, name: "geo" }, expected: version };
  const { policyInstallation, approvedObjects } = teardownInventory("geo", true);
  for (const { ref, podLabels } of policyInstallation.policies) {
    objects.set(key(ref), version);
    observations.set(key(ref), { ref, ...version, conditions: [], deletionTimestamp: null,
      networkPolicySpec: { podSelector: { matchLabels: podLabels } } });
  }
  const plan = planScratchTeardown({ cluster, approvedObjects: [cluster, ...approvedObjects],
    policyInstallation, drillEvidenceHash: "a".repeat(64) });
  const execution = { ...context, planDigest: plan.planDigest };
  // The second policy reports a pending deletion after the first one is already gone.
  let pending = true;
  const deleteWith = (target: ConditionalObjectDelete) => remove(target);
  const deleting = vi.fn(async (target: ConditionalObjectDelete): Promise<WriteResult> => {
    const policies = remove.mock.calls.filter(([removed]) => removed.ref.kind === "NetworkPolicy").length;
    if (pending && target.ref.kind === "NetworkPolicy" && policies === 1) {
      return { uid: target.expected.uid, resourceVersion: target.expected.resourceVersion, disposition: "pending" };
    }
    return deleteWith(target);
  });
  const fence = fencePort();
  expect(await cleanupNetworkPolicies(plan, execution, kubeRead, { delete: deleting, fence })).toBeUndefined();
  // One policy is gone, so the namespace must stay fenced: isolation protection cannot be
  // removed while part of the policy inventory is already deleted.
  expect(remove.mock.calls.filter(([removed]) => removed.ref.kind === "NetworkPolicy")).toHaveLength(1);
  expect(fence.fence).toHaveBeenCalledTimes(1);
  expect(fence.unfence).not.toHaveBeenCalled();
  pending = false;
  const receipt = await cleanupNetworkPolicies(plan, execution, kubeRead, { delete: deleting, fence });
  expect(receipt).toBeDefined();
  expect(fence.unfence).toHaveBeenCalledTimes(1);
});

it("keeps every policy when no admission fence port is supplied", async () => {
  const { context, kubeRead, objects, observations, remove } = memoryKube();
  const cluster = { ref: { kind: "Cluster" as const, namespace, name: "geo" }, expected: version };
  const { policyInstallation, approvedObjects } = teardownInventory("geo", true);
  for (const { ref, podLabels } of policyInstallation.policies) {
    objects.set(key(ref), version);
    observations.set(key(ref), { ref, ...version, conditions: [], deletionTimestamp: null,
      networkPolicySpec: { podSelector: { matchLabels: podLabels } } });
  }
  const plan = planScratchTeardown({ cluster, approvedObjects: [cluster, ...approvedObjects],
    policyInstallation, drillEvidenceHash: "a".repeat(64) });
  expect(await cleanupNetworkPolicies(plan, { ...context, planDigest: plan.planDigest }, kubeRead, { delete: remove }))
    .toBeUndefined();
  expect(remove).not.toHaveBeenCalled();
});

it.each(["scratch", "retire"])("orphan-deletes only approved revisions in dependency order with %s evidence and retains PVCs", async purpose => {
  const { service, context, objects, observations, kubeRead, remove } = memoryKube();
  const cluster = { ref: { kind: "Cluster" as const, namespace, name: "geo" }, expected: version };
  const db = { ref: { kind: "Database", namespace, name: "maps" }, expected: version };
  const backup = { ref: { kind: "Backup", namespace, name: "geo-001" }, expected: version };
  const schedule = { ref: { kind: "ScheduledBackup", namespace, name: "geo" }, expected: version };
  const { policyInstallation, approvedObjects: policies } = teardownInventory("geo", purpose === "scratch");
  const pvc = { ref: { kind: "PersistentVolumeClaim", namespace, name: "geo-1" }, expected: version };
  const build = (approvedObjects: typeof db[], evidence: string) => purpose === "scratch"
    ? planScratchTeardown({ cluster, approvedObjects, policyInstallation, drillEvidenceHash: evidence })
    : planRetirement({ cluster, approvedObjects, policyInstallation, acceptanceEvidenceHash: evidence });
  const evidence = "a".repeat(64);
  for (const target of [...policies, cluster, db, backup, schedule, pvc]) objects.set(key(target.ref), version);
  for (const { ref, podLabels } of policyInstallation.policies)
    observations.set(key(ref), { ref, ...version, conditions: [], networkPolicySpec: { podSelector: { matchLabels: podLabels } } });
  for (const target of [cluster, db, backup, schedule])
    observations.set(key(target.ref), { ref: target.ref as SafeObservation["ref"], ...version, conditions: [] });
  expect(() => build([db, cluster], "")).toThrow();
  expect(() => build([db], evidence)).toThrow();
  expect(() => build([cluster, pvc], evidence)).toThrow();
  expect(() => build([cluster, { ...db, ref: { ...db.ref, namespace: "other" } }], evidence)).toThrow();
  // Pass objects in reverse order; teardown must sort: ScheduledBackup, Backup, Database, Cluster, NetworkPolicy.
  const action = build([...policies, cluster, db, backup, schedule], evidence);
  expect(action.steps.map(s => s.verb === "delete" && s.change.ref.kind)).toEqual([
    "ScheduledBackup", "Backup", "Database", "Cluster", ...policies.map(({ ref }) => ref.kind),
  ]);
  const op = { ...context, planDigest: action.planDigest };
  expect((await service.applyLifecycle(action, { ...op, planDigest: "unapproved" })).outcome).toBe("refused");
  expect(remove).not.toHaveBeenCalled();
  expect((await service.applyLifecycle(action, op)).outcome).toBe("partial");
  expect(remove.mock.calls.map(([s]) => s)).toEqual([schedule, backup, db, cluster].map(t => ({ ...t, propagationPolicy: "Orphan" })));
  expect(policies.every(({ ref }) => objects.has(key(ref)))).toBe(true);
  expect(objects.has(key(pvc.ref))).toBe(true);
  const installerDelete = vi.fn(remove.getMockImplementation()!);
  observations.set(key(cluster.ref), { ref: cluster.ref, ...version, conditions: [], deletionTimestamp: "2026-12-03T12:00:00Z" });
  expect(await cleanupNetworkPolicies(action, op, kubeRead, { delete: installerDelete, fence: fencePort() })).toBeUndefined();
  expect(installerDelete).not.toHaveBeenCalled();
  observations.delete(key(cluster.ref));

  const policyCleanup = await cleanupNetworkPolicies(action, op, kubeRead, { delete: installerDelete, fence: fencePort() });
  expect(installerDelete).toHaveBeenCalledTimes(policies.length);
  expect((await service.applyLifecycle(action, op)).outcome).toBe("partial");
  expect((await service.applyLifecycle(action, { ...op, policyCleanup: { ...policyCleanup!, inventoryDigest: "missing" } })).outcome).toBe("partial");
  expect((await service.applyLifecycle(action, { ...op, policyCleanup })).outcome).toBe("applied");
  expect(remove).toHaveBeenCalledTimes(4);
});

it("keeps teardown isolation for surviving pods and refuses a same-name policy replacement", async () => {
  const { service, context, kubeRead, objects, observations, remove } = memoryKube();
  const cluster = { ref: { kind: "Cluster" as const, namespace, name: "geo" }, expected: version };
  const policyRef = { kind: "NetworkPolicy" as const, namespace, name: "geo-egress" };
  const { policyInstallation, approvedObjects: policies } = teardownInventory("geo");
  const action = planRetirement({ cluster, approvedObjects: [cluster, ...policies], policyInstallation, acceptanceEvidenceHash: "a".repeat(64) });
  const op = { ...context, planDigest: action.planDigest };
  objects.set(key(cluster.ref), version);
  observations.set(key(cluster.ref), { ref: cluster.ref, ...version, conditions: [] });
  const pod = { ref: { kind: "Pod" as const, namespace, name: "geo-1" }, ...version, conditions: [], clusterName: "geo" };
  observations.set(key(pod.ref), pod);

  expect((await service.applyLifecycle(action, op)).outcome).toBe("partial");
  expect(kubeRead.list).toHaveBeenCalledWith({ kind: "Pod", namespace, labels: { "cnpg.io/cluster": "geo" } });
  const installerDelete = vi.fn(remove.getMockImplementation()!);
  const replacement = { uid: "replacement", resourceVersion: "26" };
  objects.set(key(policyRef), replacement);
  observations.set(key(policyRef), { ref: policyRef, ...replacement, conditions: [],
    networkPolicySpec: { podSelector: { matchLabels: { "cnpg.io/cluster": "geo" } } } });
  expect(await cleanupNetworkPolicies(action, op, kubeRead, { delete: installerDelete, fence: fencePort() })).toBeUndefined();
  expect(installerDelete).not.toHaveBeenCalled();
  observations.delete(key(pod.ref));
  await expect(cleanupNetworkPolicies(action, op, kubeRead, { delete: installerDelete, fence: fencePort() })).rejects.toBeInstanceOf(ConditionalWriteConflict);
  expect(objects.get(key(policyRef))).toEqual(replacement);
  expect((await service.applyLifecycle(action, op)).outcome).toBe("partial");
});

it("plans PITR recovery to an isolated scratch namespace with a separate read-only identity", () => {
  const { plan } = memoryKube();
  const sourcePolicy = policy().namespacePolicy;
  const scratch = {
    namespace: "geo-scratch",
    maxStorage: "16Gi",
    maxInstances: 1,
    requirePhysicalBackup: false,
    credentialSecret: "restore-auth",
    recovery: { store: "geo-store", prefix: sourcePolicy.assignedBackupPrefix! },
  };
  const recoveryInput = {
    source: plan.target,
    sourcePolicy,
    scratch,
    name: "geo-pitr-01",
    targetTime: "2026-11-28T20:52:57.377790Z",
    parameterName: "sentbase-cnpg-policy",
    endpointURL: "http://10.43.0.9:9000",
    pathStyle: true,
  };
  expect(() => planRecovery({ ...recoveryInput, egress: undefined! })).toThrow(/egress/i);
  const { egress } = policy();
  const recovery = planRecovery({ ...recoveryInput, egress });
  expect(recovery.action).toBe("pitr-recovery");
  expect(recovery.secretIntents).toEqual([{ namespace: "geo-scratch", name: "restore-auth", role: "restore-read-only" }]);
  expect(recovery.cluster).toMatchObject({
    metadata: { name: "geo-pitr-01", namespace: "geo-scratch" },
    spec: {
      instances: 1,
      enableSuperuserAccess: false,
      bootstrap: { recovery: { source: plan.target.name, recoveryTarget: { targetTime: "2026-11-28T20:52:57.377790Z" } } },
      externalClusters: [
        {
          name: plan.target.name,
          plugin: {
            name: "barman-cloud.cloudnative-pg.io",
            parameters: { barmanObjectName: "geo-store", serverName: plan.target.name },
          },
        },
      ],
    },
  });
  expect(recovery.cluster.spec).not.toHaveProperty("backup");
  expect(recovery.cluster.spec).not.toHaveProperty("plugins");
  expect(recovery.networkPolicy.spec.ingress).toHaveLength(2);
  expect(recovery.networkPolicy.spec.ingress[1]).toEqual({
    from: [{ podSelector: { matchLabels: { "sentbase.io/role": "recovery-drill", "sentbase.io/recovery": "geo-pitr-01" } } }],
    ports: [{ protocol: "TCP", port: 5432 }],
  });
  const egressRecovery = planRecovery({
    source: plan.target,
    sourcePolicy,
    scratch,
    name: "geo-pitr-03",
    targetTime: "2026-11-28T20:52:57.377790Z",
    parameterName: "sentbase-cnpg-policy",
    egress,
  });
  expect(egressRecovery.clusterEgress).toMatchObject({
    kind: "NetworkPolicy",
    metadata: { namespace: "geo-scratch" },
    spec: { podSelector: { matchLabels: { "cnpg.io/cluster": "geo-pitr-03" } }, policyTypes: ["Egress"] },
  });
  expect(egressRecovery.drillEgress).toMatchObject({
    kind: "NetworkPolicy",
    metadata: { name: "geo-pitr-03-drill-egress", namespace: "geo-scratch" },
    spec: {
      podSelector: { matchLabels: { "sentbase.io/role": "recovery-drill", "sentbase.io/recovery": "geo-pitr-03" } },
      policyTypes: ["Egress"],
    },
  });
  expect(egressRecovery.clusterEgress?.spec.podSelector).not.toEqual({});
  expect(JSON.stringify([egressRecovery.clusterEgress, egressRecovery.drillEgress])).not.toContain("0.0.0.0/0");
  const customDrill = planRecovery({
    source: plan.target,
    sourcePolicy,
    scratch,
    name: "geo-pitr-02",
    targetTime: "2026-11-28T20:52:57.377790Z",
    parameterName: "sentbase-cnpg-policy",
    drillPodSelector: { "job-name": "extract-single-db" },
    egress,
  });
  expect(customDrill.networkPolicy.spec.ingress[1]).toEqual({
    from: [{ podSelector: { matchLabels: { "job-name": "extract-single-db", "sentbase.io/recovery": "geo-pitr-02" } } }],
    ports: [{ protocol: "TCP", port: 5432 }],
  });
  for (const invalid of [
    { targetTime: "2026-11-28" },
    { targetTime: "2026-11-31T20:52:57Z" },
    { scratch: { ...scratch, namespace: sourcePolicy.namespace } },
    { scratch: { ...scratch, credentialSecret: sourcePolicy.credentialSecret } },
    { scratch: { ...scratch, requirePhysicalBackup: true } },
    { scratch: { ...scratch, recovery: { store: "geo-store", prefix: "s3://foreign/prefix" } } },
    { scratch: { ...scratch, maxStorage: "1Gi" } },
    { drillPodSelector: {} },
  ]) {
    expect(() =>
      planRecovery({
        source: plan.target,
        sourcePolicy,
        scratch,
        name: "geo-pitr-01",
        targetTime: "2026-11-28T20:52:57Z",
        parameterName: "sentbase-cnpg-policy",
        egress,
        ...invalid,
      }),
    ).toThrow(/PITR/);
  }
});

it("isolates concurrent recovery drill selectors within one scratch namespace", () => {
  const { plan } = memoryKube();
  const sourcePolicy = policy().namespacePolicy;
  const scratch = {
    namespace: "geo-scratch",
    maxStorage: "16Gi",
    maxInstances: 1,
    requirePhysicalBackup: false,
    credentialSecret: "restore-auth",
    recovery: { store: "geo-store", prefix: sourcePolicy.assignedBackupPrefix! },
  };
  const base = {
    source: plan.target,
    sourcePolicy,
    scratch,
    targetTime: "2026-11-28T20:52:57.377790Z",
    parameterName: "sentbase-cnpg-policy",
    egress: policy().egress,
  };
  const first = planRecovery({ ...base, name: "geo-pitr-01" });
  const second = planRecovery({ ...base, name: "geo-pitr-02" });
  // A policy selects a pod only when every matchLabel is present on the pod.
  const selects = (matchLabels: Record<string, string>, podLabels: Record<string, string>) =>
    Object.entries(matchLabels).every(([label, value]) => podLabels[label] === value);
  const firstDrill = { "sentbase.io/role": "recovery-drill", "sentbase.io/recovery": "geo-pitr-01" };
  const secondDrill = { "sentbase.io/role": "recovery-drill", "sentbase.io/recovery": "geo-pitr-02" };
  expect(selects(first.drillEgress.spec.podSelector.matchLabels, firstDrill)).toBe(true);
  expect(selects(first.drillEgress.spec.podSelector.matchLabels, secondDrill)).toBe(false);
  expect(selects(second.drillEgress.spec.podSelector.matchLabels, secondDrill)).toBe(true);
  expect(selects(second.drillEgress.spec.podSelector.matchLabels, firstDrill)).toBe(false);
  // Both policy selectors and the cleanup receipt's recorded pod labels carry the identity.
  expect(first.networkPolicy.spec.ingress[1]).toEqual({
    from: [{ podSelector: { matchLabels: { "sentbase.io/role": "recovery-drill", "sentbase.io/recovery": "geo-pitr-01" } } }],
    ports: [{ protocol: "TCP", port: 5432 }],
  });
  expect(policyPodLabels(first.drillEgress.spec)).toMatchObject(firstDrill);
  expect(policyPodLabels(second.drillEgress.spec)).toMatchObject(secondDrill);
});

it("fences and unfences app and ops writer roles (including CRD-defaulted -1) and patches Cluster hibernation annotations", () => {
  const observed: SafeObservation = {
    ref: { kind: "Cluster", namespace, name: "geo-pool" },
    ...version,
    conditions: [],
    annotations: null,
    managedRoles: [
      { name: "app_geo", connectionLimit: -1 },
      { name: "app_geo_ops" },
      { name: "app_geo_ro", connectionLimit: -1 },
      { name: "app_maps", connectionLimit: 25 },
    ],
  };
  const writers = [
    { name: "app_geo", connectionLimit: undefined },
    { name: "app_geo_ops", connectionLimit: undefined },
    { name: "app_maps", connectionLimit: 25 },
  ];
  const fenced = planRoleFence(observed, writers, true);
  expect(fenced.action).toBe("role-fence");
  expect(fenced.steps[0]).toMatchObject({
    verb: "patch",
    change: {
      ref: observed.ref,
      patch: [
        { op: "test", path: "/metadata/uid", value: version.uid },
        { op: "test", path: "/metadata/resourceVersion", value: version.resourceVersion },
        { op: "test", path: "/spec/managed/roles/0/name", value: "app_geo" },
        { op: "add", path: "/spec/managed/roles/0/connectionLimit", value: 0 },
        { op: "test", path: "/spec/managed/roles/1/name", value: "app_geo_ops" },
        { op: "add", path: "/spec/managed/roles/1/connectionLimit", value: 0 },
        { op: "test", path: "/spec/managed/roles/3/name", value: "app_maps" },
        { op: "add", path: "/spec/managed/roles/3/connectionLimit", value: 0 },
      ],
    },
  });
  const afterFence: SafeObservation = {
    ...observed,
    managedRoles: [
      { name: "app_geo", connectionLimit: 0 },
      { name: "app_geo_ops", connectionLimit: 0 },
      { name: "app_geo_ro", connectionLimit: -1 },
      { name: "app_maps", connectionLimit: 0 },
    ],
  };
  const unfenced = planRoleFence(afterFence, writers, false);
  expect(unfenced.action).toBe("role-unfence");
  expect(unfenced.steps[0]).toMatchObject({
    verb: "patch",
    change: {
      patch: expect.arrayContaining([
        { op: "remove", path: "/spec/managed/roles/0/connectionLimit" },
        { op: "remove", path: "/spec/managed/roles/1/connectionLimit" },
        { op: "add", path: "/spec/managed/roles/3/connectionLimit", value: 25 },
      ]),
    },
  });
  expect(() => planRoleFence(observed, [{ name: "app_geo_ro" }], true)).toThrow();
  expect(() => planRoleFence(observed, [{ name: "missing" }], true)).toThrow();
  expect(() => planRoleFence(observed, writers, false)).toThrow();

  const hibernateFromNull = planHibernation(observed, true);
  expect(hibernateFromNull.action).toBe("hibernate");
  expect(hibernateFromNull.steps[0]).toMatchObject({
    verb: "patch",
    change: {
      patch: expect.arrayContaining([
        { op: "add", path: "/metadata/annotations", value: { "cnpg.io/hibernation": "on" } },
      ]),
    },
  });
  const resumeFromMap = planHibernation({ ...observed, annotations: { "cnpg.io/hibernation": "on" } }, false);
  expect(resumeFromMap.action).toBe("resume");
  expect(resumeFromMap.steps[0]).toMatchObject({
    verb: "patch",
    change: {
      patch: expect.arrayContaining([
        { op: "add", path: "/metadata/annotations/cnpg.io~1hibernation", value: "off" },
      ]),
    },
  });
  expect(() => planHibernation({ ...observed, annotations: undefined }, true)).toThrow(/annotations/);
});

it("plans pool split, merge and pooled app restore targets with routing and revision preconditions", async () => {
  const { service, context, objects, observations, apply } = memoryKube();
  const poolPolicy = policy("same-tenant-pool");
  const first = { ...request(), migration: { from: "legacy/geo", method: "dump-restore" as const } };
  const second = { ...request(), app: "maps-api", name: "maps" };
  const initialPool = service.plan([request(), second], poolPolicy, quota());
  const firstSlot = initialPool.target.slots.find((s) => s.request.name === "geo")!;
  const secondSlot = initialPool.target.slots.find((s) => s.request.name === "maps")!;
  const poolUsage = {
    ...quota(),
    used: { ...initialPool.required, pods: initialPool.target.instances + 2 },
  };
  const receipt = {
    tenant: first.tenant,
    environment: first.environment,
    app: first.app,
    name: first.name,
    cluster: { namespace, name: initialPool.target.name },
    database: firstSlot.database,
    owner: firstSlot.owner,
    receiptDigest: "a".repeat(64),
  };

  // 1. Split first app out of the pool (even when existingRequests retain historical migration stanzas) to a fresh dedicated target.
  const split = planSplit({
    moveId: "split-geo-01",
    request: { ...first, placement: "dedicated" },
    existingRequests: [first, second],
    policy: policy("dedicated"),
    sourcePolicy: poolPolicy,
    quota: poolUsage,
    activeRoutingReceipt: receipt,
  });
  expect(split.target.placement).toBe("dedicated");
  expect(split.remainingSlots.map((s) => s.name)).toEqual([secondSlot.name]);
  expect(() =>
    planSplit({
      moveId: "split-geo-01",
      request: first,
      existingRequests: [first, second],
      policy: policy("dedicated"),
      sourcePolicy: poolPolicy,
      quota: poolUsage,
      activeRoutingReceipt: { ...receipt, database: "wrong_db" },
    }),
  ).toThrow(/routing receipt/);

  // 2. Merge a third app into the existing pool with revision checks on NetworkPolicy, Cluster and ScheduledBackup.
  const third = { ...request(), app: "Elevation", name: "dem", access: first.access };
  third.app = "dem-api";
  const revisions = {
    networkPolicy: { uid: "np-1", resourceVersion: "10" },
    clusterEgress: { uid: "egress-1", resourceVersion: "9" },
    cluster: { uid: "cl-1", resourceVersion: "11" },
    scheduledBackup: { uid: "sb-1", resourceVersion: "12" },
  };
  const mergeInput = {
    moveId: "merge-dem-01",
    request: third,
    existingRequests: [first, second],
    revisions,
    policy: poolPolicy,
    quota: poolUsage,
    activeRoutingReceipt: {
      tenant: third.tenant,
      environment: third.environment,
      app: third.app,
      name: third.name,
      cluster: { namespace, name: "pg-legacy-dem" },
      database: "dem",
      owner: "dem",
      receiptDigest: "b".repeat(64),
    },
    moveSource: { state: "external" as const },
  };
  const merge = planMerge(mergeInput);
  expect(merge.changes.map((c) => [c.object.kind, c.expected])).toEqual([
    ["NetworkPolicy", revisions.networkPolicy],
    ["NetworkPolicy", revisions.clusterEgress],
    ["Cluster", revisions.cluster],
    ["Database", "absent"],
    ["ScheduledBackup", revisions.scheduledBackup],
  ]);
  expect(merge.changes[1]?.object).toEqual(merge.clusterEgress);
  const legacy = planMerge({ ...mergeInput, revisions: { ...revisions, clusterEgress: "absent" } } as Parameters<typeof planMerge>[0]);
  expect(legacy.changes[1]).toEqual({ object: legacy.clusterEgress, expected: "absent" });
  expect(legacy.planDigest).not.toBe(merge.planDigest);
  const { clusterEgress: _unobserved, ...unobserved } = revisions;
  expect(() => planMerge({ ...mergeInput, revisions: unobserved } as unknown as Parameters<typeof planMerge>[0])).toThrow(/egress/i);

  // Partial-retry reconciliation on UidAndVersion pool delta changes (planMerge):
  const mergeSecrets = merge.secretIntents.map(({ namespace, name }) => ({ kind: "Secret" as const, namespace, name, ...version }));
  for (const s of mergeSecrets) objects.set(key(s), version);
  const npRef = { kind: "NetworkPolicy", namespace, name: merge.networkPolicy.metadata.name };
  const clRef = { kind: "Cluster", namespace, name: merge.cluster.metadata.name };
  const sbRef = { kind: "ScheduledBackup", namespace, name: merge.scheduledBackup!.metadata.name };
  const policyInstallation = installPolicies(merge, observations);
  objects.set(key(clRef), { ...revisions.cluster });
  objects.set(key(sbRef), { ...revisions.scheduledBackup });
  let mergeAttempt = 0;
  apply.mockImplementation(async ({ object, expected }: ConditionalObjectChange): Promise<WriteResult> => {
    const ref = { kind: object.kind, namespace: object.metadata.namespace, name: object.metadata.name };
    const id = key(ref);
    const live = objects.get(id);
    if (expected === "absent") {
      if (live) throw new ConditionalWriteConflict();
      mergeAttempt++;
      if (mergeAttempt === 1) throw new Error("transient kube error on added Database");
      const created = { uid: "uid-" + ref.name, resourceVersion: "1" };
      objects.set(id, created);
      observations.set(id, {
        ref,
        ...created,
        conditions: [],
        labels: object.metadata.labels,
        annotations: object.metadata.annotations ?? null,
      });
      return { ...created, disposition: "applied" };
    }
    if (!live || live.uid !== expected.uid || live.resourceVersion !== expected.resourceVersion) {
      throw new ConditionalWriteConflict();
    }
    const updated = { uid: live.uid, resourceVersion: String(Number(live.resourceVersion) + 1) };
    objects.set(id, updated);
    observations.set(id, {
      ref,
      ...updated,
      conditions: [],
      labels: object.metadata.labels,
      annotations: object.metadata.annotations ?? null,
    });
    return { ...updated, disposition: "applied" };
  });
  const mergeContext = { ...context, planDigest: merge.planDigest, expectedSecrets: mergeSecrets, policyInstallation };
  const firstMergeRun = await service.applyTarget(merge, mergeContext);
  expect(firstMergeRun.outcome).toBe("partial");
  expect(firstMergeRun.writes?.map((w) => [w.ref.kind, w.disposition])).toEqual([
    ["Cluster", "applied"],
  ]);
  const retryMergeRun = await service.applyTarget(merge, mergeContext);
  expect(retryMergeRun.outcome).toBe("applied");
  expect(retryMergeRun.writes?.map((w) => [w.ref.kind, w.disposition])).toEqual([
    ["Cluster", "unchanged"],
    ["Database", "applied"],
    ["ScheduledBackup", "applied"],
  ]);
  // If UID drifted on a UidAndVersion precondition, retry must refuse:
  observations.set(key(npRef), { ...observations.get(key(npRef))!, uid: "replaced-uid" });
  expect((await service.applyTarget(merge, mergeContext)).outcome).toBe("refused");

  // 3. Pooled app restore target: clean replacement slot in-pool with retained-slot pg_hba denial, plus dedicated mode.
  const replaced = planPooledAppRestoreTarget({
    moveId: "restore-geo-01",
    request: first,
    existingRequests: [first, second],
    policy: poolPolicy,
    quota: poolUsage,
    activeRoutingReceipt: receipt,
    replacementId: "slot-v2",
    revisions,
  });
  expect(replaced.targetMode).toBe("pool-slot");
  expect(replaced.changes[1]).toEqual({ object: replaced.clusterEgress, expected: revisions.clusterEgress });
  expect(replaced.replacementSlot.request).toEqual(first);
  expect(replaced.replacementSlot.database).not.toBe(firstSlot.database);
  expect(replaced.replacementSlot.owner).not.toBe(firstSlot.owner);
  expect(replaced.cluster.spec.postgresql.pg_hba.slice(0, 3)).toEqual([
    `host ${firstSlot.database} ${firstSlot.owner} all reject`,
    `host ${firstSlot.database} ${firstSlot.owner}_ro all reject`,
    `host ${firstSlot.database} ${firstSlot.owner}_ops all reject`,
  ]);
  expect(replaced.refusalProbes).toContainEqual({ database: firstSlot.database, role: firstSlot.owner });
  expect(replaced.refusalProbes).toContainEqual({ database: firstSlot.database, role: replaced.replacementSlot.owner });
  // Ensure gatekeeper.applyTarget validates the computed planDigest of a pool delta plan.
  expect(
    (
      await service.applyTarget(merge, {
        ...context,
        planDigest: "0".repeat(64),
        expectedSecrets: mergeSecrets,
      })
    ).outcome,
  ).toBe("refused");

  const dedicatedRestore = planPooledAppRestoreTarget({
    moveId: "restore-geo-dedicated",
    request: first,
    existingRequests: [first, second],
    policy: poolPolicy,
    quota: poolUsage,
    activeRoutingReceipt: receipt,
    targetMode: "dedicated",
  });
  expect(dedicatedRestore.targetMode).toBe("dedicated");
  expect(dedicatedRestore.target.placement).toBe("dedicated");
});
