import { retainedSlotLogins, type LoginPair } from "../contracts/hba.js";
import { digest, isDigest } from "../contracts/outcome.js";
import { targetPlanDigest } from "./isolation.js";
import type { ConditionalObjectChange, UidAndVersion } from "../contracts/ports.js";
import { quantityBytes } from "../contracts/quantities.js";
import { dnsLabel, type DatabaseRequestV1 } from "../contracts/request.js";
import { planSlots, slotFor, type PlatformPolicy } from "./plan.js";
import type { Capacity, MoveSource, QuotaInput } from "./quota.js";
import type { DatabaseSlot } from "./render.js";

export interface SignedRoutingReceipt {
  tenant: string;
  environment: string;
  app: string;
  name: string;
  cluster: { namespace: string; name: string };
  database: string;
  owner: string;
  receiptDigest: string;
}

export interface PoolRevisions {
  cluster: UidAndVersion;
  networkPolicy: UidAndVersion;
  clusterEgress: "absent" | UidAndVersion;
  scheduledBackup?: UidAndVersion;
}

const emptyCapacity = (): Required<Capacity> => ({
  pods: 0,
  pvcs: 0,
  cpuMillis: 0,
  memoryBytes: 0,
  storageBytes: 0,
  cpuLimitMillis: 0,
  memoryLimitBytes: 0,
});

function validRevision(rev: UidAndVersion | undefined): rev is UidAndVersion {
  return Boolean(rev?.uid && rev.resourceVersion);
}

function assertRoutingReceipt(
  receipt: SignedRoutingReceipt | undefined,
  request: DatabaseRequestV1,
  expected?: { namespace: string; clusterName: string; database: string; owner: string },
) {
  if (
    !receipt ||
    !isDigest(receipt.receiptDigest) ||
    receipt.tenant !== request.tenant ||
    receipt.environment !== request.environment ||
    receipt.app !== request.app ||
    receipt.name !== request.name ||
    !dnsLabel.test(receipt.cluster.namespace) ||
    !dnsLabel.test(receipt.cluster.name) ||
    !receipt.database ||
    !receipt.owner
  )
    throw new Error("Missing or conflicting active routing receipt");
  if (
    expected &&
    (receipt.cluster.namespace !== expected.namespace ||
      receipt.cluster.name !== expected.clusterName ||
      receipt.database !== expected.database ||
      receipt.owner !== expected.owner)
  )
    throw new Error("Active routing receipt conflicts with source pool placement");
}

function observePool(slots: DatabaseSlot[], policy: PlatformPolicy) {
  const mode =
    slots[0]?.request.placement ??
    (policy.defaultPlacement === "dedicated" ? "same-tenant-pool" : policy.defaultPlacement);
  const normalized = slots.map((s) => {
    const { migration: _m, ...rest } = s.request;
    return {
      ...s,
      request: { ...rest, placement: mode },
    };
  });
  const pool = planSlots(
    normalized,
    { ...policy, defaultPlacement: mode },
    { namespace: policy.namespacePolicy.namespace, used: emptyCapacity(), hard: {} },
  );
  if (pool.target.placement === "dedicated") throw new Error("Expected a shared pool placement");
  const capacity: Required<Capacity> = { ...pool.quota.delta, pods: pool.target.instances };
  return { pool, capacity };
}

function deltaChanges(
  after: ReturnType<typeof planSlots>,
  addedSlot: DatabaseSlot,
  revisions: PoolRevisions,
) {
  if (revisions.clusterEgress !== "absent" && !validRevision(revisions.clusterEgress))
    throw new Error("Pool update requires the observed cluster egress revision or absence");
  if (
    !validRevision(revisions.cluster) ||
    !validRevision(revisions.networkPolicy) ||
    (after.scheduledBackup && !validRevision(revisions.scheduledBackup))
  )
    throw new Error("Pool update requires observed Cluster, NetworkPolicy and ScheduledBackup revisions");
  const addedDatabase = after.databases.find((d) => d.metadata.name === addedSlot.name);
  if (!addedDatabase) throw new Error("Missing rendered Database for added pool slot");
  const changes: ConditionalObjectChange[] = [
    { object: after.networkPolicy, expected: { ...revisions.networkPolicy } },
    { object: after.clusterEgress, expected: revisions.clusterEgress === "absent" ? "absent" : { ...revisions.clusterEgress } },
    { object: after.cluster, expected: { ...revisions.cluster } },
    { object: addedDatabase, expected: "absent" },
    ...(after.scheduledBackup
      ? [{ object: after.scheduledBackup, expected: { ...revisions.scheduledBackup! } }]
      : []),
  ];
  return {
    addedDatabase,
    changes,
    planDigest: targetPlanDigest(after.requestDigest, after.policyDigest, changes, after.secretIntents),
  };
}

export interface SplitInput {
  moveId: string;
  request: unknown;
  existingRequests: readonly unknown[];
  policy: PlatformPolicy;
  sourcePolicy?: PlatformPolicy;
  quota: QuotaInput;
  activeRoutingReceipt: SignedRoutingReceipt;
  moveSource?: MoveSource;
}

export function planSplit({
  moveId,
  request,
  existingRequests,
  policy,
  sourcePolicy,
  quota,
  activeRoutingReceipt,
  moveSource,
}: SplitInput) {
  if (!dnsLabel.test(moveId)) throw new Error("Expected a DNS-label moveId");
  const movingSlot = slotFor(request);
  const poolSlots = existingRequests.map((r) => slotFor(r));
  const sourceSlot = poolSlots.find((s) => s.name === movingSlot.name);
  if (poolSlots.length < 2 || !sourceSlot)
    throw new Error("Split requires a moving database that belongs to a multi-database source pool");
  const { pool: sourcePool, capacity: sourceCapacity } = observePool(poolSlots, sourcePolicy ?? policy);
  assertRoutingReceipt(activeRoutingReceipt, movingSlot.request, {
    namespace: sourcePool.target.namespace,
    clusterName: sourcePool.target.name,
    database: sourceSlot.database,
    owner: sourceSlot.owner,
  });
  const dedicatedSlot: DatabaseSlot = {
    ...movingSlot,
    request: { ...movingSlot.request, placement: "dedicated" },
  };
  const dedicatedPolicy: PlatformPolicy = { ...policy, defaultPlacement: "dedicated" };
  const resolvedSource: MoveSource =
    moveSource ??
    (sourcePool.target.namespace === dedicatedPolicy.namespacePolicy.namespace
      ? { state: "in-use", capacity: sourceCapacity }
      : { state: "external" });
  const planned = planSlots([dedicatedSlot], dedicatedPolicy, quota, resolvedSource);
  return {
    ...planned,
    moveId,
    sourceCluster: { namespace: sourcePool.target.namespace, name: sourcePool.target.name },
    sourceSlot,
    remainingSlots: poolSlots.filter((s) => s.name !== movingSlot.name),
  };
}

export interface MergeInput {
  moveId: string;
  request: unknown;
  existingRequests: readonly unknown[];
  revisions: PoolRevisions;
  policy: PlatformPolicy;
  quota: QuotaInput;
  activeRoutingReceipt: SignedRoutingReceipt;
  moveSource: MoveSource;
}

export function planMerge({
  moveId,
  request,
  existingRequests,
  revisions,
  policy,
  quota,
  activeRoutingReceipt,
  moveSource,
}: MergeInput) {
  if (!dnsLabel.test(moveId)) throw new Error("Expected a DNS-label moveId");
  const addedSlot = slotFor(request);
  const existingSlots = existingRequests.map((r) => slotFor(r));
  if (!existingSlots.length || existingSlots.some((s) => s.name === addedSlot.name))
    throw new Error("Merge requires an existing pool without the incoming database slot");
  const { pool: before, capacity: existingCapacity } = observePool(existingSlots, policy);
  assertRoutingReceipt(activeRoutingReceipt, addedSlot.request);
  if (
    activeRoutingReceipt.cluster.namespace === before.target.namespace &&
    activeRoutingReceipt.cluster.name === before.target.name
  )
    throw new Error("Incoming database is already routed to the destination pool");
  const after = planSlots([...existingSlots, addedSlot], policy, quota, moveSource, existingCapacity);
  const delta = deltaChanges(after, addedSlot, revisions);
  return {
    ...after,
    ...delta,
    moveId,
    addedSlot,
  };
}

export interface PooledAppRestoreInput {
  moveId: string;
  request: unknown;
  existingRequests: readonly unknown[];
  policy: PlatformPolicy;
  quota: QuotaInput;
  activeRoutingReceipt: SignedRoutingReceipt;
  targetMode?: "pool-slot" | "dedicated";
  replacementId?: string;
  revisions?: PoolRevisions;
  retainedLoginMembers?: readonly string[];
  moveSource?: MoveSource;
}

export function planPooledAppRestoreTarget({
  moveId,
  request,
  existingRequests,
  policy,
  quota,
  activeRoutingReceipt,
  targetMode,
  replacementId,
  revisions,
  retainedLoginMembers,
  moveSource,
}: PooledAppRestoreInput) {
  if (!dnsLabel.test(moveId)) throw new Error("Expected a DNS-label moveId");
  const oldSlot = slotFor(request);
  const existingSlots = existingRequests.map((r) => slotFor(r));
  if (!existingSlots.some((s) => s.name === oldSlot.name))
    throw new Error("Pooled app restore requires the existing slot in the pool");
  const { pool: before, capacity: existingCapacity } = observePool(existingSlots, policy);
  assertRoutingReceipt(activeRoutingReceipt, oldSlot.request);
  const mode = targetMode ?? (revisions ? "pool-slot" : "dedicated");
  if (mode === "dedicated") {
    const dedicatedSlot: DatabaseSlot = {
      ...oldSlot,
      request: { ...oldSlot.request, placement: "dedicated" },
    };
    const dedicatedPolicy: PlatformPolicy = { ...policy, defaultPlacement: "dedicated" };
    const resolvedSource: MoveSource =
      moveSource ??
      (before.target.namespace === dedicatedPolicy.namespacePolicy.namespace
        ? { state: "in-use", capacity: existingCapacity }
        : { state: "external" });
    const planned = planSlots([dedicatedSlot], dedicatedPolicy, quota, resolvedSource);
    return {
      ...planned,
      moveId,
      targetMode: "dedicated" as const,
      oldSlot,
      replacementSlot: dedicatedSlot,
      retainedLogins: [] as readonly LoginPair[],
    };
  }
  if (!replacementId || !dnsLabel.test(replacementId) || !revisions)
    throw new Error("In-pool replacement requires a DNS-label replacementId and observed pool revisions");
  const replacementSlot = slotFor(request, replacementId);
  const activeSlots = existingSlots.map((s) => (s.name === oldSlot.name ? replacementSlot : s));
  const retainedLogins = retainedSlotLogins(
    oldSlot.database,
    oldSlot.owner,
    retainedLoginMembers ?? [oldSlot.owner + "_ro", oldSlot.owner + "_ops"],
  );
  const resolvedSource: MoveSource = moveSource ?? { state: "external" };
  const after = planSlots(activeSlots, policy, quota, resolvedSource, existingCapacity, {
    storageBytes: quantityBytes(oldSlot.request.size.storage),
    logins: retainedLogins,
  });
  const delta = deltaChanges(after, replacementSlot, revisions);
  return {
    ...after,
    ...delta,
    moveId,
    targetMode: "pool-slot" as const,
    oldSlot,
    replacementSlot,
    retainedLogins,
  };
}
