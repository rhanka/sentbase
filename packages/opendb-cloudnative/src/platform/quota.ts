import { cpuMillis, quantityBytes } from "../contracts/quantities.js";
import { tenantJobRequests } from "../tenant/job.js";

export interface Capacity {
  pvcs: number;
  pods: number;
  cpuMillis: number;
  memoryBytes: number;
  storageBytes: number;
}
export interface QuotaSnapshot {
  namespace: string;
  used: Capacity;
  hard: Partial<Capacity>;
  // Other concurrent workloads outside the instance and move client budgets.
  overlap?: Capacity;
}
export const capacityDimensions = ["pvcs", "pods", "cpuMillis", "memoryBytes", "storageBytes"] as const;
const resources = {
  pvcs: ["persistentvolumeclaims", "count/persistentvolumeclaims"],
  pods: ["pods", "count/pods"],
  cpuMillis: ["requests.cpu", "cpu"],
  memoryBytes: ["requests.memory", "memory"],
  storageBytes: ["requests.storage"],
};
const empty = (): Capacity => ({ pods: 0, pvcs: 0, cpuMillis: 0, memoryBytes: 0, storageBytes: 0 });

export interface NamespaceResourceQuota {
  metadata: { namespace: string };
  spec?: { hard: Record<string, string> };
  status: { hard: Record<string, string>; used: Record<string, string> };
}
export type QuotaInput = QuotaSnapshot | NamespaceResourceQuota;
export function quotaSnapshot(quota: NamespaceResourceQuota): QuotaSnapshot {
  const result: QuotaSnapshot = { namespace: quota.metadata.namespace, used: empty(), hard: {} };
  for (const key of capacityDimensions) {
    const parse = (q: string | undefined) => {
      if (q === undefined) throw new Error("Missing ResourceQuota observation for " + key);
      if (q === "0") return 0;
      if (key === "cpuMillis") return cpuMillis(q);
      if (key === "memoryBytes" || key === "storageBytes") return quantityBytes(q);
      if (!/^\d+$/.test(q) || !Number.isSafeInteger(Number(q))) throw new Error("Invalid count for " + key);
      return Number(q);
    };
    for (const resource of resources[key]) {
      if (
        quota.spec &&
        resource in quota.spec.hard &&
        parse(quota.spec.hard[resource]) !== parse(quota.status.hard[resource])
      )
        throw new Error("ResourceQuota status is stale for " + resource);
      if (!(resource in quota.status.hard)) continue;
      const hard = parse(quota.status.hard[resource]),
        used = parse(quota.status.used[resource]);
      if (result.hard[key] === undefined || hard - used < result.hard[key]! - result.used[key]) {
        result.hard[key] = hard;
        result.used[key] = used;
      }
    }
  }
  return result;
}

export type InstanceAllocation = { state: "in-use" | "planned"; capacity: Capacity };
export type MoveSource = InstanceAllocation | { state: "external" }; // Outside the destination quota.

export interface QuotaReport {
  namespace: string;
  used: Capacity;
  hard: Partial<Capacity>;
  delta: Capacity;
  peak: Capacity;
  shortfall: Capacity;
}
export class InsufficientQuota extends Error {
  constructor(readonly report: QuotaReport) {
    super(
      "Insufficient quota for " +
        capacityDimensions
          .filter((k) => report.shortfall[k] > 0)
          .map((k) => k + " (need +" + report.delta[k] + ", short " + report.shortfall[k] + ")")
          .join(", "),
    );
  }
}

export function preflightQuota(
  input: QuotaInput,
  namespace: string,
  target: Capacity | InstanceAllocation,
  source?: MoveSource,
): QuotaReport {
  const snapshot = "metadata" in input ? quotaSnapshot(input) : input;
  if (snapshot.namespace !== namespace) throw new Error("Quota snapshot namespace mismatch");
  const destination = "state" in target ? target : { state: "planned", capacity: target };
  if (source && (destination.capacity.pods < 1 || (source.state !== "external" && source.capacity.pods < 1)))
    throw new Error("Move quota requires the footprint of each instance");
  const client = {
    ...empty(),
    pods: 1,
    cpuMillis: cpuMillis(tenantJobRequests.cpu),
    memoryBytes: quantityBytes(tenantJobRequests.memory),
  };
  const report: QuotaReport = {
    namespace,
    used: { ...snapshot.used },
    hard: { ...snapshot.hard },
    delta: empty(),
    peak: empty(),
    shortfall: empty(),
  };
  for (const key of capacityDimensions) {
    const used = snapshot.used[key],
      hard = snapshot.hard[key];
    const sourceCost = source && source.state !== "external" ? source.capacity[key] : 0;
    const targetCost = destination.capacity[key];
    const overlap = snapshot.overlap?.[key] ?? 0;
    if (![used, hard ?? 0, targetCost, overlap, sourceCost].every((n) => Number.isSafeInteger(n) && n >= 0))
      throw new Error("Invalid quota quantity for " + key);
    const allocated =
      (source?.state === "in-use" ? sourceCost : 0) + (destination.state === "in-use" ? targetCost : 0);
    if (hard !== undefined && allocated > used)
      throw new Error("Allocated instances are missing from observed ResourceQuota usage for " + key);
    report.delta[key] =
      (destination.state === "planned" ? targetCost : 0) +
      overlap +
      (source ? client[key] : 0) +
      (source?.state === "planned" ? sourceCost : 0);
    report.peak[key] = used + report.delta[key];
    if (!Number.isSafeInteger(report.peak[key])) throw new Error("Invalid quota peak for " + key);
    if (hard !== undefined) report.shortfall[key] = Math.max(0, report.peak[key] - hard);
  }
  if (capacityDimensions.some((k) => report.shortfall[k] > 0)) throw new InsufficientQuota(report);
  return report;
}
