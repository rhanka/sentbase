import { cpuMillis, nanosPerMilli, nanosPerUnit, quantityBytes, quantityNanos } from "../contracts/quantities.js";
import { tenantJobLimits, tenantJobRequests } from "../contracts/job-resources.js";

export interface Capacity<T = number> {
  pvcs: T;
  pods: T;
  cpuMillis: T;
  memoryBytes: T;
  storageBytes: T;
  cpuLimitMillis?: T;
  memoryLimitBytes?: T;
}
// Use a decimal string only when an observed counter exceeds JSON's safe integer range.
type Counter = number | string;
export interface QuotaSnapshot {
  namespace: string;
  used: Capacity<Counter>;
  hard: Partial<Capacity<Counter>>;
  // Other concurrent workloads outside the instance and move client budgets.
  overlap?: Capacity;
}
export const capacityDimensions = ["pvcs", "pods", "cpuMillis", "memoryBytes", "storageBytes", "cpuLimitMillis", "memoryLimitBytes"] as const;
const resources = {
  pvcs: ["persistentvolumeclaims", "count/persistentvolumeclaims"],
  pods: ["pods", "count/pods"],
  cpuMillis: ["requests.cpu", "cpu"],
  memoryBytes: ["requests.memory", "memory"],
  storageBytes: ["requests.storage"],
  cpuLimitMillis: ["limits.cpu"],
  memoryLimitBytes: ["limits.memory"],
};
const empty = (): Required<Capacity> => ({
  pods: 0, pvcs: 0, cpuMillis: 0, memoryBytes: 0, storageBytes: 0, cpuLimitMillis: 0, memoryLimitBytes: 0,
});
function counter(n: bigint): Counter {
  return n <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(n) : String(n);
}
function integer(value: Counter | undefined, key: string): bigint {
  if ((typeof value === "number" && Number.isSafeInteger(value) && value >= 0) ||
      (typeof value === "string" && /^\d+$/.test(value))) return BigInt(value);
  throw new Error("Invalid quota quantity for " + key);
}

export interface NamespaceResourceQuota {
  metadata: { namespace: string };
  spec?: { hard: Record<string, string> };
  status: { hard: Record<string, string>; used: Record<string, string> };
}
export type QuotaInput = QuotaSnapshot | NamespaceResourceQuota;
export function quotaSnapshot(quota: NamespaceResourceQuota): QuotaSnapshot {
  const result: QuotaSnapshot = { namespace: quota.metadata.namespace, used: empty(), hard: {} };
  for (const key of capacityDimensions) {
    const unit = key === "cpuMillis" || key === "cpuLimitMillis" ? nanosPerMilli : nanosPerUnit;
    const parse = (q: string | undefined): bigint => {
      if (q === undefined) throw new Error("Missing ResourceQuota observation for " + key);
      const value = quantityNanos(q);
      if (value < 0n || ((key === "pvcs" || key === "pods") && value % unit !== 0n))
        throw new Error("Invalid quota quantity for " + key);
      return value;
    };
    let tightest: bigint | undefined;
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
      const headroom = hard - used;
      if (tightest === undefined || headroom < tightest) {
        tightest = headroom;
        // Keep exact headroom before projecting onto whole bytes or millicores.
        const occupied = (used + unit - 1n) / unit;
        const available = headroom >= 0n ? headroom / unit : -((-headroom + unit - 1n) / unit);
        result.used[key] = counter(occupied);
        result.hard[key] = counter(occupied + available);
      }
    }
  }
  return result;
}

export type InstanceAllocation = { state: "in-use" | "planned"; capacity: Capacity };
export type MoveSource = InstanceAllocation | { state: "external" }; // Outside the destination quota.

export interface QuotaReport {
  namespace: string;
  used: Capacity<Counter>;
  hard: Partial<Capacity<Counter>>;
  delta: Required<Capacity>;
  peak: Required<Capacity<Counter>>;
  shortfall: Required<Capacity<Counter>>;
}
export class InsufficientQuota extends Error {
  constructor(readonly report: QuotaReport) {
    super(
      "Insufficient quota for " +
        capacityDimensions
          .filter((k) => report.shortfall[k] !== 0)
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
    cpuLimitMillis: cpuMillis(tenantJobLimits.cpu),
    memoryLimitBytes: quantityBytes(tenantJobLimits.memory),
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
    const hard = snapshot.hard[key];
    const used = integer(snapshot.used[key] ?? (hard === undefined ? 0 : undefined), key);
    function cost(capacity: Capacity) {
      const value = capacity[key] ?? (hard === undefined ? 0 : undefined);
      if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0)
        throw new Error("Invalid quota allocation for " + key);
      return value;
    }
    const sourceCost = source && source.state !== "external" ? cost(source.capacity) : 0;
    const targetCost = cost(destination.capacity);
    const overlap = snapshot.overlap?.[key] ?? 0;
    integer(overlap, key);
    const allocated =
      (source?.state === "in-use" ? sourceCost : 0) + (destination.state === "in-use" ? targetCost : 0);
    if (hard !== undefined && allocated > used)
      throw new Error("Allocated instances are missing from observed ResourceQuota usage for " + key);
    // A newly provisioned Cluster can have its initdb pod alongside its instance pods.
    const initdb = key === "pods" && (destination.state === "planned" && targetCost > 0 || source?.state === "planned");
    report.delta[key] = Number(initdb) +
      (destination.state === "planned" ? targetCost : 0) +
      overlap +
      (source ? client[key] : 0) +
      (source?.state === "planned" ? sourceCost : 0);
    const peak = used + integer(report.delta[key], key);
    report.peak[key] = counter(peak);
    if (hard !== undefined) {
      const short = peak - integer(hard, key);
      report.shortfall[key] = short > 0n ? counter(short) : 0;
    }
  }
  if (capacityDimensions.some((k) => report.shortfall[k] !== 0)) throw new InsufficientQuota(report);
  return report;
}
