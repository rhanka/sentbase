import { digest } from "../contracts/outcome.js";
import { targetPlanDigest } from "./isolation.js";
import type { LoginPair } from "../contracts/hba.js";
import {
  crossTenantRefusal,
  dnsLabel,
  validateDatabaseRequest,
  type DatabaseRequestV1,
  type PlacementMode,
} from "../contracts/request.js";
import type { ConditionalObjectChange } from "../contracts/ports.js";
import { cpuMillis, nanosPerUnit, quantityBytes, quantityNanos } from "../contracts/quantities.js";
import {
  defaultSidecarResources,
  namespaceParameters,
  renderScheduledBackup,
  validateSidecarResources,
  type NamespacePolicy,
  type SidecarResources,
} from "./backup.js";
import { defaultStorageClass, retainStorageClasses } from "./storage.js";
import { renderCatalog, type CatalogDefinition, type ImagePin } from "./catalog.js";
import { preflightQuota, capacityDimensions, quotaSnapshot, type Capacity, type MoveSource, type QuotaInput } from "./quota.js";
import {
  renderCluster,
  renderClusterEgress,
  renderDatabase,
  renderNetworkPolicy,
  clusterPgHba,
  type ClusterEgressConfig,
  type DatabaseSlot,
  type ClusterTarget,
} from "./render.js";

export interface PlatformPolicy {
  defaultPlacement: PlacementMode;
  tenantNamespace: string;
  sameTenantPool?: string;
  crossTenantPool?: { name: string; namespace: string };
  namespacePolicy: NamespacePolicy;
  instances?: number;
  // poc-ca Retain default. The shape VAP independently rejects any Cluster whose
  // storageClass is absent or outside retainedStorageClasses.
  storageClass?: string;
  retainedStorageClasses?: readonly string[];
  // Platform-supplied, pod-scoped egress for the managed target.
  egress: ClusterEgressConfig;
  operatorNamespace?: string;
  catalog: CatalogDefinition;
  images: readonly ImagePin[];
  // The host supplies additional extensions it has qualified for this catalog.
  extensions?: readonly string[];
  sidecarResources?: SidecarResources;
}

export function slotFor(input: unknown, replacement?: string): DatabaseSlot {
  const result = validateDatabaseRequest(input);
  if (!result.ok) throw new Error(result.diagnostics.map((d) => d.path + " " + d.message).join(", "));
  const request = structuredClone(result.value);
  const identity = [request.tenant, request.environment, request.app, request.name];
  if (replacement) identity.push(replacement);
  const id = digest(identity).slice(0, 16);
  const slug = request.name.slice(0, 32).replace(/-+$/, "");
  // Physical identifiers stay distinct even when two tenants request the same logical DB name.
  const suffix = slug.replaceAll("-", "_") + "_" + id;
  return { request, name: "db-" + slug + "-" + id, database: "db_" + suffix, owner: "app_" + suffix };
}
function byteQuantity(n: number) {
  if (!Number.isSafeInteger(n)) throw new Error("Cluster size exceeds representable capacity");
  for (const [unit, scale] of [
    ["Ti", 1024 ** 4],
    ["Gi", 1024 ** 3],
    ["Mi", 1024 ** 2],
    ["Ki", 1024],
  ] as const)
    if (n % scale === 0) return String(n / scale) + unit;
  return String(n);
}
function resolvePlacement(slots: DatabaseSlot[], policy: PlatformPolicy) {
  const first = slots[0]!;
  const placement = first.request.placement ?? policy.defaultPlacement;
  const namespace = policy.namespacePolicy.namespace;
  const sameTenant = slots.every(
    ({ request: r }) => r.tenant === first.request.tenant && r.environment === first.request.environment,
  );
  if (slots.some(({ request }) => (request.placement ?? policy.defaultPlacement) !== placement))
    throw new Error("Requests select different placements");
  let name: string | undefined;
  switch (placement) {
    case "dedicated":
      if (slots.length !== 1) throw new Error("Dedicated placement requires one database");
      name = "pg-" + first.name;
      break;
    case "same-tenant-pool":
      if (!sameTenant) throw new Error("A same-tenant pool requires one tenant and environment");
      name = policy.sameTenantPool;
      break;
    case "cross-tenant-pool":
      if (
        policy.crossTenantPool?.namespace !== namespace ||
        !namespace.startsWith("pg-shared-") ||
        policy.namespacePolicy.requirePhysicalBackup !== false
      )
        throw new Error("Cross-tenant pool requires an opted-in logical-only shared namespace");
      for (const { request } of slots) {
        const reason = crossTenantRefusal(request);
        if (reason) throw new Error(reason);
      }
      name = policy.crossTenantPool.name;
      break;
    default:
      throw new Error("Unknown placement mode");
  }
  if (!name || !dnsLabel.test(name)) throw new Error("A configured cluster name is required");
  if (
    placement !== "cross-tenant-pool" &&
    (namespace !== policy.tenantNamespace || namespace.startsWith("pg-shared-"))
  )
    throw new Error("Tenant placement requires its hosting namespace");
  return { name, namespace, placement };
}

// Plan a new target from its full membership. Existing pools require a separate revision-checked change.
export function plan(input: unknown, policy: PlatformPolicy, quota: QuotaInput, moveSource?: MoveSource) {
  return planSlots((Array.isArray(input) ? input : [input]).map(r => slotFor(r)), policy, quota, moveSource);
}

export function planSlots(membership: DatabaseSlot[], policy: PlatformPolicy, quota: QuotaInput, moveSource?: MoveSource,
  existing?: Required<Capacity>, retained?: { storageBytes: number; logins: readonly LoginPair[] }) {
  const slots = [...membership].sort((a, b) => a.name.localeCompare(b.name));
  if (!slots.length || new Set(slots.map((s) => s.name)).size !== slots.length)
    throw new Error("Expected distinct database requests");
  const placement = resolvePlacement(slots, policy);
  const parameters = namespaceParameters(policy.namespacePolicy);
  const catalog = renderCatalog(policy.catalog, policy.images);
  const { major, flavor } = slots[0]!.request.engine;
  const image = catalog.spec.images.find((i) => i.major === major);
  if (!image || policy.catalog.flavor !== flavor)
    throw new Error("No admitted image for the requested engine");
  const extensions = new Set([
    "plpgsql",
    ...(flavor === "postgis" ? ["postgis"] : []),
    ...(policy.extensions ?? []),
  ]);
  let cpu = 0,
    cpuLimit = 0,
    hasCpuLimit = false,
    memory = 0,
    limit = 0,
    storage = retained?.storageBytes ?? 0;
  for (const { request } of slots) {
    if (
      request.engine.major !== major ||
      request.engine.flavor !== flavor ||
      request.engine.extensions?.some((e) => !extensions.has(e))
    )
      throw new Error("Incompatible engine or extension for catalog");
    if (request.backup.pitrDays && parameters.requirePhysicalBackup !== "true")
      throw new Error("PITR requires physical backups");
    const reqCpu = cpuMillis(request.size.cpuRequest);
    cpu += reqCpu;
    if (request.size.cpuLimit !== undefined) hasCpuLimit = true;
    cpuLimit += request.size.cpuLimit !== undefined ? cpuMillis(request.size.cpuLimit) : reqCpu;
    memory += quantityBytes(request.size.memoryRequest);
    limit += quantityBytes(request.size.memoryLimit);
    storage += quantityBytes(request.size.storage);
  }
  const instances = policy.instances ?? 1;
  if (
    !Number.isSafeInteger(instances) ||
    instances < 1 ||
    instances > policy.namespacePolicy.maxInstances ||
    BigInt(storage) * nanosPerUnit > quantityNanos(policy.namespacePolicy.maxStorage)
  )
    throw new Error("Cluster exceeds namespace caps");
  const operatorNamespace = policy.operatorNamespace ?? "cnpg-system";
  const retainedClasses = policy.retainedStorageClasses ?? retainStorageClasses;
  const storageClass = policy.storageClass ?? defaultStorageClass;
  if (!dnsLabel.test(operatorNamespace) || !retainedClasses.length || !retainedClasses.every((c) => dnsLabel.test(c)))
    throw new Error("Invalid operator namespace or storage class allow-list");
  if (!retainedClasses.includes(storageClass)) throw new Error("Storage class must be an approved Retain class");
  const physical = parameters.requirePhysicalBackup === "true";
  const sidecar =
    policy.sidecarResources ?? policy.namespacePolicy.sidecarResources ?? (physical ? defaultSidecarResources : undefined);
  if (sidecar !== undefined) validateSidecarResources(sidecar);
  const sidecarCpuLim = physical && sidecar?.limits?.cpu ? cpuMillis(sidecar.limits.cpu) : 0;
  const sidecarCpuReq = physical
    ? sidecar?.requests?.cpu ? cpuMillis(sidecar.requests.cpu) : sidecarCpuLim
    : 0;
  const effectiveSidecarCpuLim = sidecar?.limits?.cpu ? sidecarCpuLim : sidecarCpuReq;
  const sidecarMemLim = physical && sidecar?.limits?.memory ? quantityBytes(sidecar.limits.memory) : 0;
  const sidecarMemReq = physical
    ? sidecar?.requests?.memory ? quantityBytes(sidecar.requests.memory) : sidecarMemLim
    : 0;
  const effectiveSidecarMemLim = sidecar?.limits?.memory ? sidecarMemLim : sidecarMemReq;
  const required = {
    pods: instances,
    pvcs: instances,
    cpuMillis: instances * (cpu + sidecarCpuReq),
    cpuLimitMillis: instances * (cpuLimit + effectiveSidecarCpuLim),
    memoryBytes: instances * (memory + sidecarMemReq),
    memoryLimitBytes: instances * (limit + effectiveSidecarMemLim),
    storageBytes: instances * storage,
  };
  if (!moveSource && slots.some(s => s.request.migration))
    throw new Error("Move preflight requires the source location and quota usage");
  const snapshot = "metadata" in quota ? quotaSnapshot(quota) : quota;
  const overlap = { ...snapshot.overlap };
  if (existing) for (const key of capacityDimensions) {
    const increase = required[key] - existing[key];
    if (increase < 0) throw new Error("Pool growth cannot shrink existing allocations");
    overlap[key] = (overlap[key] ?? 0) + increase;
  }
  const quotaReport = existing
    ? preflightQuota({ ...snapshot, overlap: overlap as Capacity }, placement.namespace, { state: "in-use", capacity: existing }, moveSource)
    : preflightQuota(snapshot, placement.namespace, required, moveSource);
  const days = Math.max(...slots.map(s => s.request.backup.pitrDays ?? 0));
  const target: ClusterTarget = {
    ...placement,
    ...(days > 0 && { retentionPolicy: days + "d" }),
    ...(retained?.logins.length && { retainedLogins: retained.logins }),
    slots,
    instances,
    operatorNamespace,
    storageClass,
    size: {
      cpuRequest: cpu + "m",
      ...(hasCpuLimit && { cpuLimit: cpuLimit + "m" }),
      memoryRequest: byteQuantity(memory),
      memoryLimit: byteQuantity(limit),
      storage: byteQuantity(storage),
    },
    imageCatalog: {
      name: catalog.metadata.name,
      major,
      image: image.image,
      resourceVersion: policy.catalog.resourceVersion,
    },
    assignedStore: parameters.requirePhysicalBackup === "true" ? parameters.assignedStore : undefined,
  };
  const cluster = renderCluster(target);
  const databases = slots.map((slot) => renderDatabase(target, slot));
  const networkPolicy = renderNetworkPolicy(target);
  if (!policy.egress) throw new Error("Managed targets require platform egress inputs");
  const clusterEgress = renderClusterEgress(target, policy.egress);
  const scheduledBackup = target.assignedStore ? renderScheduledBackup(target) : undefined;
  // The installer applies NetworkPolicies with these preconditions before gatekeeper execution.
  const changes: ConditionalObjectChange[] = [networkPolicy, clusterEgress, cluster, ...databases, ...(scheduledBackup ? [scheduledBackup] : [])].map((object) => ({
    object,
    expected: "absent",
  }));
  const requestDigest = digest(slots.map((s) => s.request));
  const policyDigest = digest(policy);
  const secretIntents = cluster.spec.managed.roles.map(r => ({
    namespace: target.namespace, name: r.passwordSecret.name, role: r.name,
  }));
  const archiveSecret = policy.namespacePolicy.credentialSecret;
  if (target.assignedStore && archiveSecret) {
    if (secretIntents.some(s => s.name === archiveSecret))
      throw new Error("Physical backup planning requires a separate named archive credential");
    secretIntents.push({ namespace: target.namespace, name: archiveSecret, role: "archive" });
  }
  return {
    requestDigest,
    policyDigest,
    planDigest: targetPlanDigest(requestDigest, policyDigest, changes, secretIntents),
    target,
    required: quotaReport.delta,
    peak: quotaReport.peak,
    quota: quotaReport,
    refusalProbes: clusterPgHba(target).refusalProbes,
    changes,
    cluster,
    databases,
    networkPolicy,
    clusterEgress,
    scheduledBackup,
    secretIntents,
    archiveStoreIntent: target.assignedStore ? { name: target.assignedStore, namespace: target.namespace,
      prefix: parameters.assignedBackupPrefix, credentialSecret: archiveSecret, retentionPolicy: target.retentionPolicy,
      ...(sidecar && { sidecarResources: sidecar }) } : undefined,
  };
}
