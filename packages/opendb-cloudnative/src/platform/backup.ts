import { dnsLabel } from "../contracts/request.js";
import { cpuMillis, nanosPerMilli, quantityBytes, quantityNanos } from "../contracts/quantities.js";
import type { ClusterTarget } from "./render.js";

export const pluginName = "barman-cloud.cloudnative-pg.io";
// Single Barman sidecar footprint (lab-measured: idle 3m/23Mi, during backup
// 433m/68Mi): requests cover idle, limits clear the backup peak with headroom.
// A memory limit at or below the backup peak OOMKills the sidecar and the
// in-pod gRPC socket dies with EOF, failing every backup. Default for every
// physical backup.
export const defaultSidecarResources = {
  requests: { cpu: "30m", memory: "32Mi" },
  limits: { cpu: "500m", memory: "128Mi" },
} as const;
export interface SidecarResources {
  requests?: { cpu?: string; memory?: string };
  limits?: { cpu?: string; memory?: string };
}
export function validateSidecarResources(resources: SidecarResources) {
  if (!resources || typeof resources !== "object" || (!resources.requests && !resources.limits))
    throw new Error("Expected sidecar CPU or memory resources");
  const checkCpu = (q: string | undefined) => {
    if (q === undefined) return;
    if (cpuMillis(q) <= 0 || quantityNanos(q) % nanosPerMilli !== 0n)
      throw new Error("Invalid sidecar CPU quantity");
  };
  const checkMem = (q: string | undefined) => {
    if (q === undefined) return;
    if (quantityBytes(q) <= 0) throw new Error("Invalid sidecar memory quantity");
  };
  checkCpu(resources.requests?.cpu);
  checkCpu(resources.limits?.cpu);
  checkMem(resources.requests?.memory);
  checkMem(resources.limits?.memory);
  if (
    resources.requests?.cpu !== undefined &&
    resources.limits?.cpu !== undefined &&
    quantityNanos(resources.limits.cpu) < quantityNanos(resources.requests.cpu)
  )
    throw new Error("Sidecar CPU limit must cover the request");
  if (
    resources.requests?.memory !== undefined &&
    resources.limits?.memory !== undefined &&
    quantityNanos(resources.limits.memory) < quantityNanos(resources.requests.memory)
  )
    throw new Error("Sidecar memory limit must cover the request");
}
export interface NamespacePolicy {
  namespace: string;
  maxInstances: number;
  maxStorage: string;
  requirePhysicalBackup?: boolean;
  assignedStore?: string;
  assignedBackupPrefix?: string;
  credentialSecret?: string;
  sidecarResources?: SidecarResources;
  // Read-only physical recovery in a scratch namespace without an archiver.
  recovery?: { store: string; prefix: string };
}
export function namespaceParameters(policy: NamespacePolicy) {
  const physical = policy.requirePhysicalBackup ?? true;
  if (
    !dnsLabel.test(policy.namespace) ||
    !Number.isSafeInteger(policy.maxInstances) ||
    policy.maxInstances < 1
  )
    throw new Error("Invalid namespace or instance cap");
  if (policy.credentialSecret !== undefined && !dnsLabel.test(policy.credentialSecret))
    throw new Error("Invalid archive credential name");
  if (quantityNanos(policy.maxStorage) <= 0n) throw new Error("Expected a positive storage cap");
  if (typeof physical !== "boolean" || (physical && policy.namespace.startsWith("pg-shared-")))
    throw new Error("Shared namespaces require logical-only backups");
  const data: Record<string, string> = {
    maxInstances: String(policy.maxInstances),
    maxStorage: policy.maxStorage,
    requirePhysicalBackup: String(physical),
  };
  if (policy.recovery && (physical || policy.namespace.startsWith("pg-shared-")))
    throw new Error("Recovery-only assignment requires a logical scratch namespace");
  if (physical || policy.recovery) {
    const store = policy.recovery?.store ?? policy.assignedStore;
    const prefix = policy.recovery?.prefix ?? policy.assignedBackupPrefix;
    if (
      !store ||
      !dnsLabel.test(store) ||
      !prefix ||
      !/^s3:\/\/[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?(?:\/[a-zA-Z0-9_-]+)+$/.test(prefix)
    )
      throw new Error("Physical backups require the assigned ObjectStore and S3 prefix");
    data.assignedStore = store;
    data.assignedBackupPrefix = prefix;
  }
  return data;
}

export function renderBackupFixtures(
  policy: NamespacePolicy,
  options: {
    parameterName: string;
    credentialSecret: string;
    endpointURL?: string;
    pathStyle?: boolean;
    retentionPolicy?: string;
    sidecarResources?: SidecarResources;
  },
) {
  const data = namespaceParameters(policy);
  if (
    !data.assignedStore ||
    !dnsLabel.test(options.parameterName) ||
    !dnsLabel.test(options.credentialSecret) ||
    (policy.credentialSecret !== undefined && options.credentialSecret !== policy.credentialSecret)
  )
    throw new Error("Expected an assigned backup store and named credential");
  if (options.endpointURL) {
    const endpoint = new URL(options.endpointURL);
    if (
      !["https:", "http:"].includes(endpoint.protocol) ||
      endpoint.username ||
      endpoint.password ||
      endpoint.search ||
      endpoint.hash
    )
      throw new Error("Expected a credential-free backup endpoint");
  }
  if (options.retentionPolicy !== undefined && (!/^[1-9]\d*d$/.test(options.retentionPolicy) || data.requirePhysicalBackup !== "true"))
    throw new Error("Invalid physical retention policy");
  const physical = data.requirePhysicalBackup === "true";
  const sidecarResources =
    options.sidecarResources ?? policy.sidecarResources ?? (physical ? defaultSidecarResources : undefined);
  if (sidecarResources !== undefined) validateSidecarResources(sidecarResources);
  const namespace = policy.namespace;
  const selector = (key: string) => ({ name: options.credentialSecret, key });
  return [
    { apiVersion: "v1", kind: "ConfigMap", metadata: { name: options.parameterName, namespace }, data },
    {
      apiVersion: "barmancloud.cnpg.io/v1",
      kind: "ObjectStore",
      metadata: { name: data.assignedStore, namespace },
      spec: {
        ...(options.retentionPolicy && { retentionPolicy: options.retentionPolicy }),
        ...(sidecarResources && { instanceSidecarConfiguration: { resources: sidecarResources } }),
        configuration: {
          destinationPath: data.assignedBackupPrefix,
          ...(options.endpointURL && { endpointURL: options.endpointURL }),
          ...(options.pathStyle && { s3AddressingStyle: "path" }),
          s3Credentials: {
            accessKeyId: selector("accessKeyId"),
            secretAccessKey: selector("secretAccessKey"),
          },
          wal: { compression: "gzip" },
        },
      },
    },
  ] as const;
}

export function physicalBackupSpec(target: Pick<ClusterTarget, "name" | "namespace" | "assignedStore">) {
  if (![target.name, target.namespace, target.assignedStore ?? ""].every(n => dnsLabel.test(n)))
    throw new Error("A physical backup requires a named cluster and assigned archive");
  return { cluster: { name: target.name }, method: "plugin", pluginConfiguration: { name: pluginName } };
}
export function renderScheduledBackup(target: ClusterTarget) {
  const cadences = target.slots.map(s => s.request.backup.schedule);
  if (!cadences.length) throw new Error("Missing backup cadence");
  // One physical schedule per cluster, at the most frequent cadence requested by a member.
  const schedule = cadences.includes("hourly") ? "0 0 * * * *" : cadences.includes("daily") ? "0 0 0 * * *" : "0 0 0 * * 0";
  return {
    apiVersion: "postgresql.cnpg.io/v1", kind: "ScheduledBackup" as const,
    metadata: { name: target.name, namespace: target.namespace, labels: { "cnpg.io/cluster": target.name } },
    spec: { ...physicalBackupSpec(target), schedule, immediate: true, suspend: false, backupOwnerReference: "self" },
  };
}
