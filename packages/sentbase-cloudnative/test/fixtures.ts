import ledger from "../../../tools/cnpg-lab/versions.json" with { type: "json" };
import type { DatabaseRequestV1, PlacementMode } from "@sentropic/sentbase-cloudnative/contracts";
import type {
  Capacity,
  ImagePin,
  PlatformPolicy,
  QuotaSnapshot,
} from "@sentropic/sentbase-cloudnative/platform";

export const images = ledger.images as ImagePin[];
export const catalog = {
  name: "pg-standard",
  flavor: "standard",
  images: [16, 17].map((major) => ({
    major,
    repository: "ghcr.io/cloudnative-pg/postgresql",
    tag: major + "-standard-bookworm",
  })),
  resourceVersion: "15",
} as const;
export function request(): DatabaseRequestV1 {
  return {
    version: "v1",
    tenant: "geo",
    environment: "preprod",
    app: "geo-api",
    name: "geo",
    engine: { major: 16, flavor: "standard", extensions: [] },
    databaseParameters: { search_path: "public" },
    size: { storage: "8Gi", cpuRequest: "100m", memoryRequest: "512Mi", memoryLimit: "1Gi" },
    access: [{ namespace: "geo-preprod", podSelector: { "app.kubernetes.io/name": "geo-api" }, role: "app" }],
    backup: { operator: "geo-backup", schedule: "daily" },
    rpo: "24h",
    rto: "4h",
  };
}
export function policy(mode: PlacementMode = "dedicated"): PlatformPolicy {
  const shared = mode === "cross-tenant-pool";
  return {
    defaultPlacement: mode,
    tenantNamespace: "geo-preprod",
    sameTenantPool: "geo-pool",
    crossTenantPool: { name: "nonprod-pool", namespace: "pg-shared-nonprod" },
    namespacePolicy: {
      namespace: shared ? "pg-shared-nonprod" : "geo-preprod",
      maxStorage: "64Gi",
      maxInstances: 3,
      ...(shared ? { requirePhysicalBackup: false } : {}),
      assignedStore: "geo-store",
      credentialSecret: "archive-auth",
      assignedBackupPrefix: "s3://pg-archives/geo/cluster",
    },
    storageClass: "block-standard",
    egress: {
      apiService: "10.2.0.1", apiEndpoint: "10.3.0.1", s3CIDR: "10.10.0.0/24",
      approvedS3CIDRs: ["10.10.0.0/24"],
    },
    catalog,
    images,
  };
}
export const zero: Capacity = { pvcs: 0, pods: 0, cpuMillis: 0, memoryBytes: 0, storageBytes: 0, cpuLimitMillis: 0, memoryLimitBytes: 0 };
export const quota = (namespace = "geo-preprod"): QuotaSnapshot => ({
  namespace,
  used: { ...zero },
  hard: { pvcs: 8, pods: 8, cpuMillis: 4000, memoryBytes: 8 * 1024 ** 3, storageBytes: 128 * 1024 ** 3 },
});
