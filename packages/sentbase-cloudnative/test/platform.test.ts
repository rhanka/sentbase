import { expect, it, vi } from "vitest";
import { placementModes, validateDatabaseRequest } from "@sentropic/sentbase-cloudnative/contracts";
import {
  capacityDimensions,
  defaultSidecarResources,
  plan,
  preflightQuota,
  quotaSnapshot,
  renderBackupFixtures,
  renderCluster,
  renderDatabase,
  renderNetworkPolicy,
  renderCatalog,
} from "@sentropic/sentbase-cloudnative/platform";
import { policy, quota, request, zero } from "./fixtures.js";

it.each(placementModes)(
  "renders configured %s with operator and app traffic scoped independently",
  (mode) => {
    const p = policy(mode);
    const result = plan(request(), p, quota(p.namespacePolicy.namespace));
    const { target, cluster, databases, networkPolicy } = result;
    expect(target.placement).toBe(mode);
    const name =
      mode === "dedicated"
        ? expect.stringMatching(/^pg-db-geo-/)
        : mode === "same-tenant-pool"
          ? "geo-pool"
          : "nonprod-pool";
    expect(cluster).toEqual(renderCluster(target));
    expect(cluster).toMatchObject({
      kind: "Cluster",
      metadata: { namespace: p.namespacePolicy.namespace, name },
      spec: {
        enableSuperuserAccess: false,
        imageCatalogRef: { name: "pg-standard", kind: "ClusterImageCatalog", major: 18 },
      },
    });
    expect(cluster.spec).not.toHaveProperty("imageName");
    expect(result.refusalProbes.length).toBeGreaterThan(0);
    for (const { database, role } of result.refusalProbes) {
      const first = cluster.spec.postgresql.pg_hba
        .map((line) => line.split(" "))
        .find(([, db, login]) => login === role && (db === database || db === "all"));
      expect(first?.[4]).toBe("reject");
    }
    for (const slot of target.slots)
      expect(cluster.spec.managed.roles).toContainEqual(
        expect.objectContaining({
          name: slot.owner + "_ops",
          inherit: false,
          inRoles: [slot.owner],
        }),
      );
    if (mode === "dedicated") {
      const { owner, database } = target.slots[0]!;
      expect(cluster.spec.bootstrap?.initdb).toEqual({
        database,
        owner,
        secret: { name: owner.replaceAll("_", "-") },
      });
    }
    if (mode === "cross-tenant-pool") {
      expect(cluster.spec).not.toHaveProperty("backup");
      expect(cluster.spec).not.toHaveProperty("plugins");
    } else {
      expect(cluster.spec.plugins).toEqual([
        {
          name: "barman-cloud.cloudnative-pg.io",
          isWALArchiver: true,
          parameters: { barmanObjectName: "geo-store" },
        },
      ]);
    }
    expect(databases).toEqual([renderDatabase(target, target.slots[0]!)]);
    expect(databases[0]).toMatchObject({
      kind: "Database",
      metadata: { namespace: target.namespace },
      spec: { cluster: { name }, owner: target.slots[0]!.owner },
    });
    expect(networkPolicy).toEqual(renderNetworkPolicy(target));
    expect(networkPolicy.spec).toEqual({
      podSelector: { matchLabels: { "cnpg.io/cluster": target.name } },
      policyTypes: ["Ingress"],
      ingress: [
        {
          from: [
            {
              namespaceSelector: { matchLabels: { "kubernetes.io/metadata.name": "cnpg-system" } },
              podSelector: { matchLabels: { "app.kubernetes.io/name": "cloudnative-pg" } },
            },
          ],
          ports: [{ protocol: "TCP", port: 8000 }],
        },
        {
          from: [
            {
              namespaceSelector: { matchLabels: { "kubernetes.io/metadata.name": "geo-preprod" } },
              podSelector: { matchLabels: request().access[0]!.podSelector },
            },
          ],
          ports: [{ protocol: "TCP", port: 5432 }],
        },
      ],
    });
    expect(result.changes.map((c) => c.object.kind)).toEqual(["NetworkPolicy", "NetworkPolicy", "Cluster", "Database",
      ...(mode === "cross-tenant-pool" ? [] : ["ScheduledBackup"])]);
    expect(result.changes.every((c) => c.expected === "absent")).toBe(true);
    expect(result.secretIntents).toHaveLength(mode === "cross-tenant-pool" ? 3 : 4);
  },
);
it("refuses a tenant plan on the operator-only PostGIS catalog", () => {
  const r = request();
  r.placement = "same-tenant-pool";
  r.engine = { major: 16, flavor: "postgis", extensions: ["postgis"] };
  const p = policy();
  p.catalog = {
    name: "postgis16",
    flavor: "postgis",
    images: [{ major: 16, repository: "ghcr.io/cloudnative-pg/postgis", tag: "16-3.4" }],
  };
  // The PostGIS operand is operator-only (EX-20261208-03): a tenant plan never renders it, and the
  // catalog itself refuses the flavor on the tenant path.
  expect(() => plan(r, p, quota())).toThrow();
  expect(() => renderCatalog({ ...p.catalog, flavor: "postgis" }, p.images)).toThrow(/operator-only/);
  const operator = renderCatalog({ ...p.catalog, flavor: "postgis" }, p.images, "operator");
  expect(operator.spec.images[0]?.image).toMatch(/16-3\.4@sha256:[0-9a-f]{64}$/);
});
it.each(["same-tenant-pool", "cross-tenant-pool"] as const)(
  "hosts two isolated DBs on one %s Cluster",
  (mode) => {
    const p = policy(mode);
    const first = request();
    const second = {
      ...request(),
      tenant: mode === "same-tenant-pool" ? first.tenant : "rivers",
      app: "map-api",
    };
    const result = plan([first, second], p, quota(p.namespacePolicy.namespace));
    expect(new Set(result.databases.map((d) => d.spec.name)).size).toBe(2);
    expect(new Set(result.databases.map((d) => d.spec.owner)).size).toBe(2);
    for (const db of result.databases)
      expect(result.cluster.spec.postgresql.pg_hba.join("\n")).toContain(
        "hostssl " +
          db.spec.name +
          " " +
          db.spec.owner +
          " all scram-sha-256\nhost all " +
          db.spec.owner +
          " all reject",
      );
    const physical = mode === "same-tenant-pool";
    expect(result.required).toEqual({
      pvcs: 1,
      pods: 2,
      cpuMillis: physical ? 230 : 200,
      memoryBytes: physical ? 1024 ** 3 + 32 * 1024 ** 2 : 1024 ** 3,
      cpuLimitMillis: physical ? 700 : 200,
      memoryLimitBytes: physical ? 2 * 1024 ** 3 + 256 * 1024 ** 2 : 2 * 1024 ** 3,
      storageBytes: 16 * 1024 ** 3,
    });
    expect(plan([second, first], p, quota(p.namespacePolicy.namespace)).planDigest).toBe(result.planDigest);
  },
);
it("refuses incompatible pool members and shared placement without an eligible namespace", () => {
  const same = policy("same-tenant-pool");
  expect(() => plan([request(), { ...request(), tenant: "other" }], same, quota())).toThrow(
    /tenant and environment/,
  );
  expect(() =>
    plan(
      [request(), { ...request(), app: "other", engine: { major: 16, flavor: "standard" } }],
      same,
      quota(),
    ),
  ).toThrow(/engine/);
  expect(() => plan(request(), { ...same, defaultPlacement: "cross-tenant-pool" }, quota())).toThrow(
    /opted-in/,
  );
  expect(() => plan(request(), { ...same, tenantNamespace: "elsewhere" }, quota())).toThrow(
    /hosting namespace/,
  );
  const cross = policy("cross-tenant-pool");
  expect(() =>
    plan({ ...request(), environment: "prod" }, cross, quota(cross.namespacePolicy.namespace)),
  ).toThrow(/dev or preprod/);
  expect(() =>
    plan(
      { ...request(), backup: { ...request().backup, pitrDays: 3 } },
      cross,
      quota(cross.namespacePolicy.namespace),
    ),
  ).toThrow(/PITR/);
});
it("adds instance resources, used quota and simultaneous scratch to the peak", () => {
  const snapshot = {
    ...quota(),
    used: { ...zero, pods: 1, pvcs: 1, storageBytes: 1024 ** 3 },
    overlap: { ...zero, pods: 1, cpuMillis: 100 },
  };
  const result = plan(request(), { ...policy(), instances: 2 }, snapshot);
  expect(result.peak).toEqual({
    pvcs: 3,
    pods: 5,
    cpuMillis: 360,
    memoryBytes: 1024 ** 3 + 64 * 1024 ** 2,
    cpuLimitMillis: 1200,
    memoryLimitBytes: 2 * 1024 ** 3 + 512 * 1024 ** 2,
    storageBytes: 17 * 1024 ** 3,
  });
});
it.each(capacityDimensions)("refuses insufficient %s before any change reaches a writer", (dimension) => {
  const snapshot = quota();
  snapshot.hard[dimension] = 0;
  const apply = vi.fn();
  expect(() => plan(request(), policy(), snapshot).changes.forEach(apply)).toThrow(
    "Insufficient quota for " + dimension,
  );
  expect(apply).not.toHaveBeenCalled();
});
it("refuses a foreign quota snapshot, invalid usage and namespace cap overruns", () => {
  expect(() => plan(request(), policy(), quota("other"))).toThrow(/Quota snapshot namespace/);
  expect(() => preflightQuota({ ...quota(), used: { ...zero, pods: NaN } }, "geo-preprod", zero)).toThrow(
    /Invalid quota/,
  );
  expect(() => plan(request(), { ...policy(), instances: 4 }, quota())).toThrow(/caps/);
  expect(() =>
    plan({ ...request(), size: { ...request().size, storage: "65Gi" } }, policy(), quota()),
  ).toThrow(/caps/);
});
it("parses positive fractional and exponent ResourceQuota quantities in quotaSnapshot and accounts for MoveSource", () => {
  const snapshot = quotaSnapshot({
    metadata: { namespace: "geo-preprod" },
    status: {
      hard: { "requests.cpu": "+.5", "limits.cpu": "1.25", "requests.memory": "2.5Gi", "limits.memory": "4Gi", "requests.storage": "3.2e10", pods: "1e1", persistentvolumeclaims: "4." },
      used: { "requests.cpu": "1e-1", "limits.cpu": "250m", "requests.memory": "0.5Gi", "limits.memory": "1Gi", "requests.storage": "8Gi", pods: "2.", persistentvolumeclaims: "1" },
    },
  });
  expect(snapshot.used).toMatchObject({ cpuMillis: 100, cpuLimitMillis: 250, memoryBytes: 512 * 1024 ** 2, pods: 2, pvcs: 1 });
  expect(snapshot.hard).toMatchObject({ cpuMillis: 500, cpuLimitMillis: 1250, memoryBytes: 2.5 * 1024 ** 3, storageBytes: 3.2e10, pods: 10, pvcs: 4 });
  const moving = { ...request(), migration: { from: "legacy/geo", method: "dump-restore" as const } };
  const externalPlan = plan(moving, policy(), snapshot, { state: "external" });
  expect(externalPlan.quota.delta.pods).toBe(3); // 1 instance + 1 initdb + 1 move client
  const inUsePlan = plan(moving, policy(), snapshot, {
    state: "in-use",
    capacity: { pods: 1, pvcs: 1, cpuMillis: 100, cpuLimitMillis: 100, memoryBytes: 512 * 1024 ** 2, memoryLimitBytes: 1024 ** 3, storageBytes: 8 * 1024 ** 3 },
  });
  expect(inUsePlan.quota.delta.pods).toBe(3);
});

it("defaults the Cluster storageClass to block-standard and keeps it explicit", () => {
  const { storageClass: _dropped, ...withoutClass } = policy();
  const defaulted = plan(request(), withoutClass, quota());
  expect(defaulted.target.storageClass).toBe("block-standard");
  expect(defaulted.cluster.spec.storage).toEqual({ size: "8Gi", storageClass: "block-standard" });
  const explicit = plan(request(), { ...withoutClass, storageClass: "block-fast" }, quota());
  expect(explicit.cluster.spec.storage.storageClass).toBe("block-fast");
  expect(() => plan(request(), { ...withoutClass, storageClass: "bad class!" }, quota())).toThrow();
});
it("renders no monitoring scrape objects in plan changes", () => {
  const result = plan(request(), policy(), quota());
  const kinds = result.changes.map((c) => c.object.kind);
  for (const kind of ["PodMonitor", "ServiceMonitor", "PrometheusRule", "ScrapeConfig"]) {
    expect(kinds).not.toContain(kind);
  }
  expect(JSON.stringify(result.changes)).not.toMatch(/PodMonitor|ServiceMonitor|PrometheusRule/);
});
it("charges the default Barman sidecar footprint in physical backup mode", () => {
  const [parameter, objectStore] = renderBackupFixtures(policy().namespacePolicy, {
    parameterName: "sentbase-cnpg-policy",
    credentialSecret: "archive-auth",
  });
  expect(parameter).toEqual({
    apiVersion: "v1",
    kind: "ConfigMap",
    metadata: { name: "sentbase-cnpg-policy", namespace: "geo-preprod" },
    data: expect.objectContaining({ assignedStore: "geo-store" }),
  });
  // Lab-measured sidecar backup peak is 433m/68Mi (idle 3m/23Mi), so the default
  // limits must clear that peak with headroom: 64Mi OOMKills the sidecar and
  // the in-pod gRPC socket dies with EOF.
  expect(objectStore.spec.instanceSidecarConfiguration).toEqual({
    resources: {
      requests: { cpu: "30m", memory: "32Mi" },
      limits: { cpu: "500m", memory: "256Mi" },
    },
  });
  const physicalPlan = plan(request(), policy(), quota());
  expect(physicalPlan.required.cpuMillis).toBe(130);
  expect(physicalPlan.required.cpuLimitMillis).toBe(600);
  expect(physicalPlan.required.memoryBytes).toBe((512 + 32) * 1024 ** 2);
  expect(physicalPlan.required.memoryLimitBytes).toBe((1024 + 256) * 1024 ** 2);
  expect(physicalPlan.archiveStoreIntent?.sidecarResources).toEqual({
    requests: { cpu: "30m", memory: "32Mi" },
    limits: { cpu: "500m", memory: "256Mi" },
  });
  const sharedPlan = plan(
    request(),
    { ...policy("cross-tenant-pool"), storageClass: "block-standard" },
    quota("pg-shared-nonprod"),
  );
  expect(sharedPlan.required.cpuMillis).toBe(100);
  expect(sharedPlan.archiveStoreIntent).toBeUndefined();
});
it("keeps the default Barman sidecar limits above the lab-measured backup peak", () => {
  // Lab footprint fixtures measure the sidecar at 433m/68Mi during backup
  // (idle 3m/23Mi): a limit at or below that peak OOMKills the sidecar and the
  // in-pod gRPC socket dies with EOF, failing every backup.
  expect(defaultSidecarResources).toEqual({
    requests: { cpu: "30m", memory: "32Mi" },
    limits: { cpu: "500m", memory: "256Mi" },
  });
});
it("supports decoupled cpuLimit >= cpuRequest and charges Barman sidecar resources in physical backup mode", () => {
  const withCpuLimit = {
    ...request(),
    size: { ...request().size, cpuRequest: "20m", cpuLimit: "500m" },
  };
  expect(validateDatabaseRequest(withCpuLimit).ok).toBe(true);
  expect(
    validateDatabaseRequest({
      ...request(),
      size: { ...request().size, cpuRequest: "100m", cpuLimit: "50m" },
    }).ok,
  ).toBe(false);

  const sidecarResources = {
    requests: { cpu: "10m", memory: "32Mi" },
    limits: { cpu: "250m", memory: "128Mi" },
  };
  const [, objectStore] = renderBackupFixtures(policy().namespacePolicy, {
    parameterName: "sentbase-cnpg-policy",
    credentialSecret: "archive-auth",
    sidecarResources,
  });
  expect(objectStore.spec.instanceSidecarConfiguration).toEqual({ resources: sidecarResources });
  expect(() =>
    renderBackupFixtures(policy().namespacePolicy, {
      parameterName: "sentbase-cnpg-policy",
      credentialSecret: "archive-auth",
      sidecarResources: { requests: { cpu: "100m" }, limits: { cpu: "50m" } },
    }),
  ).toThrow(/Sidecar CPU limit/);

  const physicalPlan = plan(
    withCpuLimit,
    { ...policy(), instances: 2, sidecarResources },
    quota(),
  );
  expect(physicalPlan.cluster.spec.resources).toEqual({
    requests: { cpu: "20m", memory: "512Mi" },
    limits: { cpu: "500m", memory: "1Gi" },
  });
  // 2 instances * (20m postgres + 10m sidecar) = 60m request; 2 * (500m + 250m) = 1500m limit
  expect(physicalPlan.required.cpuMillis).toBe(60);
  expect(physicalPlan.required.cpuLimitMillis).toBe(1500);
  expect(physicalPlan.required.memoryBytes).toBe(2 * (512 + 32) * 1024 ** 2);
  expect(physicalPlan.required.memoryLimitBytes).toBe(2 * (1024 + 128) * 1024 ** 2);
  expect(physicalPlan.archiveStoreIntent?.sidecarResources).toEqual(sidecarResources);

  // Logical-only shared pool does not inject the Barman sidecar, so sidecarResources are not charged:
  const sharedPolicy = { ...policy("cross-tenant-pool"), sidecarResources };
  const sharedPlan = plan(withCpuLimit, sharedPolicy, quota(sharedPolicy.namespacePolicy.namespace));
  expect(sharedPlan.required.cpuMillis).toBe(20);
  expect(sharedPlan.required.cpuLimitMillis).toBe(500);

  // Kubernetes defaults requests = limits when sidecarResources provides limits without requests:
  const limitsOnlyPlan = plan(
    withCpuLimit,
    { ...policy(), instances: 2, sidecarResources: { limits: { cpu: "250m", memory: "128Mi" } } },
    quota(),
  );
  expect(limitsOnlyPlan.required.cpuMillis).toBe(2 * (20 + 250));
  expect(limitsOnlyPlan.required.cpuLimitMillis).toBe(2 * (500 + 250));
  expect(limitsOnlyPlan.required.memoryBytes).toBe(2 * (512 + 128) * 1024 ** 2);
  expect(limitsOnlyPlan.required.memoryLimitBytes).toBe(2 * (1024 + 128) * 1024 ** 2);
});
