import { expect, it } from "vitest";
import {
  admittedImage,
  approvedJobDigests,
  plan,
  renderAdmission,
  renderCatalog,
  type AdmissionConfig,
} from "@sentropic/sentbase-cloudnative/platform";
import { catalog, images, policy, quota, request } from "./fixtures.js";
import { evaluate } from "./cel.js";

const actors = {
  gatekeeper: "system:serviceaccount:control:gatekeeper",
  operator: "system:serviceaccount:cnpg-system:cnpg-manager",
};
function config(): AdmissionConfig {
  return {
    actors,
    images,
    catalogs: [catalog],
    namespaces: [policy().namespacePolicy, policy("cross-tenant-pool").namespacePolicy],
    managedJobNamespaces: ["geo-preprod", "rivers-dev"],
  };
}
it.each(["deny", "warn"] as const)("renders paired writer and shape policies for %s admission", (stage) => {
  const { items } = renderAdmission({ ...config(), stage });
  const item = (kind: string, name: string) =>
    items.find((i) => i.kind === kind && i.metadata.name === "sentbase-cnpg-" + name);
  const validation = (part: string) => expect.objectContaining({ expression: expect.stringContaining(part) });
  expect(items.map((i) => i.kind)).toEqual([
    "ValidatingAdmissionPolicy",
    "ValidatingAdmissionPolicyBinding",
    "ValidatingAdmissionPolicy",
    "ValidatingAdmissionPolicyBinding",
    "ValidatingAdmissionPolicy",
    "ValidatingAdmissionPolicyBinding",
    "ConfigMap",
    "ConfigMap",
  ]);
  expect(item("ValidatingAdmissionPolicy", "writer")).toMatchObject({
    spec: {
      failurePolicy: "Fail",
      matchConstraints: {
        resourceRules: [
          { resources: ["*"], operations: ["CREATE", "UPDATE", "DELETE"] },
          { apiGroups: [""], resources: ["configmaps"] },
          { apiGroups: ["barmancloud.cnpg.io"], resources: ["objectstores"] },
        ],
      },
      validations: expect.arrayContaining([
        validation(JSON.stringify([actors.gatekeeper, actors.operator])),
        validation("!= 'imagecatalogs'"),
        validation(renderCatalog(catalog, images).spec.images[0]!.image),
      ]),
    },
  });
  expect(item("ValidatingAdmissionPolicy", "shape")).toMatchObject({
    spec: {
      failurePolicy: "Fail",
      matchConstraints: {
        resourceRules: [
          { resources: ["clusters", "backups", "scheduledbackups"], operations: ["CREATE", "UPDATE"] },
          { apiGroups: ["barmancloud.cnpg.io"], resources: ["objectstores"] },
        ],
      },
      paramKind: { apiVersion: "v1", kind: "ConfigMap" },
      variables: expect.arrayContaining([
        expect.objectContaining({
          name: "physical",
          expression: expect.stringContaining("!('requirePhysicalBackup' in params.data)"),
        }),
      ]),
      validations: expect.arrayContaining([
        validation("params.data.maxInstances"),
        validation("params.data.maxStorage"),
        validation("!variables.s.enableSuperuserAccess"),
        validation("sentbase.io/request"),
        validation("!has(variables.s.imageName)"),
        validation("ClusterImageCatalog"),
        validation("params.data.assignedStore"),
        validation("params.data.assignedBackupPrefix"),
        validation("!has(variables.s.backup) && variables.archivers.size() == 0"),
      ]),
    },
  });
  for (const name of ["writer", "shape"])
    expect(item("ValidatingAdmissionPolicyBinding", name)).toMatchObject({
      spec: {
        policyName: "sentbase-cnpg-" + name,
        validationActions: [stage === "warn" ? "Warn" : "Deny", "Audit"],
      },
    });
  expect(item("ValidatingAdmissionPolicyBinding", "shape")).toMatchObject({
    spec: { paramRef: { name: "sentbase-cnpg-policy", parameterNotFoundAction: "Deny" } },
  });
  const batch = item("ValidatingAdmissionPolicyBinding", "job-images");
  expect(batch).toMatchObject({
    spec: {
      policyName: "sentbase-cnpg-job-images",
      validationActions: [stage === "warn" ? "Warn" : "Deny", "Audit"],
      matchResources: {
        namespaceSelector: { matchExpressions: [{ key: "kubernetes.io/metadata.name", operator: "In", values: ["geo-preprod", "pg-shared-nonprod", "rivers-dev"] }] },
        resourceRules: [{ apiGroups: ["batch"], resources: ["jobs", "cronjobs"] }],
      },
    },
  });
  expect(batch).not.toHaveProperty("spec.paramRef");
  expect(items.slice(-2)).toMatchObject([
    {
      metadata: { name: "sentbase-cnpg-policy", namespace: "geo-preprod" },
      data: { requirePhysicalBackup: "true", assignedStore: "geo-store" },
    },
    {
      metadata: { name: "sentbase-cnpg-policy", namespace: "pg-shared-nonprod" },
      data: { requirePhysicalBackup: "false" },
    },
  ]);
});
it("excludes lab-only digests and their aliases outside a deliberately selected lab", () => {
  const pin = images.find(i => i.scope === "lab-only")!;
  const ledger = [...images, { ...pin, scope: undefined, repository: "mirror.test/client" }];
  for (const repo of [pin.repository, "mirror.test/client"])
    expect(() => admittedImage(ledger, repo, pin.tag)).toThrow(/not admitted/);
  expect(admittedImage(ledger, pin.repository, pin.tag, "lab")).toContain(pin.digest);
  expect(JSON.stringify(renderAdmission({ ...config(), images: ledger }))).not.toContain(pin.digest);
  expect(JSON.stringify(renderAdmission({ ...config(), images: ledger, imageScope: "lab" }))).toContain(pin.digest);
});
it("requires a store and prefix in physical mode, forbids physical backup in shared namespaces, and requires explicit tenant job namespaces", () => {
  const physical = policy().namespacePolicy;
  for (const params of [
    { ...physical, assignedStore: undefined },
    { ...physical, assignedBackupPrefix: undefined },
    { ...physical, namespace: "pg-shared-prod" },
  ]) {
    expect(() => renderAdmission({ ...config(), namespaces: [params] })).toThrow();
  }
  expect(() => renderAdmission({ ...config(), namespaces: [], managedJobNamespaces: [] })).toThrow(/managed job namespaces/);
  expect(() =>
    renderAdmission({
      ...config(),
      namespaces: [policy("cross-tenant-pool").namespacePolicy],
      managedJobNamespaces: undefined,
    }),
  ).toThrow(/consuming tenant job namespaces/);
  expect(() =>
    renderAdmission({
      ...config(),
      namespaces: [policy("cross-tenant-pool").namespacePolicy],
      managedJobNamespaces: ["pg-shared-nonprod"],
    }),
  ).toThrow(/consuming tenant job namespaces/);
  // Reject trailing or double slashes in assignedBackupPrefix:
  for (const badPrefix of ["s3://pg-archives/geo/cluster/", "s3://pg-archives//geo", "s3://pg-archives///"]) {
    expect(() =>
      renderAdmission({
        ...config(),
        namespaces: [{ ...physical, assignedBackupPrefix: badPrefix }],
      }),
    ).toThrow(/S3 prefix/);
  }
  // Reject equal or ancestor/descendant assignedBackupPrefix across non-recovery physical namespaces:
  const secondPhysical = {
    ...physical,
    namespace: "rivers-prod",
    assignedStore: "rivers-store",
  };
  expect(() =>
    renderAdmission({
      ...config(),
      namespaces: [physical, { ...secondPhysical, assignedBackupPrefix: physical.assignedBackupPrefix }],
    }),
  ).toThrow(/disjoint assignedBackupPrefix/);
  expect(() =>
    renderAdmission({
      ...config(),
      namespaces: [physical, { ...secondPhysical, assignedBackupPrefix: physical.assignedBackupPrefix + "/sub" }],
    }),
  ).toThrow(/disjoint assignedBackupPrefix/);
  expect(() =>
    renderAdmission({
      ...config(),
      namespaces: [{ ...secondPhysical, assignedBackupPrefix: "s3://pg-archives/geo" }, physical],
    }),
  ).toThrow(/disjoint assignedBackupPrefix/);
  // Permit disjoint non-recovery physical prefixes and a recovery scratch namespace sharing the source prefix:
  expect(() =>
    renderAdmission({
      ...config(),
      namespaces: [
        physical,
        { ...secondPhysical, assignedBackupPrefix: "s3://pg-archives/rivers/cluster" },
        {
          namespace: "geo-scratch",
          maxInstances: 1,
          maxStorage: "16Gi",
          requirePhysicalBackup: false,
          recovery: { store: "geo-store", prefix: physical.assignedBackupPrefix! },
        },
      ],
    }),
  ).not.toThrow();
});
it("rejects a quantity comparison on non-quantity operands", () => {
  expect(() => evaluate(`"a".compareTo("b")`, {})).toThrow(/Unmodeled/);
  expect(() => evaluate(`"a".isGreaterThan("b")`, {})).toThrow(/Unmodeled/);
  expect(evaluate(`quantity("1Gi").compareTo(quantity("512Mi"))`, {})).toBe(1);
  expect(evaluate(`quantity("1Gi").isGreaterThan(quantity("512Mi"))`, {})).toBe(true);
});
it("rejects Clusters whose storageClass is absent or outside the Retain allow-list", () => {
  type Vap = Extract<ReturnType<typeof renderAdmission>["items"][number], { kind: "ValidatingAdmissionPolicy" }>;
  const shape = (options?: Partial<AdmissionConfig>) => {
    const { items } = renderAdmission({ ...config(), ...options });
    return items.find(
      (i): i is Vap => i.kind === "ValidatingAdmissionPolicy" && i.metadata.name === "sentbase-cnpg-shape",
    )!;
  };
  const check = (expression: string, storageClass?: string) =>
    evaluate(expression, {
      request: { resource: { resource: "clusters" } },
      variables: { s: { storage: storageClass === undefined ? {} : { storageClass } } },
    });
  const expression = shape().spec.validations.find((v) => v.message.includes("Retain"))!.expression;
  expect(expression).toContain("block-standard");
  expect(expression).toContain("block-fast");
  expect(check(expression, "block-standard")).toBe(true);
  expect(check(expression, "rwx-standard")).toBe(true);
  expect(check(expression, undefined)).toBe(false);
  expect(check(expression, "csi-cinder-high-speed-gen2")).toBe(false);
  const lab = shape({ storageClasses: ["lab-local"] }).spec.validations.find((v) =>
    v.message.includes("Retain"),
  )!.expression;
  expect(check(lab, "lab-local")).toBe(true);
  expect(check(lab, "block-standard")).toBe(false);
  expect(() => renderAdmission({ ...config(), storageClasses: [] })).toThrow(/storage/i);
  expect(() => renderAdmission({ ...config(), storageClasses: ["bad class!"] })).toThrow(/storage/i);
});
it("scopes the writer and shape bindings to managed database namespaces", () => {
  const { items } = renderAdmission(config());
  type Binding = Extract<(typeof items)[number], { kind: "ValidatingAdmissionPolicyBinding" }>;
  const binding = (name: string) =>
    items.find((i): i is Binding => i.kind === "ValidatingAdmissionPolicyBinding" && i.metadata.name === name)!;
  for (const name of ["sentbase-cnpg-writer", "sentbase-cnpg-shape"]) {
    expect(binding(name)).toMatchObject({
      spec: {
        matchResources: {
          namespaceSelector: {
            matchExpressions: [
              {
                key: "kubernetes.io/metadata.name",
                operator: "In",
                values: ["geo-preprod", "pg-shared-nonprod"],
              },
            ],
          },
        },
      },
    });
  }
  expect(() => renderAdmission({ ...config(), namespaces: [] })).toThrow(/database namespaces/);
});
it("renders no monitoring scrape objects", () => {
  const { items } = renderAdmission(config());
  const kinds = items.map((i) => i.kind);
  for (const kind of ["PodMonitor", "ServiceMonitor", "PrometheusRule", "ScrapeConfig"]) {
    expect(kinds).not.toContain(kind);
    expect(JSON.stringify(items)).not.toContain(kind);
  }
});
it("excludes d4-admitted-python and lab-only images from tenant job digests while preserving operator digests", () => {
  const tenantDigests = approvedJobDigests(images, "platform");
  const operatorDigests = approvedJobDigests(images, "platform", "operator");
  for (const d4 of images.filter((i) => i.admission === "d4-admitted-python")) {
    expect(tenantDigests).not.toContain(d4.digest);
    expect(operatorDigests).toContain(d4.digest);
  }
  for (const [repo, tag] of [
    ["ghcr.io/k3d-io/k3d-tools", "5.9.0"],
    ["docker.io/library/postgres", "16-alpine"],
    ["docker.io/library/postgres", "17-alpine"],
    ["docker.io/postgis/postgis", "16-3.4"],
    ["docker.io/rancher/k3s", "v1.36.6-k3s1"],
  ] as const) {
    const pin = images.find((i) => i.repository === repo && i.tag === tag);
    expect(pin?.scope).toBe("lab-only");
    expect(tenantDigests).not.toContain(pin?.digest);
    expect(operatorDigests).not.toContain(pin?.digest);
  }
});
it("admits exactly the 18-standard-trixie tenant operand and no other PostgreSQL tag", () => {
  // Owner decision of 2026-12-08 ("18 maintenant, 1.31 dès stable"): no 19, no 17, no other 18.x tag.
  const admitted = images.find((i) => i.tag === "18-standard-trixie")!;
  expect(admitted.repository).toBe("ghcr.io/cloudnative-pg/postgresql");
  expect(admittedImage(images, admitted.repository, admitted.tag)).toBe(
    admitted.repository + ":" + admitted.tag + "@" + admitted.digest,
  );
  for (const tag of ["19-standard-trixie", "18.4-standard-trixie", "18-1-standard-trixie", "17-standard-trixie"]) {
    const ledger = [...images, { ...admitted, tag, digest: "sha256:" + tag.length.toString(16).padStart(64, "0") }];
    expect(() => admittedImage(ledger, admitted.repository, tag)).toThrow(/standard/);
  }
});
it("checks digest admission on every path including aliases of withdrawn images", () => {
  const { repository, tag } = catalog.images[0]!;
  const pin = images.find((i) => i.repository === repository && i.tag === tag)!;
  const withdrawn = [
    ...images,
    { ...pin, repository: "mirror.test/previous", tag: "old", admission: "not-admitted" as const },
  ];
  expect(() => admittedImage(images, repository, "16-minimal-bookworm")).toThrow(/not admitted/);
  expect(() => admittedImage(withdrawn, repository, tag)).toThrow(/not admitted/);
  expect(() => renderCatalog(catalog, withdrawn)).toThrow(/not admitted/);
  expect(() => renderAdmission({ ...config(), images: withdrawn })).toThrow(/not admitted/);
  expect(() => plan(request(), { ...policy(), images: withdrawn }, quota())).toThrow(/not admitted/);
  for (const digest of ["latest", "sha256:123", "sha256:" + "x".repeat(64)])
    expect(() => admittedImage([{ ...pin, digest }], repository, tag)).toThrow();
  expect(() => admittedImage([], repository, tag)).toThrow();
  expect(() =>
    admittedImage([{ ...pin, tag: "16-system-bookworm" }], repository, "16-system-bookworm"),
  ).toThrow(/standard/);
  expect(admittedImage(images, "ghcr.io/cloudnative-pg/postgis", "16-3.4")).toMatch(/@sha256:[a-f0-9]{64}$/);
});
