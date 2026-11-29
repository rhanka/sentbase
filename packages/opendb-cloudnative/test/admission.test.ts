import { expect, it } from "vitest";
import {
  admittedImage,
  plan,
  renderAdmission,
  renderCatalog,
  type AdmissionConfig,
} from "@sentropic/opendb-cloudnative/platform";
import { catalog, images, policy, quota, request } from "./fixtures.js";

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
  };
}
it.each(["deny", "warn"] as const)("renders paired writer and shape policies for %s admission", (stage) => {
  const { items } = renderAdmission({ ...config(), stage });
  const item = (kind: string, name: string) =>
    items.find((i) => i.kind === kind && i.metadata.name === "opendb-cnpg-" + name);
  const validation = (part: string) => expect.objectContaining({ expression: expect.stringContaining(part) });
  expect(items.map((i) => i.kind)).toEqual([
    "ValidatingAdmissionPolicy",
    "ValidatingAdmissionPolicyBinding",
    "ValidatingAdmissionPolicy",
    "ValidatingAdmissionPolicyBinding",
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
          { resources: ["clusters"], operations: ["CREATE", "UPDATE"] },
          { apiGroups: ["barmancloud.cnpg.io"], resources: ["objectstores"] },
          { apiGroups: ["batch"], resources: ["jobs", "cronjobs"] },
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
        validation("opendb.io/request"),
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
        policyName: "opendb-cnpg-" + name,
        validationActions: [stage === "warn" ? "Warn" : "Deny", "Audit"],
      },
    });
  expect(item("ValidatingAdmissionPolicyBinding", "shape")).toMatchObject({
    spec: { paramRef: { name: "opendb-cnpg-policy", parameterNotFoundAction: "Deny" } },
  });
  const batch = item("ValidatingAdmissionPolicyBinding", "job-images");
  expect(batch).toMatchObject({
    spec: {
      policyName: "opendb-cnpg-shape",
      validationActions: [stage === "warn" ? "Warn" : "Deny", "Audit"],
      matchResources: { resourceRules: [{ apiGroups: ["batch"], resources: ["jobs", "cronjobs"] }] },
    },
  });
  expect(batch).not.toHaveProperty("spec.paramRef");
  expect(items.slice(-2)).toMatchObject([
    {
      metadata: { name: "opendb-cnpg-policy", namespace: "geo-preprod" },
      data: { requirePhysicalBackup: "true", assignedStore: "geo-store" },
    },
    {
      metadata: { name: "opendb-cnpg-policy", namespace: "pg-shared-nonprod" },
      data: { requirePhysicalBackup: "false" },
    },
  ]);
});
it("requires a store and prefix in physical mode and forbids physical backup in shared namespaces", () => {
  const physical = policy().namespacePolicy;
  for (const params of [
    { ...physical, assignedStore: undefined },
    { ...physical, assignedBackupPrefix: undefined },
    { ...physical, namespace: "pg-shared-prod" },
  ]) {
    expect(() => renderAdmission({ ...config(), namespaces: [params] })).toThrow();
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
