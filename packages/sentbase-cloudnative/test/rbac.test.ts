import { expect, it } from "vitest";
import { renderActorRbac } from "@sentropic/sentbase-cloudnative/platform";
import { policy } from "./fixtures.js";

const actors = {
  gatekeeper: "system:serviceaccount:platform-control:sentbase-gatekeeper",
  operator: "system:serviceaccount:cnpg-system:sentbase-operator",
};
const config = {
  actors,
  namePrefix: "sentbase-cnpg",
  secretIntents: ["archive-auth", "app-geo", "app-geo-ro", "app-geo-ops"].map(name => ({ name, namespace: "geo-preprod" })),
  policies: [
    { ...policy().namespacePolicy, namespace: "geo-preprod" },
    {
      ...policy("cross-tenant-pool").namespacePolicy,
      namespace: "pg-shared-nonprod",
      assignedStore: undefined,
      assignedBackupPrefix: undefined,
      credentialSecret: undefined,
    },
  ],
};
interface RbacItem {
  kind: string;
  metadata: { name: string; namespace?: string };
  rules?: Record<string, unknown>[];
  subjects?: { kind: string; name: string; namespace: string }[];
  roleRef?: { kind: string; name: string };
  spec?: { matchResources?: { namespaceSelector?: unknown }; podSelector?: unknown; policyTypes?: string[] };
}
function rendered() {
  return { items: renderActorRbac(config).items as unknown as RbacItem[] };
}

it("allows the gatekeeper to verify NetworkPolicies without writing them", () => {
  const role = rendered().items.find(i => i.kind === "Role" && i.metadata.name.endsWith("-gatekeeper"))!;
  expect(role.rules?.filter(rule => rule.apiGroups instanceof Array && rule.apiGroups.includes("networking.k8s.io")))
    .toEqual([{ apiGroups: ["networking.k8s.io"], resources: ["networkpolicies"], verbs: ["get"] }]);
});
it("grants the existing installer named deletes and a named ObjectStore cleanup read", () => {
  const items = renderActorRbac({
    ...config, actors: { ...actors, installer: "system:serviceaccount:platform-control:installer" },
  }).items as RbacItem[];
  const forInstaller = items.filter(item => item.metadata.name === "sentbase-cnpg-installer");
  const role = (namespace: string) => forInstaller.find(i => i.kind === "Role" && i.metadata.namespace === namespace);
  expect(role("geo-preprod")?.rules?.filter(r => (r.verbs as string[]).includes("delete"))).toEqual([
    { apiGroups: [""], resources: ["configmaps"], resourceNames: ["sentbase-cnpg-policy"], verbs: ["delete"] },
    { apiGroups: ["barmancloud.cnpg.io"], resources: ["objectstores"], resourceNames: ["geo-store"], verbs: ["get", "delete"] },
  ]);
  expect(role("geo-preprod")?.rules?.filter(r => (r.verbs as string[]).includes("get"))).toEqual([
    { apiGroups: ["barmancloud.cnpg.io"], resources: ["objectstores"], resourceNames: ["geo-store"], verbs: ["get", "delete"] },
  ]);
  expect(role("pg-shared-nonprod")?.rules?.flatMap(r => r.resources)).toEqual(["configmaps", "configmaps"]);
  expect(forInstaller.find(item => item.kind === "RoleBinding")?.subjects).toEqual([
    { kind: "ServiceAccount", namespace: "platform-control", name: "installer" },
  ]);
  expect(items.filter(item => item.kind === "ServiceAccount")).toHaveLength(2);
});
it("authorizes named archive and login Secret GETs and denies unrelated or collection reads", () => {
  const role = rendered().items.find(i => i.kind === "Role" && i.metadata.namespace === "geo-preprod" &&
    i.metadata.name.endsWith("-gatekeeper"))!;
  expect(role.rules?.filter(rule => Array.isArray(rule.resources) && rule.resources.includes("secrets"))).toEqual([{
    apiGroups: [""], resources: ["secrets"], verbs: ["get"],
    resourceNames: ["app-geo", "app-geo-ops", "app-geo-ro", "archive-auth"],
  }]);
  const updated = renderActorRbac({ ...config, secretIntents: [{ name: "replacement", namespace: "pg-shared-nonprod" }] })
    .items as RbacItem[];
  const secretGrants = updated.flatMap(i => (i.rules ?? []).filter(rule =>
    Array.isArray(rule.resources) && rule.resources.includes("secrets")).map(rule => [i.metadata.namespace, rule.resourceNames]));
  expect(secretGrants).toEqual([["pg-shared-nonprod", ["replacement"]]]);
});

it("renders the gatekeeper and operator ServiceAccounts parsed from the actor usernames", () => {
  const sas = rendered().items.filter((i) => i.kind === "ServiceAccount");
  expect(sas).toEqual([
    {
      apiVersion: "v1",
      kind: "ServiceAccount",
      metadata: { name: "sentbase-gatekeeper", namespace: "platform-control" },
      automountServiceAccountToken: false,
    },
    {
      apiVersion: "v1",
      kind: "ServiceAccount",
      metadata: { name: "sentbase-operator", namespace: "cnpg-system" },
      automountServiceAccountToken: false,
    },
  ]);
  expect(() => renderActorRbac({ ...config, actors: { ...actors, gatekeeper: "not-a-serviceaccount" } })).toThrow();
});

it("renders namespaced Roles and RoleBindings with explicit CNPG resources and named non-create operations", () => {
  const { items } = rendered();
  for (const item of items) {
    expect(item.kind).not.toMatch(/ClusterRole/);
    expect(item.metadata.namespace).toBeTruthy();
  }
  expect(items.map((i) => i.kind).sort()).toEqual([
    "Role",
    "Role",
    "Role",
    "Role",
    "RoleBinding",
    "RoleBinding",
    "RoleBinding",
    "RoleBinding",
    "ServiceAccount",
    "ServiceAccount",
  ]);
  const role = (namespace: string, actor: string) =>
    items.find(
      (i) => i.kind === "Role" && i.metadata.namespace === namespace && i.metadata.name.includes(actor),
    )!;
  expect(role("geo-preprod", "gatekeeper").rules).toEqual(
    expect.arrayContaining([
      expect.objectContaining({
        apiGroups: ["postgresql.cnpg.io"],
        resources: ["clusters", "databases"],
        verbs: ["get", "create", "update", "patch", "delete"],
      }),
      expect.objectContaining({
        apiGroups: [""],
        resources: ["configmaps"],
        resourceNames: ["sentbase-cnpg-policy"],
        verbs: ["get", "update", "patch"],
      }),
      expect.objectContaining({
        apiGroups: ["barmancloud.cnpg.io"],
        resources: ["objectstores"],
        resourceNames: ["geo-store"],
        verbs: ["get", "update", "patch"],
      }),
    ]),
  );
  // The logical-only shared pool has no assigned store: no ObjectStore rule there.
  expect(role("pg-shared-nonprod", "gatekeeper").rules).not.toContainEqual(
    expect.objectContaining({ apiGroups: ["barmancloud.cnpg.io"] }),
  );
  // The operator writes CNPG CRs only: no policy ConfigMap or ObjectStore writes.
  const operatorRules = role("geo-preprod", "operator").rules as Record<string, unknown>[];
  expect(operatorRules).toContainEqual({
    apiGroups: ["postgresql.cnpg.io"],
    resources: ["clusters/status", "databases/status", "backups/status", "scheduledbackups/status"],
    verbs: ["update", "patch"],
  });
  const gatekeeperRules = role("geo-preprod", "gatekeeper").rules!;
  expect(gatekeeperRules.filter(rule => (rule.resources as string[]).includes("jobs"))).toEqual([
    { apiGroups: ["batch"], resources: ["jobs"], verbs: ["get", "list"] },
  ]);
  expect(gatekeeperRules).toContainEqual({ apiGroups: [""], resources: ["pods"], verbs: ["list"] });
  for (const rules of [gatekeeperRules, operatorRules]) {
    expect(rules.some(rule => Array.isArray(rule.resources) && rule.resources.includes("*"))).toBe(false);
  }
  expect(operatorRules).not.toContainEqual(expect.objectContaining({ resources: ["configmaps"] }));
  expect(operatorRules).not.toContainEqual(
    expect.objectContaining({ apiGroups: ["barmancloud.cnpg.io"] }),
  );
  const binding = (namespace: string, actor: string) =>
    items.find(
      (i) => i.kind === "RoleBinding" && i.metadata.namespace === namespace && i.metadata.name.includes(actor),
    )!;
  expect(binding("geo-preprod", "gatekeeper")).toMatchObject({
    subjects: [{ kind: "ServiceAccount", name: "sentbase-gatekeeper", namespace: "platform-control" }],
    roleRef: { kind: "Role", name: expect.stringContaining("gatekeeper") },
  });
  expect(binding("pg-shared-nonprod", "operator")).toMatchObject({
    subjects: [{ kind: "ServiceAccount", name: "sentbase-operator", namespace: "cnpg-system" }],
    roleRef: { kind: "Role", name: expect.stringContaining("operator") },
  });
});

it("requires at least one managed namespace and distinct actor identities", () => {
  expect(() => renderActorRbac({ ...config, policies: [] })).toThrow(/namespace/);
  expect(() =>
    renderActorRbac({ ...config, actors: { gatekeeper: actors.gatekeeper, operator: actors.gatekeeper } }),
  ).toThrow(/distinct/);
});
