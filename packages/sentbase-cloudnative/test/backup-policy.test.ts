import { expect, it } from "vitest";
import { renderActorRbac, renderAdmission, renderBackupFixtures } from "@sentropic/sentbase-cloudnative/platform";
import { catalog, images, policy } from "./fixtures.js";
import { evaluate } from "./cel.js";

const params = policy().namespacePolicy;
const actors = { gatekeeper: "control", operator: "operator", installer: "platform-installer" };
const rendered = renderAdmission({ actors, images, catalogs: [catalog], namespaces: [params] });
const configMap = rendered.items.find((i) => i.kind === "ConfigMap")!;
function spec(suffix: string) {
  const vap = rendered.items.find(
    (i) => i.kind === "ValidatingAdmissionPolicy" && i.metadata.name.endsWith("-" + suffix),
  );
  if (vap?.kind !== "ValidatingAdmissionPolicy") throw Error("Missing policy " + suffix);
  return vap.spec;
}
const cluster = spec("shape");
function backupAllowed(s: Record<string, unknown>, physical = true, data: object = configMap.data!) {
  const vars: Record<string, unknown> = { s, physical };
  const scope = {
    variables: vars,
    params: { data },
    request: { resource: { resource: "clusters", group: "postgresql.cnpg.io" } },
  };
  vars.archivers = evaluate(cluster.variables!.find((v) => v.name === "archivers")!.expression, scope);
  const checks = cluster.validations.filter((v) =>
    /archive plugin|assigned prefix|External clusters|Recovery requires/.test(v.message!),
  );
  expect(checks).toHaveLength(4);
  return checks.every((c) => evaluate(c.expression, scope));
}
const plugin = {
  name: "barman-cloud.cloudnative-pg.io",
  parameters: { barmanObjectName: params.assignedStore },
};
const archiver = { ...plugin, isWALArchiver: true };
const store = { destinationPath: params.assignedBackupPrefix };
const source = { name: "original", plugin };
const recovery = { source: source.name };

it.each(["CREATE", "UPDATE", "DELETE"])(
  "reserves parameter and ObjectStore creation for the installer and updates for the gatekeeper on %s",
  (operation) => {
    const writer = spec("writer");
    for (const [group, resource, name, protectedResource, assigned] of [
      ["", "configmaps", "sentbase-cnpg-policy", true, true],
      ["", "configmaps", "other", false, false],
      ["barmancloud.cnpg.io", "objectstores", "geo-store", true, true],
      ["barmancloud.cnpg.io", "objectstores", "other", true, false],
    ] as const) {
      const object = { metadata: { name } };
      const scope = (username: string) => ({
        request: { resource: { group, resource }, operation, namespace: params.namespace, userInfo: { username } },
        object: operation === "DELETE" ? null : object,
        oldObject: operation === "DELETE" ? object : null,
      });
      expect(evaluate(writer.matchConditions![0]!.expression, scope("tenant"))).toBe(protectedResource);
      if (protectedResource) {
        expect(evaluate(writer.validations[0]!.expression, scope("tenant"))).toBe(false);
        expect(evaluate(writer.validations[0]!.expression, scope(actors.gatekeeper))).toBe(operation === "UPDATE");
        expect(evaluate(writer.validations[0]!.expression, scope(actors.installer)))
          .toBe(operation === "CREATE" || (operation === "DELETE" && assigned));
      }
    }
    expect(evaluate(writer.validations[0]!.expression, {
      request: { resource: { group: "postgresql.cnpg.io", resource: "clusters" }, operation, userInfo: { username: actors.installer } },
    })).toBe(false);
  },
);
it("admits only the assigned ConfigMap under the installer's collection CREATE grant", () => {
  const identity = "system:serviceaccount:platform-control:installer";
  const serviceAccounts = { installer: identity, gatekeeper: "system:serviceaccount:platform-control:gatekeeper",
    operator: "system:serviceaccount:cnpg-system:operator" };
  const { items } = renderActorRbac({
    actors: serviceAccounts,
    policies: [params], secretIntents: [],
  });
  const role = items.find(item => (item as { kind: string }).kind === "Role" &&
    (item as { metadata: { name: string } }).metadata.name.endsWith("-installer")) as
    { rules: { apiGroups: string[]; resources: string[]; verbs: string[]; resourceNames?: string[] }[] };
  expect(role.rules).toContainEqual({ apiGroups: [""], resources: ["configmaps"], verbs: ["create"] });
  const writer = renderAdmission({ actors: serviceAccounts, images, catalogs: [catalog], namespaces: [params] }).items.find(item =>
    item.kind === "ValidatingAdmissionPolicy" && item.metadata.name === "sentbase-cnpg-writer")!;
  if (writer.kind !== "ValidatingAdmissionPolicy") throw Error("Writer policy missing");
  const admits = (name: string | undefined, username: string) => {
    const scope = { request: { resource: { group: "", resource: "configmaps" }, operation: "CREATE",
      namespace: params.namespace, userInfo: { username } }, object: { metadata: name ? { name } : { generateName: "other-" } } };
    return !evaluate(writer.spec.matchConditions![0]!.expression, scope) || evaluate(writer.spec.validations[0]!.expression, scope);
  };
  expect(admits("sentbase-cnpg-policy", identity)).toBe(true);
  expect(admits("other", identity)).toBe(false);
  expect(admits(undefined, identity)).toBe(false);
  expect(admits("other", "unrelated-actor")).toBe(true);
});
it("renders the selected backup credentials and checks the store name, prefix and server identity", () => {
  const [parameter, object] = renderBackupFixtures(params, {
    parameterName: "sentbase-cnpg-policy",
    credentialSecret: "archive-auth",
  });
  expect(parameter).toEqual(configMap);
  expect(object).toMatchObject({
    metadata: { name: params.assignedStore, namespace: params.namespace },
    spec: {
      configuration: {
        ...store,
        s3Credentials: {
          accessKeyId: { name: "archive-auth", key: "accessKeyId" },
          secretAccessKey: { name: "archive-auth", key: "secretAccessKey" },
        },
      },
    },
  });
  const expression = cluster.validations.find((v) =>
    v.message.startsWith("ObjectStore requires"),
  )!.expression;
  const check = (configuration: object, name = params.assignedStore) =>
    evaluate(expression, {
      request: { resource: { resource: "objectstores", group: "barmancloud.cnpg.io" } },
      params: parameter,
      object: { metadata: { name }, spec: { configuration } },
    });
  expect(check(store)).toBe(true);
  expect(check({ destinationPath: params.assignedBackupPrefix + "-other" })).toBe(false);
  expect(check(store, "other")).toBe(false);
  expect(check({ ...store, serverName: "override" })).toBe(false);
});
it("admits assigned inline and plugin sources and recovery-only scratch while isolating shared namespaces", () => {
  expect(backupAllowed({ backup: { barmanObjectStore: store } })).toBe(true);
  expect(backupAllowed({ backup: { retentionPolicy: "7d" }, plugins: [archiver] })).toBe(true);
  expect(backupAllowed({ backup: { retentionPolicy: "7d" } })).toBe(false);
  const pluginWithServerName = {
    ...source,
    plugin: { ...plugin, parameters: { ...plugin.parameters, serverName: source.name } },
  };
  for (const external of [source, pluginWithServerName, { name: source.name, barmanObjectStore: store }]) {
    const input = { externalClusters: [external], bootstrap: { recovery } };
    expect(backupAllowed({ ...input, plugins: [archiver] })).toBe(true);
    expect(backupAllowed(input, false)).toBe(true);
    expect(backupAllowed(input, false, { requirePhysicalBackup: "false" })).toBe(false);
  }
});
it.each([
  { backup: { barmanObjectStore: { ...store, serverName: "override" } } },
  { backup: { barmanObjectStore: { destinationPath: params.assignedBackupPrefix + "/other" } } },
  { plugins: [{ ...archiver, parameters: { ...archiver.parameters, serverName: "other" } }] },
  { plugins: [{ ...archiver, parameters: { ...archiver.parameters, serverName: source.name } }] },
  { externalClusters: [{ ...source, plugin: { ...plugin, parameters: { barmanObjectName: "other" } } }] },
  {
    externalClusters: [
      { ...source, plugin: { ...plugin, parameters: { barmanObjectName: "other", serverName: source.name } } },
    ],
  },
  { externalClusters: [{ name: "a", barmanObjectStore: { destinationPath: "s3://foreign/archive" } }] },
  { externalClusters: [{ name: "a", barmanObjectStore: { ...store, serverName: "other" } }] },
  {
    externalClusters: [
      { ...source, plugin: { ...plugin, parameters: { ...plugin.parameters, serverName: "other" } } },
    ],
  },
  {
    externalClusters: [
      { name: "../x", plugin: { ...plugin, parameters: { ...plugin.parameters, serverName: "../x" } } },
    ],
  },
  {
    externalClusters: [
      { name: "a/b", plugin: { ...plugin, parameters: { ...plugin.parameters, serverName: "a/b" } } },
    ],
  },
  {
    externalClusters: [
      { name: "Upper", plugin: { ...plugin, parameters: { ...plugin.parameters, serverName: "Upper" } } },
    ],
  },
  {
    externalClusters: [
      {
        name: "a".repeat(64),
        plugin: { ...plugin, parameters: { ...plugin.parameters, serverName: "a".repeat(64) } },
      },
    ],
  },
  { externalClusters: [{ ...source, connectionParameters: { host: "other" } }] },
  { externalClusters: [source], bootstrap: { recovery: { source: "missing" } } },
  { bootstrap: { recovery } },
  { externalClusters: [source], bootstrap: { recovery: { ...recovery, backup: { name: "other" } } } },
  { externalClusters: [source], bootstrap: { recovery: { ...recovery, volumeSnapshots: {} } } },
])("denies the unassigned archive configuration %j", (input) => {
  expect(backupAllowed({ ...("backup" in input ? {} : { plugins: [archiver] }), ...input })).toBe(false);
});
it.each(["jobs", "cronjobs"])("checks every container and init container in %s and keeps Python D4 images operator-only", (resource) => {
  const jobs = spec("job-images");
  const rule = jobs.validations.find((v) => v.message.startsWith("Every container"))!;
  const pin = images.find(i => i.repository === "ghcr.io/cloudnative-pg/postgresql" && i.tag === "16-standard-bookworm")!;
  const d4Pin = images.find(i => i.admission === "d4-admitted-python")!;
  const labPin = images.find(i => i.repository === "docker.io/library/postgres")!;
  const pinned = { image: pin.repository + "@" + pin.digest };
  const d4Image = { image: d4Pin.repository + "@" + d4Pin.digest };
  const labImage = { image: labPin.repository + "@" + labPin.digest };
  const check = (pod: object, username = "tenant") => {
    const job = { template: { spec: pod } };
    const scope = {
      request: { resource: { group: "batch", resource }, userInfo: { username } },
      object: { spec: resource === "jobs" ? job : { jobTemplate: { spec: job } } },
    };
    const variables = { pod: evaluate(jobs.variables!.find((v) => v.name === "pod")!.expression, scope) };
    return evaluate(rule.expression, { ...scope, variables });
  };
  expect(check({ containers: [pinned] })).toBe(true);
  expect(check({ containers: [pinned, pinned], initContainers: [pinned] })).toBe(true);
  expect(check({ containers: [d4Image] }, "tenant")).toBe(false);
  expect(check({ containers: [d4Image] }, actors.operator)).toBe(true);
  expect(check({ containers: [labImage] }, "tenant")).toBe(false);
  expect(check({ containers: [labImage] }, actors.operator)).toBe(false);
  for (const bad of [{ image: "registry.test/tenant:latest" }, { image: "repo@sha256:" + "a".repeat(64) },
    { image: pinned.image.slice(0, -1) }, {}]) {
    expect(check({ containers: [pinned, bad] })).toBe(false);
    expect(check({ containers: [pinned], initContainers: [pinned, bad] })).toBe(false);
  }
});
it.each(["backups", "scheduledbackups"])("checks the archive assignment and method for %s", resource => {
  const expression = cluster.validations.find(v => v.message.startsWith("Physical backups"))!.expression;
  const s = { cluster: { name: "geo" }, method: "plugin", pluginConfiguration: { name: plugin.name } };
  const allow = (input: object, physical: boolean, data: object = configMap.data!) => evaluate(expression, {
    request: { resource: { resource } }, variables: { physical, s: input }, params: { data },
  });
  expect(allow(s, true)).toBe(true);
  expect(allow(s, false)).toBe(false);
  expect(allow(s, true, {})).toBe(false);
  for (const change of [{ method: "volumeSnapshot" }, { cluster: {} }, { pluginConfiguration: { name: "unassigned" } },
    { pluginConfiguration: { name: plugin.name, parameters: { serverName: "other" } } }])
    expect(allow({ ...s, ...change }, true)).toBe(false);
});
