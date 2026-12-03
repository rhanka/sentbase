import { expect, it, vi } from "vitest";
import { pins } from "../../tools/cnpg-lab/common.js";
import * as installer from "../../tools/cnpg-lab/install.js";

const crd = (name: string) => "customresourcedefinition.apiextensions.k8s.io/" + name + ".cert-manager.io";
const webhook = {
  name: "webhook.cert-manager.io",
  failurePolicy: "Fail",
  clientConfig: { service: { name: "cert-manager-webhook", namespace: "cert-manager" } },
  rules: [{ apiGroups: ["cert-manager.io"], apiVersions: ["v1"], operations: ["CREATE"], resources: ["*/*"] }],
};
function cluster(options: { crds: string; webhook?: object; resources?: string[]; endpointReady?: boolean;
  controllerReady?: boolean; namespacePresent?: boolean; namespaceLabels?: Record<string, string> }) {
  return vi.fn(async (...args: string[]) => {
    if (args.includes("crd")) return options.crds;
    if (args.includes("validatingwebhookconfigurations"))
      return JSON.stringify({ items: options.webhook ? [{ webhooks: [options.webhook] }] : [] });
    if (args.includes("/apis/cert-manager.io/v1"))
      return JSON.stringify({ resources: options.resources?.map(name => ({ name, namespaced: true })) ?? [] });
    if (args.includes("endpointslices"))
      return JSON.stringify({ items: [{ endpoints: [{ conditions: { ready: options.endpointReady ?? true } }] }] });
    if (args.includes("namespace") && args.includes("cnpg-system")) {
      if (options.namespacePresent === false) throw Error("Namespace missing");
      return JSON.stringify({ metadata: { labels: { "kubernetes.io/metadata.name": "cnpg-system", ...options.namespaceLabels } } });
    }
    if (args.includes("deployments"))
      return JSON.stringify({ items: options.controllerReady === false ? [] : [{
        metadata: { generation: 2 },
        status: { observedGeneration: 2, availableReplicas: 1, conditions: [{ type: "Available", status: "True" }] },
      }] });
    throw Error("Unexpected readiness query");
  });
}

it("bootstraps the verified CNPG release namespace before reusing healthy cert-manager", async () => {
  const namespace = { apiVersion: "v1", kind: "Namespace", metadata: { name: "cnpg-system", labels: { release: "cnpg" } } };
  const options = { crds: crd("certificates"), resources: ["certificates", "issuers"],
    webhook: { ...webhook, namespaceSelector: { matchLabels: { release: "cnpg" } } }, namespacePresent: false,
    namespaceLabels: {} as Record<string, string> };
  const existing = cluster(options);
  const kube = vi.fn(async (...args: string[]) => args[1] === "namespace" && !options.namespacePresent &&
    args.includes("--ignore-not-found") ? "" : existing(...args));
  const create = vi.fn(async (object: { metadata?: { labels?: Record<string, string> } }) => {
    options.namespacePresent = true;
    options.namespaceLabels = object.metadata?.labels ?? {};
  });
  const bootstrap = () => installer.bootstrapReleaseNamespace([namespace, { kind: "Deployment" }], create);
  const dryRun = vi.fn(async (object: { spec: object }) =>
    "ca" in object.spec || "renewBefore" in object.spec ? "cert-manager-denied" as const : "accepted" as const);
  await expect(installer.probeCertManager(kube, dryRun, bootstrap)).resolves.toEqual({ state: "ready" });
  expect(create).toHaveBeenCalledExactlyOnceWith(namespace);
  expect(dryRun).toHaveBeenCalledTimes(4);
  expect(create.mock.invocationCallOrder[0]!).toBeLessThan(dryRun.mock.invocationCallOrder[0]!);
  expect(installer.selectInstallAssets(await pins(), { certManager: { state: "ready" } }).skippedCertManager).toBe(true);
  await expect(installer.bootstrapReleaseNamespace([{ kind: "Deployment" }], create)).rejects.toThrow(/pinned operator release/);
  expect(create).toHaveBeenCalledTimes(1);
});

it("keeps fresh cert-manager installation when neither the CRDs nor the webhook exist", async () => {
  const dryRun = vi.fn();
  await expect(installer.probeCertManager(cluster({ crds: "" }), dryRun)).resolves.toEqual({ state: "absent" });
  expect(dryRun).not.toHaveBeenCalled();
});

it("requires both served APIs and both cert-manager validation denials before skipping its release", async () => {
  const crds = [crd("certificates"), crd("issuers")].join("\n");
  const dryRun = vi.fn(async (object: { kind: string; metadata: { namespace: string }; spec: object }) =>
    "ca" in object.spec || "renewBefore" in object.spec ? "cert-manager-denied" as const : "accepted" as const);
  const kube = cluster({ crds, webhook, resources: ["certificates", "issuers"] });
  await expect(installer.probeCertManager(kube, dryRun)).resolves.toEqual({ state: "ready" });
  expect(dryRun.mock.calls.map(([object]) => [object.kind, object.metadata.namespace]))
    .toEqual([["Issuer", "cnpg-system"], ["Certificate", "cnpg-system"],
      ["Issuer", "cnpg-system"], ["Certificate", "cnpg-system"]]);
  await expect(installer.probeCertManager(cluster({ crds, webhook, resources: ["certificates"] }), dryRun))
    .resolves.toMatchObject({ state: "partial", reason: expect.stringContaining("Issuer") });
  await expect(installer.probeCertManager(kube, async () => { throw Error("connection failed"); }))
    .resolves.toMatchObject({ state: "partial", reason: expect.stringContaining("webhook") });
  await expect(installer.probeCertManager(
    cluster({ crds, webhook, resources: ["certificates", "issuers"], endpointReady: false }), dryRun,
  )).resolves.toMatchObject({ state: "partial", reason: expect.stringContaining("ready endpoint") });
  await expect(installer.probeCertManager(cluster({ crds: "", webhook }), dryRun))
    .resolves.toMatchObject({ state: "partial" });
});

it.each([
  ["controller absent", { controllerReady: false }],
  ["release namespace unreadable", { namespacePresent: false }],
  ["namespace selector excludes the release", { webhook: { ...webhook, namespaceSelector: {
    matchExpressions: [{ key: "kubernetes.io/metadata.name", operator: "NotIn", values: ["cnpg-system"] }],
  } } }],
  ["object selector restricts validation", { webhook: { ...webhook, objectSelector: { matchLabels: { "probe-only": "yes" } } } }],
  ["match condition restricts validation", { webhook: { ...webhook, matchConditions: [{ name: "skip", expression: "false" }] } }],
])("classifies cert-manager as partial when %s", async (_reason, overrides) => {
  const kube = cluster({ crds: crd("certificates"), webhook, resources: ["certificates", "issuers"], ...overrides });
  const dryRun = vi.fn(async () => "accepted" as const);
  const bootstrap = vi.fn();
  await expect(installer.probeCertManager(kube, dryRun, bootstrap)).resolves.toMatchObject({ state: "partial" });
  expect(bootstrap).not.toHaveBeenCalled();
  expect(dryRun).not.toHaveBeenCalled();
});

it("fails closed when a dry-run is accepted without validation or a different webhook denies it", async () => {
  const kube = cluster({ crds: crd("certificates"), webhook: { ...webhook, namespaceSelector: {
    matchLabels: { "kubernetes.io/metadata.name": "cnpg-system" },
  } }, resources: ["certificates", "issuers"] });
  const dryRun = vi.fn(async () => "accepted" as const);
  await expect(installer.probeCertManager(kube, dryRun)).resolves.toMatchObject({ state: "partial" });
  expect(dryRun).toHaveBeenCalled();
  const detail = "spec.renewBefore: certificate duration 1h0m0s must be greater than renewBefore 2h0m0s";
  expect(installer.isCertManagerDenial("Certificate", 'admission webhook "webhook.cert-manager.io" denied the request: ' + detail)).toBe(true);
  expect(installer.isCertManagerDenial("Certificate", 'admission webhook "other" denied the request: ' + detail)).toBe(false);
  expect(installer.isCertManagerDenial("Certificate", 'failed calling webhook "webhook.cert-manager.io": ' + detail)).toBe(false);
  expect(installer.isCertManagerDenial("Issuer", 'admission webhook "webhook.cert-manager.io" denied the request: ' +
    "spec.selfSigned: Forbidden: may not specify more than one issuer type")).toBe(true);
});

it("stops release selection for a partial cert-manager installation even in operator-only mode", async () => {
  const versions = await pins();
  const options = { certManager: { state: "partial", reason: "Issuer API missing" } } as const;
  expect(() => installer.selectInstallAssets(versions, options))
    .toThrow(/partial cert-manager.*Issuer/i);
  expect(() => installer.selectInstallAssets(versions, { ...options, operatorOnly: true }))
    .toThrow(/partial cert-manager/i);
});

it("skips the pinned cert-manager release when it is already installed, keeping install order", async () => {
  const versions = await pins();
  const full = installer.selectInstallAssets(versions, { certManager: { state: "absent" } });
  expect(full.assets.map((a) => a.version)).toEqual([
    versions.operator.version,
    versions.certManager.version,
    versions.plugin.version,
  ]);
  expect(full.skippedCertManager).toBe(false);
  const skipped = installer.selectInstallAssets(versions, { certManager: { state: "ready" } });
  expect(skipped.assets.map((a) => a.version)).toEqual([versions.operator.version, versions.plugin.version]);
  expect(skipped.skippedCertManager).toBe(true);
  const operatorOnly = installer.selectInstallAssets(versions, { operatorOnly: true, certManager: { state: "ready" } });
  expect(operatorOnly.assets).toEqual([versions.operator]);
  expect(operatorOnly.skippedCertManager).toBe(false);
});
