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
function cluster(options: { crds: string; webhook?: object; resources?: string[]; endpointReady?: boolean }) {
  return vi.fn(async (...args: string[]) => {
    if (args.includes("crd")) return options.crds;
    if (args.includes("validatingwebhookconfigurations"))
      return JSON.stringify({ items: options.webhook ? [{ webhooks: [options.webhook] }] : [] });
    if (args.includes("/apis/cert-manager.io/v1"))
      return JSON.stringify({ resources: options.resources?.map(name => ({ name, namespaced: true })) ?? [] });
    if (args.includes("endpointslices"))
      return JSON.stringify({ items: [{ endpoints: [{ conditions: { ready: options.endpointReady ?? true } }] }] });
    throw Error("Unexpected readiness query");
  });
}

it("keeps fresh cert-manager installation when neither the CRDs nor the webhook exist", async () => {
  const dryRun = vi.fn();
  await expect(installer.probeCertManager(cluster({ crds: "" }), dryRun)).resolves.toEqual({ state: "absent" });
  expect(dryRun).not.toHaveBeenCalled();
});

it("requires both served APIs and a successful webhook dry-run before skipping cert-manager", async () => {
  const crds = [crd("certificates"), crd("issuers")].join("\n");
  const dryRun = vi.fn();
  const kube = cluster({ crds, webhook, resources: ["certificates", "issuers"] });
  await expect(installer.probeCertManager(kube, dryRun)).resolves.toEqual({ state: "ready" });
  expect(dryRun).toHaveBeenCalledOnce();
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
