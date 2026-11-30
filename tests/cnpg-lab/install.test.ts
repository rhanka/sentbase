import { expect, it } from "vitest";
import { pins } from "../../tools/cnpg-lab/common.js";
import { isCertManagerInstalled, selectInstallAssets } from "../../tools/cnpg-lab/install.js";

it("detects a platform-installed cert-manager from the cluster CRD list", () => {
  expect(isCertManagerInstalled("customresourcedefinition.apiextensions.k8s.io/certificates.cert-manager.io\n")).toBe(true);
  expect(isCertManagerInstalled("")).toBe(false);
  expect(isCertManagerInstalled("customresourcedefinition.apiextensions.k8s.io/clusters.postgresql.cnpg.io\n")).toBe(
    false,
  );
});

it("skips the pinned cert-manager release when it is already installed, keeping install order", async () => {
  const versions = await pins();
  const full = selectInstallAssets(versions, { certManagerPresent: false });
  expect(full.assets.map((a) => a.version)).toEqual([
    versions.operator.version,
    versions.certManager.version,
    versions.plugin.version,
  ]);
  expect(full.skippedCertManager).toBe(false);
  const skipped = selectInstallAssets(versions, { certManagerPresent: true });
  expect(skipped.assets.map((a) => a.version)).toEqual([versions.operator.version, versions.plugin.version]);
  expect(skipped.skippedCertManager).toBe(true);
  const operatorOnly = selectInstallAssets(versions, { operatorOnly: true, certManagerPresent: true });
  expect(operatorOnly.assets).toEqual([versions.operator]);
  expect(operatorOnly.skippedCertManager).toBe(false);
});
