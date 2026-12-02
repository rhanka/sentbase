import { pinImageReference, pinWorkloadImages } from "@sentropic/sentbase-cloudnative/platform";
import { randomUUID } from "node:crypto";
import { pathToFileURL } from "node:url";
import { mkdtemp, rm } from "node:fs/promises";
import { join } from "node:path";
import { parseAllDocuments } from "yaml";
import {
  atomic,
  context,
  dir,
  download,
  exclusive,
  fail,
  hash,
  pins,
  preflight,
  type Pins,
} from "./common.js";
import { explicitTarget, readGuard, runLabKubectl } from "./guard.js";

type CertManagerState = { state: "absent" | "ready" } | { state: "partial"; reason: string };
interface Webhook {
  name: string;
  failurePolicy?: string;
  clientConfig?: { service?: { name: string; namespace: string } };
  rules?: { apiGroups: string[]; apiVersions: string[]; operations: string[]; resources: string[] }[];
}

export async function probeCertManager(
  kube: (...args: string[]) => Promise<string>, dryRun: () => Promise<unknown>,
): Promise<CertManagerState> {
  const crds = await kube("get", "crd", "-o", "name");
  const configs: { items: { webhooks?: Webhook[] }[] } = JSON.parse(
    await kube("get", "validatingwebhookconfigurations", "-o", "json"),
  );
  const webhooks = configs.items.flatMap(config => config.webhooks ?? [])
    .filter(webhook => webhook.name === "webhook.cert-manager.io");
  if (!webhooks.length && !crds.split("\n").some(line => /\.cert-manager\.io$/.test(line.trim())))
    return { state: "absent" };
  const partial = (reason: string): CertManagerState => ({ state: "partial", reason });
  const resources = ["certificates", "issuers"];
  try {
    const api: { resources: { name: string; namespaced: boolean }[] } = JSON.parse(
      await kube("get", "--raw", "/apis/cert-manager.io/v1"),
    );
    if (!resources.every(name => api.resources.some(r => r.name === name && r.namespaced)))
      return partial("Certificate and Issuer APIs must both be served");
  } catch {
    return partial("Certificate and Issuer API discovery failed");
  }
  const matches = (entries: string[], value: string) => entries.includes(value) || entries.includes("*");
  const webhook = webhooks.find(w => {
    const service = w.clientConfig?.service;
    return service?.name && service.namespace && (w.failurePolicy ?? "Fail") === "Fail" &&
      resources.every(resource => w.rules?.some(rule =>
        matches(rule.apiGroups, "cert-manager.io") && matches(rule.apiVersions, "v1") &&
        matches(rule.operations, "CREATE") && (matches(rule.resources, resource) || rule.resources.includes("*/*"))));
  });
  const service = webhook?.clientConfig?.service;
  if (!service) return partial("cert-manager validating webhook is missing or does not enforce both APIs");
  try {
    const slices: { items: { endpoints?: { conditions?: { ready?: boolean } }[] }[] } = JSON.parse(
      await kube("get", "endpointslices", "-n", service.namespace, "-l", "kubernetes.io/service-name=" + service.name, "-o", "json"),
    );
    if (!slices.items.some(slice => slice.endpoints?.some(endpoint => endpoint.conditions?.ready === true)))
      return partial("cert-manager validating webhook has no ready endpoint");
  } catch {
    return partial("cert-manager webhook endpoint discovery failed");
  }
  try {
    await dryRun();
  } catch {
    return partial("cert-manager webhook server-side dry-run failed");
  }
  return { state: "ready" };
}

export interface InstallSelection {
  assets: Pins["operator"][];
  skippedCertManager: boolean;
}

export function selectInstallAssets(
  versions: Pins,
  options: { operatorOnly?: boolean; certManager: CertManagerState },
): InstallSelection {
  if (options.certManager.state === "partial")
    throw new Error("Partial cert-manager installation: " + options.certManager.reason);
  if (options.operatorOnly) return { assets: [versions.operator], skippedCertManager: false };
  if (options.certManager.state === "ready")
    return { assets: [versions.operator, versions.plugin], skippedCertManager: true };
  return { assets: [versions.operator, versions.certManager, versions.plugin], skippedCertManager: false };
}

export function prepareRelease(versions: Pins, yaml: string, plugin = false) {
  const objects = parseAllDocuments(yaml)
    .map((doc) => {
      if (doc.errors.length) throw new Error("Invalid release YAML");
      return doc.toJS();
    })
    .filter(Boolean)
    .map((object) => pinWorkloadImages(versions.images, object));
  if (plugin) {
    const config = objects.find((o) => o.kind === "Secret" && o.data?.SIDECAR_IMAGE);
    if (!config) throw new Error("Missing plugin sidecar image");
    const sidecar = Buffer.from(config.data.SIDECAR_IMAGE, "base64").toString().trim();
    config.data.SIDECAR_IMAGE = Buffer.from(pinImageReference(versions.images, sidecar)).toString("base64");
  }
  return objects;
}

// Check every release before the first apply, then install in dependency order.
export async function installReleases(target: string[], operatorOnly = false) {
  await readGuard(target);
  const versions = await pins();
  const scratch = await mkdtemp(join(dir, "install-"));
  async function kube(...args: string[]) {
    await preflight();
    return runLabKubectl(target, args);
  }
  async function apply(items: object[]) {
    const path = join(scratch, "objects.json");
    await atomic(path, JSON.stringify({ apiVersion: "v1", kind: "List", items }));
    await kube("apply", "--server-side", "-f", path);
  }
  try {
    const certManager = await probeCertManager(kube, async () => {
      const name = "cnpg-cert-check-" + randomUUID();
      const metadata = { name, namespace: "default" };
      const apiVersion = "cert-manager.io/v1";
      const path = join(scratch, "cert-manager-probe.json");
      await atomic(path, JSON.stringify({ apiVersion: "v1", kind: "List", items: [
        { apiVersion, kind: "Issuer", metadata, spec: { selfSigned: {} } },
        { apiVersion, kind: "Certificate", metadata, spec: {
          dnsNames: ["cnpg-cert-check.invalid"], secretName: name, issuerRef: { name },
        } },
      ] }));
      await kube("create", "--dry-run=server", "-f", path);
    });
    const { assets, skippedCertManager } = selectInstallAssets(versions, { operatorOnly, certManager });
    if (skippedCertManager)
      console.log("Skipping pinned cert-manager release: Certificate and Issuer APIs and webhook are ready");
    const releases = [];
    for (const asset of assets) {
      const bytes = await download(asset.url);
      if (hash(bytes) !== asset.sha256) throw new Error("Manifest checksum mismatch for " + asset.version);
      releases.push(prepareRelease(versions, bytes.toString(), asset === versions.plugin));
    }
    for (const objects of releases) {
      const deployments = objects.filter((o) => o.kind === "Deployment");
      // cert-manager can call its webhook as soon as the controller starts.
      deployments.sort(
        (a, b) => Number(b.metadata.name.endsWith("-webhook")) - Number(a.metadata.name.endsWith("-webhook")),
      );
      await apply(objects.filter((o) => o.kind !== "Deployment"));
      for (const dep of deployments) {
        if (operatorOnly) {
          // Move fixtures share this worker, so each instance can reuse the running manager image.
          const pod = dep.spec.template.spec;
          pod.nodeSelector = { ...pod.nodeSelector, "kubernetes.io/hostname": context + "-agent-0" };
        }
        await apply([dep]);
        await kube(
          "rollout",
          "status",
          "-n",
          dep.metadata.namespace,
          "deployment/" + dep.metadata.name,
          "--timeout=210s",
        );
        console.log("Available", dep.metadata.name);
      }
    }
  } finally {
    await rm(scratch, { recursive: true, force: true });
  }
}

async function install() {
  const args = process.argv.slice(2);
  const operatorOnly = args[0] === "--operator-only";
  const target = explicitTarget(operatorOnly ? args.slice(1) : args);
  await installReleases(target, operatorOnly);
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href)
  exclusive(install).catch(fail);
