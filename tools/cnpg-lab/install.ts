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
const releaseNamespace = "cnpg-system";
const validator = "webhook.cert-manager.io";
const certApiVersion = "cert-manager.io/v1";
type CertProbeKind = "Issuer" | "Certificate";
type CertProbeResult = "accepted" | "cert-manager-denied";
interface CertProbe {
  apiVersion: typeof certApiVersion;
  kind: CertProbeKind;
  metadata: { name: string; namespace: string };
  spec: object;
}
interface LabelSelector {
  matchLabels?: Record<string, string>;
  matchExpressions?: { key: string; operator: string; values?: string[] }[];
}
interface Webhook {
  name: string;
  failurePolicy?: string;
  clientConfig?: { service?: { name: string; namespace: string } };
  rules?: { apiGroups: string[]; apiVersions: string[]; operations: string[]; resources: string[]; scope?: string }[];
  namespaceSelector?: LabelSelector;
  objectSelector?: LabelSelector;
  matchConditions?: object[];
}

function selectsNamespace(selector: LabelSelector | undefined, labels: Record<string, string>) {
  return Object.entries(selector?.matchLabels ?? {}).every(([key, value]) => labels[key] === value) &&
    (selector?.matchExpressions ?? []).every(({ key, operator, values }) => {
      const hasLabel = Object.hasOwn(labels, key);
      switch (operator) {
        case "In": return hasLabel && values?.includes(labels[key]!);
        case "NotIn": return values !== undefined && (!hasLabel || !values.includes(labels[key]!));
        case "Exists": return hasLabel;
        case "DoesNotExist": return !hasLabel;
        default: return false;
      }
    });
}

export function isCertManagerDenial(kind: CertProbeKind, stderr: string) {
  const expected = kind === "Issuer" ? "may not specify more than one issuer type" : "must be greater than renewBefore";
  return stderr.split("\n").some(line => line.includes(`admission webhook "${validator}" denied the request:`) &&
    line.includes(expected));
}

export async function probeCertManager(
  kube: (...args: string[]) => Promise<string>, dryRun: (object: CertProbe) => Promise<CertProbeResult>,
  bootstrapNamespace?: () => Promise<void>,
): Promise<CertManagerState> {
  const partial = (reason: string): CertManagerState => ({ state: "partial", reason });
  let crds: string;
  let webhooks: Webhook[];
  try {
    crds = await kube("get", "crd", "-o", "name");
    const configs: { items: { webhooks?: Webhook[] }[] } = JSON.parse(
      await kube("get", "validatingwebhookconfigurations", "-o", "json"),
    );
    webhooks = configs.items.flatMap(config => config.webhooks ?? []).filter(webhook => webhook.name === validator);
  } catch {
    return partial("cert-manager installation discovery failed");
  }
  if (!webhooks.length && !crds.split("\n").some(line => /\.cert-manager\.io$/.test(line.trim())))
    return { state: "absent" };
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
  let labels: Record<string, string>;
  try {
    const readNamespace = () => kube("get", "namespace", releaseNamespace, "--ignore-not-found", "-o", "json");
    let raw = await readNamespace();
    if (!raw.trim() && bootstrapNamespace) {
      await bootstrapNamespace();
      raw = await readNamespace();
    }
    const result = JSON.parse(raw);
    labels = result.metadata.labels;
    if (labels["kubernetes.io/metadata.name"] !== releaseNamespace || result.metadata.deletionTimestamp)
      return partial("Release namespace identity or readiness is unknown");
  } catch {
    return partial("Cannot verify cert-manager validation in the release namespace");
  }
  const matches = (entries: string[], value: string) => entries.includes(value) || entries.includes("*");
  const webhook = webhooks.find(w => {
    const service = w.clientConfig?.service;
    return service?.name && service.namespace && (w.failurePolicy ?? "Fail") === "Fail" &&
      selectsNamespace(w.namespaceSelector, labels) &&
      !Object.keys(w.objectSelector?.matchLabels ?? {}).length && !w.objectSelector?.matchExpressions?.length &&
      !w.matchConditions?.length &&
      resources.every(resource => w.rules?.some(rule =>
        (!rule.scope || rule.scope === "*" || rule.scope === "Namespaced") &&
        matches(rule.apiGroups, "cert-manager.io") && matches(rule.apiVersions, "v1") &&
        matches(rule.operations, "CREATE") && (matches(rule.resources, resource) || rule.resources.includes("*/*"))));
  });
  const service = webhook?.clientConfig?.service;
  if (!service) return partial("cert-manager validating webhook applicability in the release namespace is unconfirmed");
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
    const deployments: { items: { metadata: { generation?: number }; status?: {
      observedGeneration?: number; availableReplicas?: number; conditions?: { type: string; status: string }[];
    } }[] } = JSON.parse(await kube("get", "deployments", "-n", service.namespace, "-l",
      "app.kubernetes.io/name=cert-manager,app.kubernetes.io/component=controller", "-o", "json"));
    if (!deployments.items.some(({ metadata, status }) => metadata.generation !== undefined &&
      status?.observedGeneration === metadata.generation && (status.availableReplicas ?? 0) > 0 &&
      status.conditions?.some(c => c.type === "Available" && c.status === "True")))
      return partial("cert-manager controller is unavailable");
  } catch {
    return partial("cert-manager controller discovery failed");
  }
  try {
    const name = "cnpg-cert-check-" + randomUUID();
    const metadata = { name, namespace: releaseNamespace };
    const issuer = { apiVersion: certApiVersion, kind: "Issuer", metadata, spec: { selfSigned: {} } } as const;
    const certificate = { apiVersion: certApiVersion, kind: "Certificate", metadata, spec: {
      dnsNames: ["cnpg-cert-check.invalid"], secretName: name, issuerRef: { name },
    } } as const;
    if (await dryRun(issuer) !== "accepted" || await dryRun(certificate) !== "accepted")
      return partial("cert-manager dry-run denied valid release-namespace probes");
    // Both specs pass schema decoding but violate a cert-manager webhook validation.
    if (await dryRun({ ...issuer, spec: { ...issuer.spec, ca: { secretName: name } } }) !== "cert-manager-denied" ||
        await dryRun({ ...certificate, spec: { ...certificate.spec, duration: "1h", renewBefore: "2h" } }) !== "cert-manager-denied")
      return partial("cert-manager webhook validation was not observed for both dry-runs");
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

interface ReleaseObject {
  apiVersion?: string;
  kind?: string;
  metadata?: { name?: string; labels?: Record<string, string> };
}

export async function bootstrapReleaseNamespace(objects: readonly ReleaseObject[], create: (namespace: ReleaseObject) => Promise<unknown>) {
  const namespaces = objects.filter(object => object.apiVersion === "v1" && object.kind === "Namespace" &&
    object.metadata?.name === releaseNamespace);
  if (namespaces.length !== 1) throw new Error("Expected the pinned operator release namespace");
  await create(namespaces[0]!);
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
    async function loadRelease(asset: Pins["operator"]) {
      const bytes = await download(asset.url);
      if (hash(bytes) !== asset.sha256) throw new Error("Manifest checksum mismatch for " + asset.version);
      const plugin = asset === versions.plugin;
      const objects = prepareRelease(versions, bytes.toString(), plugin);
      if (plugin && !["Issuer", "Certificate"].every(kind => {
        const resources = objects.filter(object => object.kind === kind && object.apiVersion === certApiVersion);
        return resources.length && resources.every(object => object.metadata.namespace === releaseNamespace);
      })) throw new Error("Plugin certificate resources must use the verified release namespace");
      return objects;
    }
    const operator = await loadRelease(versions.operator);
    const certManager = await probeCertManager(kube, async object => {
      const path = join(scratch, "cert-manager-probe.json");
      await atomic(path, JSON.stringify(object));
      await preflight();
      const denied = new Error("cert-manager validation observed");
      try {
        await runLabKubectl(target, ["create", "--dry-run=server", "-f", path],
          stderr => isCertManagerDenial(object.kind, stderr) ? denied : undefined);
        return "accepted";
      } catch (error) {
        if (error === denied) return "cert-manager-denied";
        throw error;
      }
    }, () => bootstrapReleaseNamespace(operator, async object => {
      const path = join(scratch, "release-namespace.json");
      await atomic(path, JSON.stringify(object));
      await kube("create", "-f", path);
    }));
    const { assets, skippedCertManager } = selectInstallAssets(versions, { operatorOnly, certManager });
    if (skippedCertManager)
      console.log("Skipping pinned cert-manager release: controller and validation are ready in", releaseNamespace);
    const releases = [];
    for (const asset of assets) releases.push(asset === versions.operator ? operator : await loadRelease(asset));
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
