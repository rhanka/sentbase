import { pinImageReference, pinWorkloadImages } from "@sentropic/opendb-cloudnative/platform";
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
    const assets = operatorOnly
      ? [versions.operator]
      : [versions.operator, versions.certManager, versions.plugin];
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
