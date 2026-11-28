import { mkdtemp, rm } from "node:fs/promises";
import { join } from "node:path";
import { parseAllDocuments } from "yaml";
import { atomic, context, dir, download, exclusive, fail, hash, pins, preflight, run } from "./common.js";
import { explicitTarget, readGuard } from "./guard.js";
import { imageRef } from "./render.js";

// Install upstream releases in dependency order and wait for one deployment at a time.
async function install() {
  const args = process.argv.slice(2);
  const operatorOnly = args[0] === "--operator-only";
  const target = explicitTarget(operatorOnly ? args.slice(1) : args);
  await readGuard(target);
  const versions = await pins();
  const scratch = await mkdtemp(join(dir, "install-"));
  async function kube(...args: string[]) {
    await readGuard(target);
    await preflight();
    return run("kubectl", [...target, ...args]);
  }
  async function apply(items: object[]) {
    const path = join(scratch, "objects.json");
    await atomic(path, JSON.stringify({ apiVersion: "v1", kind: "List", items }));
    await kube("apply", "--server-side", "-f", path);
  }
  function pinned(ref: string) {
    const image = versions.images.find((i) => i.repository + ":" + i.tag === ref);
    if (!image) throw new Error("Release image missing from ledger");
    return imageRef(versions, image.repository, image.tag);
  }
  try {
    const assets = operatorOnly
      ? [versions.operator]
      : [versions.operator, versions.certManager, versions.plugin];
    for (const asset of assets) {
      const bytes = await download(asset.url);
      if (hash(bytes) !== asset.sha256) throw new Error("Manifest checksum mismatch for " + asset.version);
      const objects = parseAllDocuments(bytes.toString())
        .map((doc) => doc.toJS())
        .filter(Boolean);
      if (asset === versions.plugin) {
        const config = objects.find((o) => o.kind === "Secret" && o.data?.SIDECAR_IMAGE);
        const sidecar = Buffer.from(config.data.SIDECAR_IMAGE, "base64").toString().trim();
        config.data.SIDECAR_IMAGE = Buffer.from(pinned(sidecar)).toString("base64");
      }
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
        for (const c of dep.spec.template.spec.containers) {
          c.image = pinned(c.image);
          for (const env of c.env ?? []) {
            if (env.name === "OPERATOR_IMAGE_NAME") env.value = pinned(env.value);
          }
          const solver = "--acme-http01-solver-image=";
          c.args = c.args?.map((arg: string) =>
            arg.startsWith(solver) ? solver + pinned(arg.slice(solver.length)) : arg,
          );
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
exclusive(install).catch(fail);
