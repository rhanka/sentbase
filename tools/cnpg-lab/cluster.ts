import { randomUUID } from "node:crypto";
import { rm } from "node:fs/promises";
import { createArgs, withDefaultConfigStamp, install } from "./k3d.js";
import { pathToFileURL } from "node:url";
import { docker, liveIdentity, members, removeLabResources, runLabel, savedId, state } from "./identity.js";
import { join } from "node:path";
import {
  atomic,
  config,
  context,
  dir,
  download,
  exclusive,
  fail,
  hash,
  k3sMinor,
  k3sTag,
  name,
  pins,
  preflight,
  run,
  MissingImage,
} from "./common.js";
import {
  bootstrap,
  bootstrapGuard,
  explicitTarget,
  readGuard,
  runLabKubectl,
  validateConfig,
} from "./guard.js";

async function main() {
  const [action, ...args] = process.argv.slice(2);
  const target = explicitTarget(args);
  if (!["up", "down", "status"].includes(action ?? "")) throw new Error("Expected up, down or status");
  const versions = await pins();
  if (action === "down") {
    const helper = versions.images.find((i) => i.repository === "ghcr.io/k3d-io/k3d-tools");
    if (!helper) throw new Error("Missing k3d tools image");
    await withDefaultConfigStamp(async () => {
      await bootstrapGuard(target);
      await removeLabResources(docker, await savedId(), helper.repository + "@" + helper.digest);
      await atomic(config, bootstrap);
      await rm(state, { force: true });
    });
    console.log("Removed cluster", name);
    return;
  }
  if (action === "up") {
    await bootstrapGuard(target);
    await preflight();
  } else {
    await readGuard(target);
  }
  if (action !== "up" && !(await members(docker)).length) {
    console.log("No Docker node containers for", name);
    return;
  }
  const binary = await install(versions.k3d);
  const helper = versions.images.find((i) => i.repository === "ghcr.io/k3d-io/k3d-tools");
  if (!helper) throw new Error("Missing k3d tools image");
  const helperImage = helper.repository + "@" + helper.digest;
  async function k3d(...cmd: string[]) {
    await readGuard(target);
    return run(binary, cmd, { K3D_IMAGE_TOOLS: helperImage });
  }
  async function kubectl(...cmd: string[]) {
    return runLabKubectl(target, [
      cmd[0] === "wait" ? "--request-timeout=200s" : "--request-timeout=30s",
      ...cmd,
    ]);
  }
  if (action === "up") {
    if ((await members(docker)).length) throw new Error("Named cluster already exists");
    const help = await k3d("cluster", "create", "--help");
    for (const flag of ["--kubeconfig-update-default", "--kubeconfig-switch-context"]) {
      if (!help.includes(flag)) throw new Error("Missing k3d create flag " + flag);
    }
    const operator = await download(versions.operator.url);
    if (hash(operator) !== versions.operator.sha256) throw new Error("Operator manifest checksum mismatch");
    await atomic(join(dir, "operator.yaml"), operator);
    const k3s = versions.images.find((i) => i.repository === "docker.io/rancher/k3s")!;
    if (
      !k3sTag.test(k3s.tag) ||
      [k3s, helper].some((i) => i.admission !== "standard-python-free")
    )
      throw new Error("Expected inventoried lab runtime and stable K3s " + k3sMinor);
    const ref = (i: typeof k3s) => i.repository + "@" + i.digest;
    for (const image of [k3s, helper]) {
      await preflight();
      try {
        await docker("image", "inspect", "--format", "{{.Id}}", ref(image));
      } catch (error) {
        if (!(error instanceof MissingImage)) throw error;
        await docker("pull", "--platform", "linux/amd64", ref(image));
      }
    }
    const id = randomUUID();
    await atomic(state, id);
    await preflight();
    await withDefaultConfigStamp(() => k3d(...createArgs(ref(k3s), runLabel + "=" + id)));
    await liveIdentity();
    const raw = await k3d("kubeconfig", "get", name);
    validateConfig(raw);
    await atomic(config, raw);
    const expected = ["server-0", "agent-0", "agent-1"].map((role) => "node/" + context + "-" + role);
    for (const node of expected) await kubectl("wait", "--for=create", node, "--timeout=180s");
    console.log(await kubectl("wait", "--for=condition=Ready", ...expected, "--timeout=180s"));
    console.log(await kubectl("get", "nodes", "-o", "wide"));
  } else {
    console.log(await kubectl("get", "nodes", "-o", "wide"));
    const namespaces = (await kubectl("get", "namespaces", "-o", "jsonpath={.items[*].metadata.name}"))
      .split(/\s+/)
      .filter(Boolean);
    const counts = new Map<string, number>(namespaces.map((ns: string) => [ns, 0]));
    const list = await kubectl(
      "get",
      "pvc",
      "-A",
      "-o",
      "custom-columns=NS:.metadata.namespace",
      "--no-headers",
    );
    for (const ns of list.split(/\s+/).filter(Boolean)) counts.set(ns, (counts.get(ns) ?? 0) + 1);
    console.log("PVC count per namespace", Object.fromEntries(counts));
  }
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) exclusive(main).catch(fail);
