import { randomUUID } from "node:crypto";
import { readFile, rm } from "node:fs/promises";
import { createArgs, defaultConfigStamp, install } from "./k3d.js";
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
  name,
  pins,
  preflight,
  run,
  server,
  MissingImage,
} from "./common.js";
import { bootstrap, bootstrapGuard, explicitTarget, readGuard, validateConfig } from "./guard.js";

const state = join(dir, "cluster-id");
const label = "opendb.cnpg-lab.id";
const docker = (...args: string[]) => run("docker", args);

async function nodes() {
  const out = await docker(
    "ps",
    "-a",
    "--filter",
    "label=k3d.cluster=" + name,
    "--format",
    '{{.Names}} {{.Label "opendb.cnpg-lab.id"}}',
  );
  return out ? out.split("\n") : [];
}
async function identity(helperImage: string) {
  const id = (await readFile(state, "utf8")).trim();
  const members = await nodes();
  const helperName = context + "-tools";
  // k3d creates its helper separately from the server/agent runtime-label filter.
  const found = members.filter((member) => member.split(" ")[0] !== helperName).sort();
  if (found.length !== members.length) {
    const image = await docker("inspect", "--format", "{{.Config.Image}}", helperName);
    const networks = JSON.parse(
      await docker("inspect", "--format", "{{json .NetworkSettings.Networks}}", helperName),
    );
    if (image !== helperImage || Object.keys(networks).length !== 1 || !networks[context]) {
      throw new Error("Unexpected k3d tools container identity");
    }
  }
  const expected = ["server-0", "agent-0", "agent-1"].map((s) => context + "-" + s + " " + id).sort();
  if (!/^[a-f0-9-]{36}$/.test(id) || JSON.stringify(found) !== JSON.stringify(expected))
    throw new Error("Docker lab node identity mismatch");
  const ports = JSON.parse(
    await docker(
      "inspect",
      "--format",
      '{{json (index .NetworkSettings.Ports "6443/tcp")}}',
      context + "-server-0",
    ),
  );
  if (ports?.length !== 1 || ports[0].HostIp !== "127.0.0.1" || ports[0].HostPort !== new URL(server).port)
    throw new Error("Lab API port binding mismatch");
}
async function main() {
  const [action, ...args] = process.argv.slice(2);
  const target = explicitTarget(args);
  if (!["up", "down", "status"].includes(action ?? "")) throw new Error("Expected up, down or status");
  const versions = await pins();
  if (action === "up") {
    await bootstrapGuard(target);
    await preflight();
  } else {
    await readGuard(target);
  }
  if (action !== "up" && !(await nodes()).length) {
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
    await readGuard(target);
    await identity(helperImage);
    return run("kubectl", [
      ...target,
      cmd[0] === "wait" ? "--request-timeout=200s" : "--request-timeout=30s",
      ...cmd,
    ]);
  }
  if (action === "up") {
    if ((await nodes()).length) throw new Error("Named cluster already exists");
    const help = await k3d("cluster", "create", "--help");
    for (const flag of ["--kubeconfig-update-default", "--kubeconfig-switch-context"]) {
      if (!help.includes(flag)) throw new Error("Missing k3d create flag " + flag);
    }
    const operator = await download(versions.operator.url);
    if (hash(operator) !== versions.operator.sha256) throw new Error("Operator manifest checksum mismatch");
    await atomic(join(dir, "operator.yaml"), operator);
    const k3s = versions.images.find((i) => i.repository === "docker.io/rancher/k3s")!;
    if (
      !/^v1\.34\.\d+-k3s\d+$/.test(k3s.tag) ||
      [k3s, helper].some((i) => i.admission !== "standard-python-free")
    )
      throw new Error("Expected inventoried lab runtime and stable K3s 1.34");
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
    const before = await defaultConfigStamp();
    try {
      await k3d(...createArgs(ref(k3s), label + "=" + id));
    } finally {
      const after = await defaultConfigStamp();
      if (JSON.stringify(before) !== JSON.stringify(after)) throw new Error("Default kubeconfig changed");
      console.log("Default kubeconfig unchanged", after);
    }
    await identity(helperImage);
    const raw = await k3d("kubeconfig", "get", name);
    validateConfig(raw);
    await atomic(config, raw);
    const expected = ["server-0", "agent-0", "agent-1"].map((role) => "node/" + context + "-" + role);
    for (const node of expected) await kubectl("wait", "--for=create", node, "--timeout=180s");
    console.log(await kubectl("wait", "--for=condition=Ready", ...expected, "--timeout=180s"));
    console.log(await kubectl("get", "nodes", "-o", "wide"));
  } else if (action === "down") {
    await identity(helperImage);
    await k3d("cluster", "delete", name);
    // k3d can return while a node container is still exiting: wait, then remove only
    // containers that carry this lab's k3d.cluster label.
    for (let i = 0; i < 30 && (await nodes()).length; i++) await new Promise((r) => setTimeout(r, 2000));
    for (const member of await nodes()) {
      const container = member.split(" ")[0] ?? "";
      if (!container.startsWith(context + "-")) throw new Error("Unexpected container " + container);
      await docker("rm", "-f", container);
    }
    if ((await nodes()).length) throw new Error("Lab containers remain");
    await rm(state);
    await atomic(config, bootstrap);
    console.log("Removed cluster", name);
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
exclusive(main).catch(fail);
