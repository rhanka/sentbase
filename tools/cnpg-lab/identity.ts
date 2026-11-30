import { readFile, rm } from "node:fs/promises";
import { join } from "node:path";
import { atomic, bootstrap, config, context, dir, name, pins, run, server } from "./common.js";

export const state = join(dir, "cluster-id");
export const runLabel = "sentbase.cnpg-lab.id";
type Docker = (...args: string[]) => Promise<string>;
export const docker: Docker = (...args) => run("docker", args);
const nodeNames = ["server-0", "agent-0", "agent-1"].map((suffix) => context + "-" + suffix);
const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
export async function savedId(): Promise<string | undefined> {
  try {
    const id = (await readFile(state, "utf8")).trim();
    if (!uuid.test(id)) throw new Error("Invalid lab run ID");
    return id;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
    throw error;
  }
}
interface Container {
  Id: string;
  Name: string;
  Config: { Labels: Record<string, string>; Image: string };
  State: { Running: boolean };
  NetworkSettings: {
    Networks: Record<string, unknown>;
    Ports: Record<string, { HostIp: string; HostPort: string }[] | null>;
  };
}
export async function members(exec: Docker) {
  const ids = new Set<string>();
  for (const filter of ["label=k3d.cluster=" + name, "name=^/" + context + "-"]) {
    const list = await exec("ps", "-aq", "--no-trunc", "--filter", filter);
    for (const id of list.split(/\s+/).filter(Boolean)) ids.add(id);
  }
  if (!ids.size) return [];
  const fields =
    '{"Id":{{json .Id}},"Name":{{json .Name}},"State":{"Running":{{json .State.Running}}},"Config":{"Labels":{{json .Config.Labels}},"Image":{{json .Config.Image}}},' +
    '"NetworkSettings":{"Networks":{{json .NetworkSettings.Networks}},"Ports":{{json .NetworkSettings.Ports}}}}';
  return (await exec("inspect", "--format", fields, ...ids))
    .split("\n")
    .map((line) => JSON.parse(line) as Container);
}
export function validateMembers(containers: Container[], id: string | undefined, helper: string) {
  let runId = id;
  for (const c of containers) {
    const labels = c.Config.Labels,
      container = c.Name.replace(/^\//, "");
    const stamped = labels?.[runLabel];
    if (labels?.["k3d.cluster"] !== name) throw new Error("Foreign cluster label on " + container);
    if (container === context + "-tools") {
      const networks = Object.keys(c.NetworkSettings.Networks ?? {});
      const detached = !c.State.Running && networks.length === 0;
      if (c.Config.Image !== helper || (!detached && (networks.length !== 1 || networks[0] !== context)))
        throw new Error("Unexpected k3d tools container identity");
      if (!stamped) continue; // k3d does not pass node runtime labels to its helper.
    } else if (!nodeNames.includes(container)) throw new Error("Unexpected lab container " + container);
    if (!stamped || !uuid.test(stamped) || (runId && stamped !== runId))
      throw new Error("Docker lab run identity mismatch");
    runId = stamped;
  }
  return runId;
}
export async function helperImage() {
  const helper = (await pins()).images.find((i) => i.repository === "ghcr.io/k3d-io/k3d-tools");
  if (!helper) throw new Error("Missing k3d tools image");
  return helper.repository + "@" + helper.digest;
}
export async function liveIdentity() {
  const id = await savedId(),
    containers = await members(docker);
  if (!id) throw new Error("Missing lab run ID");
  validateMembers(containers, id, await helperImage());
  if (!nodeNames.every((n) => containers.some((c) => c.Name === "/" + n)))
    throw new Error("Missing lab nodes");
  const ports = containers.find((c) => c.Name === "/" + nodeNames[0])!.NetworkSettings.Ports["6443/tcp"];
  if (ports?.length !== 1 || ports[0]!.HostIp !== "127.0.0.1" || ports[0]!.HostPort !== new URL(server).port)
    throw new Error("Lab API port binding mismatch");
}
export async function prepareNodeLocalDir(
  node: string,
  path: string,
  options: { clean?: boolean; exec?: Docker; getSavedId?: () => Promise<string | undefined> } = {},
) {
  const exec = options.exec ?? docker;
  const id = await (options.getSavedId ?? savedId)();
  if (!id || !nodeNames.includes(node)) throw new Error("Invalid lab storage node " + node);
  if (!/^\/(?:var\/lib|run)\/cnpg-lab\/[a-z0-9-]+$/.test(path))
    throw new Error("Invalid lab node-local path " + path);
  const label = (
    await exec("inspect", "--format", `{{index .Config.Labels "${runLabel}"}}`, node)
  ).trim();
  if (label !== id) throw new Error("Storage node ownership mismatch for " + node);
  if (options.clean ?? true) await exec("exec", node, "rm", "-rf", path);
  await exec("exec", node, "mkdir", "-p", path);
  await exec("exec", node, "chown", "26:26", path);
}
export interface RemoveLabOptions {
  sleep?: (ms: number) => Promise<void>;
  resetKubeconfig?: () => Promise<void>;
  readKubeconfig?: () => Promise<string | undefined>;
  readSavedId?: () => Promise<string | undefined>;
}
export async function removeLabResources(
  exec: Docker,
  id: string | undefined,
  helper: string,
  options: RemoveLabOptions = {},
) {
  const wait = options.sleep ?? ((ms: number) => new Promise((r) => setTimeout(r, ms)));
  const containers = await members(exec);
  const runId = validateMembers(containers, id, helper);
  const ordered = [...containers].sort(
    (a, b) => Number(a.Name === "/" + nodeNames[0]) - Number(b.Name === "/" + nodeNames[0]),
  );
  for (const c of ordered) {
    if (c.State.Running) {
      try {
        await exec("stop", "-t", "15", c.Id);
      } catch {
        // Proceed to forced removal below if stop races container exit.
      }
    }
  }
  // Remove immutable inspected IDs. Docker reusing a name cannot redirect this removal.
  for (const c of ordered) {
    for (let attempt = 0; attempt < 5; attempt++) {
      try {
        await exec("rm", "-f", "-v", c.Id);
        break;
      } catch (error) {
        const remaining = await members(exec);
        if (!remaining.some((m) => m.Id === c.Id)) break;
        if (attempt === 4) {
          throw new Error(
            "Lab teardown failed: could not remove container " +
              c.Name.replace(/^\//, "") +
              " after 5 attempts (" +
              (error instanceof Error ? error.message : String(error)) +
              ")",
          );
        }
        await wait(2000 * (attempt + 1));
      }
    }
  }
  if ((await members(exec)).length) throw new Error("Lab teardown failed: lab containers remain");
  for (const [kind, expected] of [
    ["network", context],
    ["volume", context + "-images"],
  ] as const) {
    const listed = await exec(kind, "ls", "--format", "{{.Name}}", "--filter", "name=" + expected);
    if (!listed.split("\n").includes(expected)) continue;
    const [asset] = JSON.parse(await exec(kind, "inspect", expected));
    const labels = asset.Labels ?? {};
    if (
      asset.Name !== expected ||
      (labels["k3d.cluster"] !== name && labels.app !== "k3d") ||
      (labels["k3d.cluster"] && labels["k3d.cluster"] !== name) ||
      (labels[runLabel] && labels[runLabel] !== runId) ||
      Object.keys(asset.Containers ?? {}).length
    )
      throw new Error("Unexpected lab " + kind + " identity or surviving endpoints");
    await exec(kind, "rm", kind === "network" ? asset.Id : expected);
    const remaining = await exec(kind, "ls", "--format", "{{.Name}}", "--filter", "name=" + expected);
    if (remaining.split("\n").includes(expected))
      throw new Error("Lab teardown failed: lab " + kind + " " + expected + " remains");
  }
  const shouldManageState =
    exec === docker ||
    options.resetKubeconfig !== undefined ||
    options.readKubeconfig !== undefined ||
    options.readSavedId !== undefined;
  if (shouldManageState) {
    const reset =
      options.resetKubeconfig ??
      (async () => {
        await atomic(config, bootstrap);
        await rm(state, { force: true });
      });
    await reset();
    const rawConfig = await (
      options.readKubeconfig ??
      (async () => {
        try {
          return await readFile(config, "utf8");
        } catch (e) {
          if ((e as NodeJS.ErrnoException).code === "ENOENT") return undefined;
          throw e;
        }
      })
    )();
    if (rawConfig !== undefined && rawConfig.trim() !== bootstrap)
      throw new Error("Lab teardown failed: active lab kubeconfig context remains");
    const remainingId = await (options.readSavedId ?? savedId)();
    if (remainingId !== undefined) throw new Error("Lab teardown failed: lab cluster-id state remains");
  }
}
