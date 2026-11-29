import { randomUUID } from "node:crypto";
import { access, chmod, link, mkdir, readFile, rm, stat, writeFile } from "node:fs/promises";
import { homedir } from "node:os";
import { dirname, join, delimiter } from "node:path";
import { download, hash, name, root, run, server, type Asset } from "./common.js";

export async function install(asset: Asset) {
  if (process.platform !== "linux" || process.arch !== "x64") throw new Error("k3d pin requires linux/amd64");
  const target = join(homedir(), ".local/bin/k3d");
  for (const file of new Set([
    ...(process.env.PATH ?? "")
      .split(delimiter)
      .filter(Boolean)
      .map((p) => join(p, "k3d")),
    target,
  ])) {
    try {
      await access(file);
    } catch (e) {
      if ((e as NodeJS.ErrnoException).code === "ENOENT") continue;
      throw e;
    }
    if (hash(await readFile(file)) !== asset.sha256)
      throw new Error("Installed k3d differs from release checksum");
    return file;
  }
  const bytes = await download(asset.url);
  if (hash(bytes) !== asset.sha256) throw new Error("k3d download checksum mismatch");
  await mkdir(dirname(target), { recursive: true });
  const temp = target + "." + randomUUID();
  await writeFile(temp, bytes, { flag: "wx", mode: 0o600 });
  try {
    await chmod(temp, 0o755);
    await link(temp, target);
  } finally {
    await rm(temp);
  }
  return target;
}

export function createArgs(image: string, runtimeLabel: string) {
  return [
    "cluster",
    "create",
    name,
    "--servers",
    "1",
    "--agents",
    "2",
    "--image",
    image,
    "--no-lb",
    "--k3s-arg",
    "--disable=traefik,local-storage,servicelb@server:0",
    "--volume",
    join(root, "tools/cnpg-lab/audit.yaml") + ":/etc/cnpg-lab-audit.yaml:ro@server:0",
    "--k3s-arg",
    "--kube-apiserver-arg=audit-policy-file=/etc/cnpg-lab-audit.yaml@server:0",
    "--k3s-arg",
    "--kube-apiserver-arg=audit-log-path=/var/lib/rancher/k3s/server/logs/cnpg-lab-audit.json@server:0",
    "--api-port",
    new URL(server).host,
    "--runtime-label",
    runtimeLabel + "@all",
    "--kubeconfig-update-default=false",
    "--kubeconfig-switch-context=false",
    "--wait",
    "--timeout",
    "4m",
  ];
}

// This single pathname is used solely for the conductor's checksum/mtime assertion.
export async function defaultConfigStamp() {
  const path = join(homedir(), ".kube/config");
  try {
    const { mtimeNs } = await stat(path, { bigint: true });
    const sha256 = (await run("sha256sum", ["--", path])).split(" ")[0]!;
    if (!/^[a-f0-9]{64}$/.test(sha256)) throw new Error("Invalid default kubeconfig checksum");
    return { mtimeNs: mtimeNs.toString(), sha256 };
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return null;
    throw error;
  }
}

export async function withDefaultConfigStamp<T>(
  action: () => Promise<T>,
  stamp = defaultConfigStamp,
): Promise<T> {
  const before = await stamp();
  try {
    return await action();
  } finally {
    const after = await stamp();
    if (JSON.stringify(before) !== JSON.stringify(after)) throw new Error("Default kubeconfig changed");
    console.log("Default kubeconfig unchanged", after);
  }
}
