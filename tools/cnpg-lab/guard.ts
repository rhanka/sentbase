import { readFile, realpath, lstat, writeFile } from "node:fs/promises";
import { resolve } from "node:path";
import { parse } from "yaml";
import { guardKubectlCommand } from "@sentropic/opendb-cloudnative/platform";
import { config, context, hash, prepare, run, server } from "./common.js";
import { liveIdentity } from "./identity.js";

export async function runLabKubectl(target: string[], cmd: string[]) {
  guardKubectlCommand(cmd);
  await readGuard(target);
  await liveIdentity();
  return run("kubectl", [...target, ...cmd]);
}

export function explicitTarget(args: string[]) {
  if (
    args.length !== 4 ||
    args[0] !== "--kubeconfig" ||
    !args[1] ||
    resolve(args[1]) !== config ||
    args[2] !== "--context" ||
    args[3] !== context
  )
    throw new Error("Explicit lab --kubeconfig and --context required");
  return ["--kubeconfig", config, "--context", context];
}
export function validateConfig(raw: string) {
  let c;
  try {
    c = parse(raw);
  } catch {
    throw new Error("Invalid lab kubeconfig YAML");
  }
  if (
    c?.kind !== "Config" ||
    c.apiVersion !== "v1" ||
    c["current-context"] !== context ||
    c.contexts?.length !== 1 ||
    c.clusters?.length !== 1 ||
    c.users?.length !== 1
  )
    throw new Error("Expected single lab context");
  const selected = c.contexts[0],
    cluster = c.clusters[0],
    user = c.users[0];
  if (
    selected?.name !== context ||
    cluster?.name !== context ||
    selected.context?.cluster !== context ||
    !user?.name ||
    selected.context?.user !== user.name
  )
    throw new Error("Wrong lab identity");
  // Exact numeric loopback and fixed port. Reject proxy, external files, exec auth and TLS overrides.
  if (
    cluster.cluster?.server !== server ||
    Object.keys(cluster.cluster).some((k) => !["server", "certificate-authority-data"].includes(k)) ||
    !user.user ||
    Object.keys(user.user).some((k) => !["client-certificate-data", "client-key-data"].includes(k))
  ) {
    throw new Error("Expected the lab loopback API and self-contained kubeconfig");
  }
  return hash(cluster.cluster.server);
}
export async function readGuard(args: string[]) {
  explicitTarget(args);
  const info = await lstat(config);
  if (!info.isFile() || info.nlink !== 1 || info.size > 128 * 1024 || (await realpath(config)) !== config)
    throw new Error("Unsafe lab kubeconfig path");
  const fingerprint = validateConfig(await readFile(config, "utf8"));
  console.log("Lab kubeconfig server URL SHA-256", fingerprint);
  return fingerprint;
}
export const bootstrap = JSON.stringify({
  apiVersion: "v1",
  kind: "Config",
  "current-context": context,
  clusters: [{ name: context, cluster: { server } }],
  contexts: [{ name: context, context: { cluster: context, user: context } }],
  users: [{ name: context, user: {} }],
});

export async function bootstrapGuard(args: string[]) {
  explicitTarget(args);
  await prepare();
  try {
    await writeFile(config, bootstrap, { flag: "wx", mode: 0o600 });
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code !== "EEXIST") throw e;
  }
  return readGuard(args);
}
