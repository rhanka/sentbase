import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { chmod, mkdir, readFile, realpath, rename, rm, statfs, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

export const root = fileURLToPath(new URL("../../", import.meta.url));
export const dir = join(root, "tmp/cnpg-lab");
export const config = join(dir, "kubeconfig");
export const name = "sentbase-cnpg-lab";
export const context = "k3d-" + name;
// Target Kubernetes minor for the lab; matches the production cluster (poc-ca 1.36.6, 2026-11-29).
export const k3sMinor = "1.36";
export const k3sTag = new RegExp("^v" + k3sMinor.replace(".", "\\.") + "\\.\\d+-k3s\\d+$");
export const server = "https://127.0.0.1:16443";
export const bootstrap = JSON.stringify({
  apiVersion: "v1",
  kind: "Config",
  "current-context": context,
  clusters: [{ name: context, cluster: { server } }],
  contexts: [{ name: context, context: { cluster: context, user: context } }],
  users: [{ name: context, user: {} }],
});
export const digestRE = /^sha256:[a-f0-9]{64}$/;
export const hash = (bytes: string | Buffer) => createHash("sha256").update(bytes).digest("hex");
export const versionsFile = join(root, "tools/cnpg-lab/versions.json");
export interface ImagePin {
  repository: string;
  tag: string;
  digest: string;
  admission: "standard-python-free" | "d4-admitted-python" | "not-admitted";
  scope?: "lab-only";
}
export interface Asset {
  version: string;
  url: string;
  sha256: string;
}
export interface Pins {
  platform: "linux/amd64";
  operator: Asset;
  plugin: Asset;
  k3d: Asset;
  certManager: Asset;
  legacy: { k3s: ImagePin };
  kubernetesSupport: { status: string; source: string };
  images: ImagePin[];
}
export function validatePins(p: Pins) {
  if (
    p.platform !== "linux/amd64" ||
    !p.images.length ||
    !p.images.every(
      (i) =>
        digestRE.test(i.digest) &&
        i.tag &&
        /^(ghcr\.io|docker\.io|quay\.io)\/[a-z0-9/-]+$/.test(i.repository) &&
        ["standard-python-free", "d4-admitted-python", "not-admitted"].includes(i.admission),
    )
  ) {
    throw new Error("Incomplete linux/amd64 image pin");
  }
  for (const asset of [p.operator, p.plugin, p.k3d, p.certManager]) {
    if (!/^https:\/\/github\.com\//.test(asset.url) || !/^[0-9a-f]{64}$/.test(asset.sha256))
      throw new Error("Invalid release asset");
  }
  return p;
}
export async function pins(): Promise<Pins> {
  return validatePins(JSON.parse(await readFile(versionsFile, "utf8")));
}
export function guardDisk(bytes: number, filesystem = "/var/lib/docker") {
  if (!Number.isSafeInteger(bytes) || bytes < 50_000_000_000)
    throw new Error("Refusing to start: " + filesystem + " requires 50 GB free, measured " + bytes + " bytes");
}
export function guardFilesystems(space: { docker: number; workspace: number }) {
  guardDisk(space.docker);
  guardDisk(space.workspace, "workspace");
}
export async function disk() {
  const free = async (path: string) => {
    const s = await statfs(path);
    return s.bavail * s.bsize;
  };
  return { docker: await free("/var/lib/docker"), workspace: await free(root) };
}
export async function preflight() {
  const space = await disk();
  console.log("Free bytes", space);
  guardFilesystems(space);
}
export async function prepare() {
  const tmp = join(root, "tmp");
  for (const path of [tmp, dir]) {
    await mkdir(path, { recursive: true, mode: 0o700 });
    if ((await realpath(path)) !== path) throw new Error("Refusing redirected lab directory");
  }
  await chmod(dir, 0o700);
}
export async function atomic(path: string, data: string | Buffer) {
  const tmp = path + "." + process.pid;
  await writeFile(tmp, data, { flag: "wx", mode: 0o600 });
  try {
    await rename(tmp, path);
  } finally {
    await rm(tmp, { force: true });
  }
}
export async function exclusiveLock(name: string, action: () => Promise<void>, message = "Another CNPG lab operation is running") {
  if (!/^sentbase-cnpg-[a-z0-9-]{1,64}$/.test(name)) throw Error("Invalid lab lock name");
  // Linux releases an abstract Unix socket even if the owning process is killed.
  const lock = createServer((socket) => socket.destroy());
  await new Promise<void>((resolve, reject) => {
    lock.once("error", (e) =>
      reject(
        (e as NodeJS.ErrnoException).code === "EADDRINUSE"
          ? new Error(message)
          : e,
      ),
    );
    lock.listen("\0" + name, resolve);
  });
  try {
    await action();
  } finally {
    await new Promise<void>((resolve) => lock.close(() => resolve()));
  }
}
export async function exclusive(action: () => Promise<void>) {
  await prepare();
  // Every checkout uses the same lock because they target the same local Docker daemon.
  await exclusiveLock(name, action);
}
export const childEnv = {
  PATH: process.env.PATH,
  HOME: dir,
  KUBECONFIG: config,
  DOCKER_HOST: "unix:///var/run/docker.sock",
};
export class MissingImage extends Error {}
function redactArgs(binary: string, args: readonly string[]): string {
  const kept: string[] = [];
  const isShell = /(?:^|\/)(?:ba|da|z)?sh$/.test(binary);
  for (let i = 0; i < args.length && kept.length < 6; i++) {
    const a = args[i]!;
    if (/^--(?:kubeconfig|token|password|username)$/.test(a) || (isShell && a === "-c")) {
      i++;
      continue;
    }
    if (/^--(?:kubeconfig|token|password|username)=/.test(a)) continue;
    kept.push(a);
  }
  return redactLabOutput(kept.join(" "));
}
function classifyChildFailure(
  binary: string,
  args: readonly string[],
  e: unknown,
  classifyError?: (stderr: string) => Error | undefined,
): Error {
  // Child errors can include credentials (especially kubeconfig get).
  const err = e as NodeJS.ErrnoException & { stderr?: string; killed?: boolean };
  const classified = typeof err.code === "number" && !err.killed ? classifyError?.(err.stderr ?? "") : undefined;
  if (classified) return classified;
  if (
    binary === "docker" &&
    args[0] === "image" &&
    args[1] === "inspect" &&
    /No such image|No such object/i.test(err.stderr ?? "")
  ) {
    return new MissingImage("Image is absent from the local daemon");
  }
  const flag = err.stderr?.match(/unknown flag: (--(?:kubeconfig|context))\b/);
  if (flag)
    return new Error("k3d rejected required target flag " + flag[1] + ". Cluster operation refused.");
  // Opt-in diagnosis (CNPG_LAB_DEBUG=1): show the subcommand and the first stderr line, with token-like
  // values, long base64 runs and credential assignments redacted. Never enabled by default.
  const detail =
    process.env.CNPG_LAB_DEBUG === "1"
      ? " [" +
        redactArgs(binary, args) +
        "] " +
        redactLabOutput((err.stderr ?? "").split("\n").find((l) => l.trim()) ?? "")
      : "";
  return new Error(
    binary.split("/").pop() + " " + args[0] + " failed (" + (e as NodeJS.ErrnoException).code + ")" + detail,
  );
}
async function execChild(
  binary: string,
  args: string[],
  env: Record<string, string | undefined>,
  classifyError?: (stderr: string) => Error | undefined,
  timeoutMs?: number,
) {
  try {
    const r = await promisify(execFile)(binary, args, {
      env,
      timeout: timeoutMs ?? (binary === "docker" && args[0] === "pull" ? 1_200_000 : 600_000),
      maxBuffer: 8_000_000,
    });
    return r.stdout.trim();
  } catch (e) {
    throw classifyChildFailure(binary, args, e, classifyError);
  }
}
export async function run(binary: string, args: string[], overrides: { K3D_IMAGE_TOOLS?: string; KUBECONFIG?: string } = {},
  classifyError?: (stderr: string) => Error | undefined, timeoutMs?: number) {
  return execChild(binary, args, { ...childEnv, ...overrides }, classifyError, timeoutMs);
}
// Boundary for tenant subprocesses: no lab HOME, no admin kubeconfig and no Docker socket
// leak into the environment. Only explicitly passed credentials survive.
export async function runScoped(binary: string, args: string[], overrides: { KUBECONFIG?: string } = {},
  classifyError?: (stderr: string) => Error | undefined, timeoutMs?: number) {
  return execChild(binary, args, { PATH: process.env.PATH, HOME: process.env.HOME ?? "", ...overrides }, classifyError, timeoutMs);
}
export async function download(url: string) {
  const r = await fetch(url, { signal: AbortSignal.timeout(120_000) });
  if (!r.ok) throw new Error("Download failed: " + new URL(url).pathname + " HTTP " + r.status);
  return Buffer.from(await r.arrayBuffer());
}
export function fail(e: unknown) {
  console.error(e instanceof Error ? e.message : "Lab operation failed");
  process.exitCode = 1;
}
export function redactLabOutput(line: string) {
  return line
    .replace(/([a-z][a-z0-9+.-]*:\/\/[^/\s:@]+:)[^@\s/]+@/gi, "$1<redacted>@")
    .replace(/(authorization["'=:\s]+(?:bearer|basic|aws4-hmac-sha256)\s+)[^\r\n"',}]+/gi, "$1<redacted>")
    .replace(/<((?:[a-z0-9_.-]*?(?:token|password|secret|key|credential|access))[a-z0-9_.-]*)>[^<]+<\//gi, "<$1><redacted></")
    .replace(/\b([a-z0-9_.-]*?(?:token|password|secret|key|credential|authorization)[a-z0-9_.-]*)(["'=:\s]+)[^\s"',;>}]+/gi, "$1$2<redacted>")
    .replace(/[A-Za-z0-9+/_-]{32,}={0,2}/g, "<redacted>")
    .replace(/\b[0-9a-f]{24,}\b/gi, "<redacted>")
    .slice(0, 400);
}
