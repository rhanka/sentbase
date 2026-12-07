import { mkdir, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import {
  binDir,
  docker,
  network,
  pins,
  primary,
  primaryVolume,
  restore,
  restoreVolume,
  s3Offsite,
  s3Second,
  hash,
} from "./common.js";

/**
 * Disposable lab entry points of design §9. In stage A, `up` refuses fail-closed (deferred to stage B:
 * no lab start, no R1/R2 receipts); `down` removes any leftover containers, network, and volumes.
 */

async function exists(name: string): Promise<boolean> {
  try {
    await docker(["container", "inspect", name], 30_000);
    return true;
  } catch {
    return false;
  }
}

async function networkExists(name: string): Promise<boolean> {
  try {
    await docker(["network", "inspect", name], 30_000);
    return true;
  } catch {
    return false;
  }
}

/**
 * `lab-recovery-pin`: the s5cmd release is fetched once and verified against its recorded SHA-256, then
 * unpacked on the host. No image is added for this: the tarball is extracted with the host's own `tar`.
 */
export async function downloadS5cmd(): Promise<string> {
  const recorded = await pins();
  const target = join(binDir, "s5cmd");
  await mkdir(binDir, { recursive: true, mode: 0o700 });
  const archive = join(binDir, `s5cmd-${recorded.s5cmd.version}.tar.gz`);
  const response = await fetch(recorded.s5cmd.url, { signal: AbortSignal.timeout(180_000) });
  if (!response.ok) throw new Error(`s5cmd download failed: HTTP ${response.status}`);
  const bytes = Buffer.from(await response.arrayBuffer());
  if (hash(bytes) !== recorded.s5cmd.sha256) {
    throw new Error(`s5cmd archive does not match the recorded SHA-256 for ${recorded.s5cmd.version}`);
  }
  await writeFile(archive, bytes, { mode: 0o600 });
  await extract(archive, binDir);
  const stat = await import("node:fs/promises").then((fs) => fs.stat(target));
  if (stat.size < 1_000_000) throw new Error("s5cmd binary is implausibly small after extraction");
  return target;
}

async function extract(archive: string, into: string): Promise<void> {
  const { execFile } = await import("node:child_process");
  const { promisify } = await import("node:util");
  await promisify(execFile)("tar", ["-xzf", archive, "-C", into], { timeout: 120_000 });
}

export async function up(): Promise<void> {
  throw new Error(
    "lab-recovery-up is deferred to stage B (stage A is the library and CLI increment only; no lab start, no R1/R2 receipts)",
  );
}

export async function down(): Promise<void> {
  for (const name of [primary, restore, s3Offsite, s3Second]) {
    if (await exists(name)) await docker(["rm", "-f", "-v", name], 120_000);
  }
  if (await networkExists(network)) await docker(["network", "rm", network], 60_000);
  for (const volume of [primaryVolume, restoreVolume]) {
    try {
      await docker(["volume", "rm", "-f", volume], 60_000);
    } catch {
      // A volume already removed is the desired end state.
    }
  }
  console.log("recovery lab is down");
}

// Only dispatch when this file is the entry point: `pin.ts` and the scenario tools import `downloadS5cmd`
// from here, and an import must never run a command, report usage, or set an exit code.
const entry = process.argv[1] === undefined ? null : resolve(process.argv[1]);
if (entry !== null && entry === fileURLToPath(import.meta.url)) {
  const command = process.argv[2];
  if (command === "up") await up();
  else if (command === "down") await down();
  else {
    console.error("usage: lab.ts <up|down>");
    process.exitCode = 64;
  }
}
