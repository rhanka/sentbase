import { readFile } from "node:fs/promises";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import {
  atomic,
  childEnv,
  dir,
  disk,
  exclusive,
  fail,
  config,
  context,
  pins,
  preflight,
  run,
  type ImagePin,
} from "./common.js";
import { pullForInventory } from "./pull.js";
import { bootstrapGuard } from "./guard.js";
import { scanTar } from "./tar.js";

export async function scan(ref: string) {
  const docker = (...args: string[]) => run("docker", args);
  const id = await docker(
    "create",
    "--pull=never",
    "--network",
    "none",
    "--platform",
    "linux/amd64",
    ref,
    "/__inventory_only",
  );
  try {
    const child = spawn("docker", ["export", id], {
      env: childEnv,
      stdio: ["ignore", "pipe", "ignore"],
      timeout: 1_200_000,
    });
    const exit = once(child, "close");
    try {
      const [files, [code]] = await Promise.all([scanTar(child.stdout), exit]);
      if (code !== 0) throw new Error("Docker export failed");
      return files;
    } finally {
      child.kill();
      await exit;
    }
  } finally {
    await docker("rm", "-v", id);
  }
}
type Row = ImagePin & Awaited<ReturnType<typeof scan>>;
function table(rows: Row[]) {
  const yn = (v: string[]) => (v.length ? "yes" : "no");
  return (
    [
      "| Image | linux/amd64 digest | Python interpreter | libpython | Barman | barman-cloud | wal-g | pg_basebackup | Shell | Uncompressed file bytes | Packages |",
      "|---|---|---|---|---|---|---|---|---|---:|---:|",
      ...rows
        .map((r) =>
          [
            r.repository + ":" + r.tag,
            r.digest,
            r.python.join(", ") || "no",
            yn(r.libpython),
            yn(r.barman),
            yn(r.barmanCloud),
            yn(r.walG),
            yn(r.pgBasebackup),
            r.shell.join(", ") || "no",
            r.fileBytes,
            r.databases.length ? r.packages.length : "no database",
          ].join(" | "),
        )
        .map((line) => "| " + line + " |"),
    ].join("\n") + "\n"
  );
}
async function inventory() {
  const args = process.argv.slice(2);
  if (args.some((a) => a !== "--keep" && a !== "--resume"))
    throw new Error("Usage: inventory [--keep] [--resume]");
  const serverUrlSha256 = await bootstrapGuard(["--kubeconfig", config, "--context", context]);
  let before = await disk();
  await preflight();
  const { images } = await pins();
  const scanned = new Map<string, Row>();
  if (args.includes("--resume")) {
    const saved = JSON.parse(await readFile(join(dir, "inventory.json"), "utf8"));
    if (saved.serverUrlSha256 !== serverUrlSha256 || !Array.isArray(saved.images))
      throw new Error("Invalid inventory checkpoint");
    if (!args.includes("--keep")) {
      for (const row of saved.images as Row[]) scanned.set(row.digest, row);
    }
    before = saved.before;
  }
  function orderedRows() {
    return images.flatMap((pin) => {
      const row = scanned.get(pin.digest);
      return row ? [{ ...row, ...pin }] : [];
    });
  }
  async function checkpoint() {
    const rows = orderedRows();
    const data = {
      serverUrlSha256,
      before,
      after: await disk(),
      complete: rows.length === images.length,
      expected: images.length,
      images: rows,
    };
    await atomic(join(dir, "inventory.json"), JSON.stringify(data, null, 2) + "\n");
    await atomic(join(dir, "inventory.md"), table(rows));
  }
  await checkpoint();
  for (const pin of images) {
    if (scanned.has(pin.digest)) continue;
    console.log(pin.repository + ":" + pin.tag, pin.digest);
    const row = await pullForInventory(pin, scan, args.includes("--keep"));
    scanned.set(pin.digest, { ...row, ...pin });
    await checkpoint();
  }
  console.log(table(orderedRows()));
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href)
  exclusive(inventory).catch(fail);
