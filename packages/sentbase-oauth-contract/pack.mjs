// npm includes the on-disk manifest in the tarball. Keep the workspace byte-for-byte
// restorable even if npm is interrupted between prepack and postpack.
import { copyFile, readFile, rename, writeFile } from "node:fs/promises";
import { constants } from "node:fs";
const manifest = new URL("./package.json", import.meta.url);
const original = new URL("./dist/.workspace-package", import.meta.url);
if (process.argv[2] === "restore") {
  await rename(original, manifest);
} else {
  const pkg = JSON.parse(await readFile(manifest, "utf8"));
  await copyFile(manifest, original, constants.COPYFILE_EXCL);
  for (const entry of Object.values(pkg.exports)) {
    entry.types = entry.types.default;
    delete entry["@sentropic/source"];
  }
  // The published package contains its build output and can be repacked as-is.
  delete pkg.scripts;
  pkg.files = ["dist", "fixtures", "!dist/.workspace-package"];
  const next = new URL("./dist/.pack-package", import.meta.url);
  await writeFile(next, JSON.stringify(pkg, null, 2) + "\n");
  await rename(next, manifest);
}
