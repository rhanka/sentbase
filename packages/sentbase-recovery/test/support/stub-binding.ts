import { createHash } from "node:crypto";
import { mkdtempSync, readFileSync, realpathSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { bindingFor, type BinaryBinding } from "../../src/binding.js";

/**
 * A binding over a real stub executable, for the suites whose fake `execFile` never executes anything.
 *
 * Since lot 9 (BRANCH.md "Review round 1") an `S3Client` cannot exist without a binding and a non-`docker`
 * transport cannot either, so a suite that only wants to check argv rendering and bucket bookkeeping still has
 * to name a file with a matching digest. `/bin/true` is a file the machine already has, readable, executable
 * and stable for the length of a test run; hashing it costs one read and keeps the fixture accurate about what
 * the runner would accept. Tests that assert on the spawned path use `stubPath`/`stubSha256` directly.
 */
/** The resolved stub: `bindingFor` reports the realpath, so the fakes must key on the realpath too. */
export const stubPath = realpathSync("/bin/true");
export const stubSha256 = createHash("sha256").update(readFileSync(stubPath)).digest("hex");

/** The binding of the stub, in lab mode: no immutability precondition applies to a test fixture. */
export function stubBinding(name = "s5cmd"): BinaryBinding {
  return bindingFor({ name, path: stubPath, sha256: stubSha256, platform: "linux/amd64", mode: "lab" });
}

/** A writable stub, for the rare suite that must mutate the bytes it binds. */
export function writableStubBinding(name = "s5cmd"): BinaryBinding {
  const dir = mkdtempSync(join(tmpdir(), "sentbase-stub-"));
  const path = join(dir, name);
  writeFileSync(path, Buffer.from("#!/bin/sh\nexit 0\n", "utf8"), { mode: 0o755 });
  const sha256 = createHash("sha256").update(readFileSync(path)).digest("hex");
  return bindingFor({ name, path, sha256, platform: "linux/amd64", mode: "lab" });
}
