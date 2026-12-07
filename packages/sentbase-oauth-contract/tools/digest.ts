// Recomputes fixtures/v1/DIGEST from vectors.json and policy.json through the package's own
// JCS implementation, so the recorded digest and the runtime check cannot drift.
import { createHash } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { canonicalize } from "../src/support/jcs.ts";

const fixtures = fileURLToPath(new URL("../fixtures/v1/", import.meta.url));
const read = (name) => JSON.parse(readFileSync(join(fixtures, name), "utf8"));
const digest = createHash("sha256")
  .update(canonicalize(read("vectors.json")))
  .update(canonicalize(read("policy.json")))
  .digest("hex");
if (process.argv[2] === "--check") {
  const recorded = readFileSync(join(fixtures, "DIGEST"), "utf8").trim();
  if (recorded !== digest) {
    console.error(`fixtures/v1 DIGEST mismatch: recorded ${recorded}, computed ${digest}`);
    process.exit(1);
  }
  console.log(`fixtures/v1 DIGEST ${digest}`);
} else {
  writeFileSync(join(fixtures, "DIGEST"), digest + "\n");
  console.log(`fixtures/v1 DIGEST ${digest}`);
}
