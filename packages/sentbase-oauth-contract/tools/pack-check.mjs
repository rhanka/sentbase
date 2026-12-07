// Verifies `npm pack` of @sentropic/sentbase-oauth-contract (§8 `pack-oauth-contract`):
// - tarball contains no test/, no test-pg/, no .ts source files (except .d.ts), no dependencies
// - tarball includes dist/ and fixtures/v1/{vectors.json,policy.json,DIGEST}
// - installs cleanly in an empty consumer directory and imports ./ports, ./conformance, ./receipt
// - recomputes fixtures/v1/DIGEST through the installed package's own JCS

import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const pkgDir = fileURLToPath(new URL("..", import.meta.url));
const repoRoot = resolve(pkgDir, "../..");
const scratchBase = process.env.TMPDIR || join(repoRoot, "tmp/ci");
mkdirSync(scratchBase, { recursive: true });
const workDir = mkdtempSync(join(scratchBase, "l03-pack-"));

function run(cmd, args, cwd) {
  return execFileSync(cmd, args, {
    cwd,
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
    env: { ...process.env, TMPDIR: workDir },
  });
}

try {
  const packed = run("npm", ["pack", "--pack-destination", workDir], pkgDir).trim().split(/\r?\n/).pop();
  if (!packed || !packed.endsWith(".tgz")) throw new Error("npm pack did not produce a tarball: " + packed);
  const tarball = join(workDir, packed);

  const entries = run("tar", ["-tzf", tarball], workDir)
    .trim()
    .split(/\r?\n/)
    .filter(Boolean);

  for (const entry of entries) {
    if (/^package\/test(\/|$)/.test(entry)) throw new Error("tarball contains test/: " + entry);
    if (/^package\/test-pg(\/|$)/.test(entry)) throw new Error("tarball contains test-pg/: " + entry);
    if (/\.ts$/.test(entry) && !/\.d\.ts$/.test(entry)) throw new Error("tarball contains .ts source: " + entry);
  }
  for (const required of [
    "package/package.json",
    "package/dist/ports/index.js",
    "package/dist/conformance/index.js",
    "package/dist/receipt/index.js",
    "package/fixtures/v1/vectors.json",
    "package/fixtures/v1/policy.json",
    "package/fixtures/v1/DIGEST",
  ]) {
    if (!entries.includes(required)) throw new Error("tarball missing required file: " + required);
  }

  const consumer = join(workDir, "consumer");
  mkdirSync(consumer, { recursive: true });
  writeFileSync(
    join(consumer, "package.json"),
    JSON.stringify({ name: "l03-pack-consumer", private: true, type: "module" }, null, 2) + "\n",
  );
  run("npm", ["install", "--no-audit", "--no-fund", "--offline", tarball], consumer);

  const installedRoot = join(consumer, "node_modules/@sentropic/sentbase-oauth-contract");
  const installedPkg = JSON.parse(readFileSync(join(installedRoot, "package.json"), "utf8"));
  if (installedPkg.license !== "MIT") throw new Error("unexpected license: " + installedPkg.license);
  for (const field of ["dependencies", "peerDependencies", "optionalDependencies", "devDependencies"]) {
    if (installedPkg[field] !== undefined) throw new Error(`packed package.json must not declare ${field}`);
  }
  const topLevelDeps = readdirSync(join(consumer, "node_modules")).filter((name) => name !== ".package-lock.json" && name !== "@sentropic");
  if (topLevelDeps.length > 0) throw new Error("unexpected transitive dependencies installed: " + topLevelDeps.join(", "));

  // Import all three exports and recompute fixtures/v1/DIGEST in the empty consumer.
  const probeScript = join(consumer, "verify.mjs");
  writeFileSync(
    probeScript,
    `
import * as ports from "@sentropic/sentbase-oauth-contract/ports";
import * as conformance from "@sentropic/sentbase-oauth-contract/conformance";
import * as receipt from "@sentropic/sentbase-oauth-contract/receipt";
import { canonicalize } from "./node_modules/@sentropic/sentbase-oauth-contract/dist/support/jcs.js";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

for (const fn of ["runOAuthStoreConformanceV1", "instrumentSql", "instrumentKek", "verifyRestoredCopyRecoveryV1"]) {
  if (typeof conformance[fn] !== "function") throw new Error("missing conformance export: " + fn);
}
for (const fn of ["buildReceipt", "verifyReceiptV1", "verifyReceiptPairV1"]) {
  if (typeof receipt[fn] !== "function") throw new Error("missing receipt export: " + fn);
}
void ports;

const fixturesDir = fileURLToPath(new URL("./node_modules/@sentropic/sentbase-oauth-contract/fixtures/v1/", import.meta.url));
const vectors = JSON.parse(readFileSync(fixturesDir + "vectors.json", "utf8"));
const policy = JSON.parse(readFileSync(fixturesDir + "policy.json", "utf8"));
const recorded = readFileSync(fixturesDir + "DIGEST", "utf8").trim();
const computed = createHash("sha256").update(canonicalize(vectors)).update(canonicalize(policy)).digest("hex");
if (computed !== recorded) throw new Error("DIGEST mismatch: " + recorded + " vs " + computed);
console.log("pack-oauth-contract: OK (digest=" + computed + ")");
`,
  );

  const out = run("node", [probeScript], consumer).trim();
  console.log(out);
} finally {
  if (existsSync(workDir)) rmSync(workDir, { recursive: true, force: true });
}
