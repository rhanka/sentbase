import { randomBytes } from "node:crypto";
import { readFileSync, realpathSync, renameSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

import { verifyReceipt } from "../image-receipt.mjs";

const repoRoot = realpathSync(resolve(dirname(fileURLToPath(import.meta.url)), "..", ".."));
const sourceDirectory = join(repoRoot, "tmp", "ci");
const trustDirectory = join(repoRoot, "tmp", "peer-tls-lab", "h6");

function requiredEnv(name) {
  const value = process.env[name];
  if (typeof value !== "string" || value.trim() === "") throw new Error(`${name} is required`);
  return value.trim();
}

function readJson(path) {
  return JSON.parse(readFileSync(path, "utf8"));
}

function publishJson(name, value) {
  const temporary = join(trustDirectory, `.${randomBytes(8).toString("hex")}.tmp`);
  writeFileSync(temporary, `${JSON.stringify(value, null, 2)}\n`, { mode: 0o600, flag: "wx" });
  renameSync(temporary, join(trustDirectory, name));
}

function main() {
  if (realpathSync(trustDirectory) !== trustDirectory) {
    throw new Error("H6 image trust root must be its canonical non-symlink directory");
  }
  const context = {
    repo: requiredEnv("GITHUB_REPOSITORY"),
    sha: requiredEnv("GITHUB_SHA"),
    sourceSha: requiredEnv("SOURCE_SHA"),
    workflow: requiredEnv("GITHUB_WORKFLOW"),
    runId: requiredEnv("GITHUB_RUN_ID"),
    attempt: requiredEnv("GITHUB_RUN_ATTEMPT")
  };
  const needs = JSON.parse(requiredEnv("CI_NEEDS"));
  const imageId = requiredEnv("H6_IMAGE_ID");
  const receipt = readJson(join(sourceDirectory, "image-receipt.json"));
  const metadata = readJson(join(sourceDirectory, "image-metadata.json"));
  const integration = readJson(join(sourceDirectory, "image-integration.json"));
  const admission = readJson(join(sourceDirectory, "admission-status.json"));
  const verificationDay = new Date().toISOString().slice(0, 10);
  verifyReceipt(receipt, context, needs, metadata, imageId, integration, admission, verificationDay);
  publishJson("image-receipt.json", receipt);
  publishJson("image-metadata.json", metadata);
  publishJson("image-integration.json", integration);
  publishJson("admission-status.json", admission);
  publishJson("image-verification-context.json", { schema: 1, context, needs, imageId });
  process.stdout.write(`H6 image verification bundle published for ${receipt.imageDigest}; runtime evidence is still not a pass\n`);
}

main();
