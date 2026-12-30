import { createHash, randomBytes } from "node:crypto";
import { readFileSync, realpathSync, renameSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const repoRoot = realpathSync(resolve(dirname(fileURLToPath(import.meta.url)), "..", ".."));
const h6Root = join(repoRoot, "tmp", "peer-tls-lab", "h6");
const digestPattern = /^sha256:[0-9a-f]{64}$/;

function sha256(value) {
  return createHash("sha256").update(value).digest("hex");
}

function requiredEnv(name) {
  const value = process.env[name];
  if (typeof value !== "string" || value.trim() === "") throw new Error(`${name} is required`);
  return value.trim();
}

function inspectEntries(value, path) {
  const entries = Array.isArray(value) ? value : [value];
  if (entries.length === 0 || entries.some((entry) => entry === null || typeof entry !== "object")) {
    throw new Error(`invalid docker inspect artifact ${path}`);
  }
  return entries;
}

function verifyLabels(entry, expected, path) {
  const labels = entry?.Config?.Labels ?? {};
  if (labels["org.opencontainers.image.revision"] !== expected.sourceSha ||
      labels["org.opendb.h6.probe-source-sha256"] !== expected.probeSourceSha256 ||
      labels["org.opendb.h6.toolchain-image-id"] !== expected.toolchainImageId) {
    throw new Error(`probe labels do not match source/toolchain in ${path}`);
  }
}

function main() {
  const sourceSha = requiredEnv("H6_SOURCE_SHA");
  const toolchainImageId = requiredEnv("H6_TOOLCHAIN_IMAGE_ID");
  const probeImage = requiredEnv("H6_PROBE_IMAGE");
  if (!/^[0-9a-f]{40}$/.test(sourceSha) || !digestPattern.test(toolchainImageId) ||
      !/@sha256:[0-9a-f]{64}$/.test(probeImage)) {
    throw new Error("source SHA, toolchain image ID or distributed probe digest is malformed");
  }
  const receiptPath = join(h6Root, "probe-build-receipt.json");
  const previous = JSON.parse(readFileSync(receiptPath, "utf8"));
  const probeSourceSha256 = sha256(readFileSync(join(repoRoot, "tools", "peer-tls-lab", "h6-clock-probe.c")));
  const localImageId = readFileSync(join(h6Root, "probe-image-id"), "utf8").trim();
  if (previous.schema !== 1 ||
      !["local-build-distributed-digest-required", "distributed-receipt-verified"].includes(previous.status) ||
      previous.sourceSha !== sourceSha || previous.probeSourceSha256 !== probeSourceSha256 ||
      previous.toolchainImageId !== toolchainImageId || previous.localImageId !== localImageId ||
      !digestPattern.test(localImageId)) {
    throw new Error("local probe receipt does not match the clean source, C source, toolchain and local image ID");
  }
  const expected = { sourceSha, probeSourceSha256, toolchainImageId };
  const localInspectPath = join(h6Root, "probe-image-inspect.json");
  const distributedInspectPath = join(h6Root, "probe-distributed-inspect.json");
  const localInspectBytes = readFileSync(localInspectPath);
  const distributedInspectBytes = readFileSync(distributedInspectPath);
  const localEntry = inspectEntries(JSON.parse(localInspectBytes.toString("utf8")), localInspectPath)
    .find((entry) => entry?.Id === localImageId);
  if (localEntry === undefined) throw new Error("local inspect does not contain the receipt image ID");
  verifyLabels(localEntry, expected, localInspectPath);
  const distributedEntry = inspectEntries(JSON.parse(distributedInspectBytes.toString("utf8")), distributedInspectPath)
    .find((entry) => (entry?.RepoDigests ?? []).includes(probeImage));
  if (distributedEntry === undefined || distributedEntry.Id !== localImageId) {
    throw new Error("distributed inspect does not bind the exact RepoDigest to the local image ID");
  }
  verifyLabels(distributedEntry, expected, distributedInspectPath);
  const receipt = {
    schema: 1,
    status: "distributed-receipt-verified",
    sourceSha,
    probeSourceSha256,
    toolchainImageId,
    localImageId,
    probeImage,
    localInspectSha256: sha256(localInspectBytes),
    distributedInspectSha256: sha256(distributedInspectBytes)
  };
  const temporary = join(h6Root, `.${randomBytes(8).toString("hex")}.tmp`);
  writeFileSync(temporary, `${JSON.stringify(receipt, null, 2)}\n`, { mode: 0o600, flag: "wx" });
  renameSync(temporary, receiptPath);
  process.stdout.write(`H6 probe receipt finalized for ${probeImage}; runtime evidence is still not a pass\n`);
}

main();
