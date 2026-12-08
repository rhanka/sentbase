// Dependency-free runtime schema validators for the admission register (DESIGN-LOT-0.2.r2 §5.3).
// Every check fails closed: missing fields, wrong types, unknown enums, or mismatched digests are
// returned as explicit schema errors for the gate to report as drift (exit 2).

import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { HEX64, ROOT, listDir, readJson } from "./common.js";
import { SCANNER_VERSION } from "./image-inventory.js";
import { utcDay, type Decision } from "./verdicts.js";

const DECISION_ID = /^EX-\d{8}-\d{2}$/;
const DECISION_FILE = /^EX-\d{8}-\d{2}\.json$/;
const TRACK_EVENT = /^[A-Za-z0-9._:-]+$/;
const COVERABLE_CLASSES: ReadonlySet<string> = new Set([
  "closure-unverified",
  "copyleft",
  "licence-unknown",
  "licence-not-allowed",
  "network-copyleft",
  "python-present",
  "source-available",
]);

export const VALID_SCOPES: ReadonlySet<string> = new Set([
  "release",
  "operator-only",
  "toolchain",
  "lab-only",
  "reference-blocked",
  "candidate",
]);

const PACKAGE_ORIGINS: ReadonlySet<string> = new Set(["dpkg", "apk", "spdx"]);
const LICENCE_SOURCES: ReadonlySet<string> = new Set(["apk-L", "dep5", "prose", "spdx", "none"]);
const SHA256_DIGEST = /^sha256:[a-f0-9]{64}$/;
const PYTHON_KEYS = ["interpreters", "libraries", "packages", "markers", "shebangs"] as const;

function isRecord(value: unknown): value is Record<string, unknown> {
  return Boolean(value) && typeof value === "object" && !Array.isArray(value);
}

function isStringArray(value: unknown): value is string[] {
  return Array.isArray(value) && value.every((item) => typeof item === "string");
}

function isStringMap(value: unknown): value is Record<string, string> {
  return isRecord(value) && Object.values(value).every((item) => typeof item === "string");
}

export function assertValidScope(scope: string, context: string): void {
  if (!VALID_SCOPES.has(scope)) {
    throw new Error(`unknown admission scope "${scope}" in ${context}`);
  }
}

export function validatePolicy(raw: unknown): string[] {
  if (!isRecord(raw)) return ["policy:not-object"];
  const errors: string[] = [];
  for (const key of [
    "allow",
    "firstPartyAllow",
    "copyleftFamilies",
    "networkCopyleftFamilies",
    "sourceAvailableFamilies",
    "releaseSurface",
  ] as const) {
    if (!isStringArray(raw[key])) errors.push(`policy:${key}`);
  }
  if (!isStringArray(raw.gatedScopes) || raw.gatedScopes.some((scope) => !VALID_SCOPES.has(scope))) {
    errors.push("policy:gatedScopes");
  }
  if (!Array.isArray(raw.allowedNodeMajors) || raw.allowedNodeMajors.some((n) => typeof n !== "number" || !Number.isInteger(n) || n <= 0)) {
    errors.push("policy:allowedNodeMajors");
  }
  if (!isStringMap(raw.dep5Aliases)) errors.push("policy:dep5Aliases");
  if (!isStringMap(raw.commonLicenceFamilies)) errors.push("policy:commonLicenceFamilies");
  if (!Array.isArray(raw.operands)) {
    errors.push("policy:operands");
  } else {
    for (const [idx, op] of raw.operands.entries()) {
      if (
        !isRecord(op) ||
        typeof op.repository !== "string" ||
        !isStringArray(op.admittedTagPatterns) ||
        !isStringArray(op.forbiddenTagPatterns) ||
        !isStringArray(op.requiredBinaries) ||
        typeof op.serverBinary !== "string" ||
        !isStringArray(op.inventoryBinaries)
      ) {
        errors.push(`policy:operands[${idx}]`);
      }
    }
  }
  if (typeof raw.exceptionMaxDays !== "number" || raw.exceptionMaxDays <= 0) errors.push("policy:exceptionMaxDays");
  if (typeof raw.exceptionWarnDays !== "number" || raw.exceptionWarnDays < 0) errors.push("policy:exceptionWarnDays");
  return errors;
}

export function validateComponents(raw: unknown): string[] {
  if (!Array.isArray(raw)) return ["components:not-array"];
  const errors: string[] = [];
  for (const [idx, item] of raw.entries()) {
    if (!isRecord(item)) {
      errors.push(`components[${idx}]:not-object`);
      continue;
    }
    if (typeof item.id !== "string" || item.id.trim() === "") errors.push(`components[${idx}]:id`);
    if (typeof item.kind !== "string" || item.kind.trim() === "") errors.push(`components[${idx}]:kind`);
    if (typeof item.scope !== "string" || !VALID_SCOPES.has(item.scope)) errors.push(`components[${idx}]:scope`);
    if (!isStringArray(item.referencePatterns)) {
      errors.push(`components[${idx}]:referencePatterns`);
    } else {
      for (const pattern of item.referencePatterns) {
        try {
          new RegExp(pattern);
        } catch {
          errors.push(`components[${idx}]:invalid-regex`);
        }
      }
    }
  }
  return errors;
}

export function validateSbom(raw: unknown, expectedGenerator?: "npm" | "cargo"): string[] {
  if (!isRecord(raw)) return ["sbom:not-object"];
  const errors: string[] = [];
  if (raw.bomFormat !== "CycloneDX") errors.push("sbom:bomFormat");
  if (raw.specVersion !== "1.6") errors.push("sbom:specVersion");
  const metadata = raw.metadata;
  if (!isRecord(metadata) || !Array.isArray(metadata.properties)) {
    errors.push("sbom:metadata.properties");
  } else if (expectedGenerator) {
    const gen = (metadata.properties as unknown[]).find(
      (p) => isRecord(p) && p.name === "sentbase:generator" && p.value === expectedGenerator,
    );
    if (!gen) errors.push(`sbom:generator(${expectedGenerator})`);
  }
  if (!Array.isArray(raw.components)) {
    errors.push("sbom:components");
  } else {
    for (const [idx, comp] of raw.components.entries()) {
      if (!isRecord(comp) || typeof comp.name !== "string" || typeof comp.purl !== "string" || typeof comp.version !== "string") {
        errors.push(`sbom:components[${idx}]`);
        continue;
      }
      if (Array.isArray(comp.properties)) {
        const scopeProp = (comp.properties as unknown[]).find((p) => isRecord(p) && p.name === "sentbase:scope") as
          | { value?: unknown }
          | undefined;
        if (scopeProp && (typeof scopeProp.value !== "string" || !VALID_SCOPES.has(scopeProp.value))) {
          errors.push(`sbom:components[${idx}]:scope`);
        }
      }
    }
  }
  return errors;
}

export function validateImageEvidence(hex: string, raw: unknown): string[] {
  const errors: string[] = [];
  if (!HEX64.test(hex)) errors.push("filename");
  if (!isRecord(raw)) return [...errors, "not-object"];
  if (raw.pinnedDigest !== `sha256:${hex}`) errors.push("pinnedDigest");
  if (raw.platform !== "linux/amd64") errors.push("platform");
  if (!isRecord(raw.scanner) || raw.scanner.version !== SCANNER_VERSION) errors.push("scanner.version");

  if (!isRecord(raw.config)) {
    errors.push("config");
  } else {
    if (!isStringArray(raw.config.diffIds) || raw.config.diffIds.some((id) => !SHA256_DIGEST.test(id))) {
      errors.push("config.diffIds");
    }
    if (!isStringMap(raw.config.labels)) errors.push("config.labels");
    if (!isStringMap(raw.config.env)) errors.push("config.env");
  }

  if (!isRecord(raw.python)) {
    errors.push("python");
  } else {
    for (const key of PYTHON_KEYS) {
      if (!isStringArray(raw.python[key])) errors.push(`python.${key}`);
    }
  }

  if (!isStringArray(raw.unpackagedExecutables)) errors.push("unpackagedExecutables");

  if (!Array.isArray(raw.packages)) {
    errors.push("packages");
  } else {
    for (const [idx, pkg] of raw.packages.entries()) {
      if (
        !isRecord(pkg) ||
        typeof pkg.origin !== "string" ||
        !PACKAGE_ORIGINS.has(pkg.origin) ||
        typeof pkg.name !== "string" ||
        typeof pkg.version !== "string" ||
        typeof pkg.licenceSource !== "string" ||
        !LICENCE_SOURCES.has(pkg.licenceSource) ||
        !isStringArray(pkg.licences) ||
        !isStringArray(pkg.families)
      ) {
        errors.push(`packages[${idx}]`);
      }
    }
  }

  if (!isRecord(raw.binaries)) {
    errors.push("binaries");
  } else {
    for (const [path, fact] of Object.entries(raw.binaries)) {
      if (fact === undefined) continue;
      if (
        !isRecord(fact) ||
        fact.type !== "file" ||
        typeof fact.resolved !== "string" ||
        typeof fact.mode !== "string" ||
        typeof fact.size !== "number" ||
        fact.size < 0 ||
        typeof fact.sha256 !== "string"
      ) {
        errors.push(`binaries[${path}]`);
      }
    }
  }

  if (
    !isRecord(raw.upstreamSbom) ||
    typeof raw.upstreamSbom.present !== "boolean" ||
    typeof raw.upstreamSbom.packageCount !== "number" ||
    raw.upstreamSbom.packageCount < 0 ||
    typeof raw.upstreamSbom.applicationPackageCount !== "number" ||
    raw.upstreamSbom.applicationPackageCount < 0
  ) {
    errors.push("upstreamSbom");
  }

  if (raw.oversizedEntries === undefined) {
    errors.push("oversizedEntries");
  } else if (!Array.isArray(raw.oversizedEntries)) {
    errors.push("oversizedEntries");
  } else {
    for (const [idx, item] of raw.oversizedEntries.entries()) {
      if (
        !isRecord(item) ||
        typeof item.path !== "string" ||
        item.path.length === 0 ||
        typeof item.size !== "number" ||
        !Number.isInteger(item.size) ||
        item.size < 0 ||
        typeof item.limit !== "number" ||
        !Number.isInteger(item.limit) ||
        item.limit <= 0
      ) {
        errors.push(`oversizedEntries[${idx}]`);
      }
    }
  }
  if (raw.truncated !== undefined && typeof raw.truncated !== "boolean") {
    errors.push("truncated");
  }

  return errors;
}

export function validateArtifactEvidence(hex: string, raw: unknown): string[] {
  const errors: string[] = [];
  if (!HEX64.test(hex)) errors.push("filename");
  if (!isRecord(raw)) return [...errors, "not-object"];
  if (raw.sha256 !== hex) errors.push("sha256");
  if (raw.kind !== "k8s-manifest" && raw.kind !== "binary") errors.push("kind");
  if (!isStringArray(raw.urls)) errors.push("urls");
  if (typeof raw.byteLength !== "number" || raw.byteLength < 0) errors.push("byteLength");
  if (!isStringArray(raw.referencedImages)) errors.push("referencedImages");
  if (!isRecord(raw.scanner) || raw.scanner.version !== SCANNER_VERSION) errors.push("scanner.version");
  return errors;
}

/** Loads all verbatim Track event ids from `.track/events.jsonl` (empty set when absent). */
export function loadTrackEventIds(root = ROOT): Set<string> {
  const path = join(root, ".track/events.jsonl");
  const ids = new Set<string>();
  if (!existsSync(path)) return ids;
  for (const line of readFileSync(path, "utf8").split(/\r?\n/)) {
    const trimmed = line.trim();
    if (!trimmed) continue;
    try {
      const parsed = JSON.parse(trimmed) as { id?: unknown };
      if (typeof parsed.id === "string" && parsed.id.length > 0) ids.add(parsed.id);
    } catch {
      // Ignore malformed lines; fail-closed membership check will simply not match them.
    }
  }
  return ids;
}

/** Full shape and Track-event validation for one decision; empty when valid. */
export function validateDecision(
  raw: unknown,
  options: { trackEvents?: ReadonlySet<string> | null } = {},
): string[] {
  if (!isRecord(raw)) return ["object"];
  const problems: string[] = [];
  if (typeof raw.id !== "string" || !DECISION_ID.test(raw.id)) problems.push("id");
  for (const field of ["decidedBy", "via", "verbatim"] as const) {
    if (typeof raw[field] !== "string" || (raw[field] as string).trim() === "") problems.push(field);
  }
  if (typeof raw.trackEvent !== "string" || !TRACK_EVENT.test(raw.trackEvent)) {
    problems.push("trackEvent");
  } else if (options.trackEvents && !options.trackEvents.has(raw.trackEvent)) {
    problems.push("trackEvent");
  }
  for (const [field, kind] of [
    ["decidedAt", "instant"],
    ["expires", "date"],
  ] as const) {
    if (typeof raw[field] !== "string") {
      problems.push(field);
      continue;
    }
    try {
      utcDay(raw[field] as string, kind);
    } catch {
      problems.push(field);
    }
  }
  if (raw.restrictScope !== null && (typeof raw.restrictScope !== "string" || !VALID_SCOPES.has(raw.restrictScope))) {
    problems.push("restrictScope");
  }
  if (!Array.isArray(raw.subjects)) {
    problems.push("subjects");
  } else {
    for (const item of raw.subjects) {
      if (
        !isRecord(item) ||
        typeof item.ref !== "string" ||
        item.ref.trim() === "" ||
        typeof item.digest !== "string" ||
        item.digest.trim() === "" ||
        typeof item.reasonsSha256 !== "string" ||
        !HEX64.test(item.reasonsSha256)
      ) {
        problems.push("subjects");
        break;
      }
    }
  }
  if (
    !Array.isArray(raw.covers) ||
    raw.covers.length === 0 ||
    raw.covers.some((cls) => typeof cls !== "string" || !COVERABLE_CLASSES.has(cls))
  ) {
    problems.push("covers");
  }
  return problems;
}

/**
 * Shared decision loader used by both `loadRegister` (`verdicts.ts`) and `runCheck` (`check.ts`).
 * Records filenames, validates full schema + verbatim Track membership, and returns invalid files
 * as data rather than throwing.
 */
export function loadDecisions(root = ROOT): {
  entries: unknown[];
  valid: Decision[];
  trackEvents: Set<string>;
} {
  const trackEvents = loadTrackEventIds(root);
  const decisionsDir = join(root, "admission/decisions");
  const entries: unknown[] = [];
  const valid: Decision[] = [];
  if (!existsSync(decisionsDir)) return { entries, valid, trackEvents };
  for (const file of listDir(decisionsDir)) {
    if (!DECISION_FILE.test(file)) {
      entries.push({ __invalid: file });
      continue;
    }
    let parsed: unknown;
    try {
      parsed = readJson(join(decisionsDir, file));
    } catch {
      entries.push({ __invalid: file });
      continue;
    }
    if (!isRecord(parsed)) {
      entries.push({ __invalid: file });
      continue;
    }
    entries.push({ ...parsed, __filename: file });
    if (file === `${String(parsed.id ?? "")}.json` && validateDecision(parsed, { trackEvents }).length === 0) {
      valid.push(parsed as unknown as Decision);
    }
  }
  return { entries, valid, trackEvents };
}
