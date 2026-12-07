// Offline-capable register check (DESIGN-LOT-0.2.r2 §5.3).
// Exit codes: 0 ok, 1 policy failure, 2 register drift, 3 usage or environment error.
// Offline mode touches no network, no cargo and no docker; full mode only adds the SBOM recomputation.

import { existsSync, readFileSync, readdirSync } from "node:fs";
import { join, relative } from "node:path";
import { pathToFileURL } from "node:url";
import { ADMISSION, ROOT, listDir, readJson, sha256, stableJson, writeStable } from "./common.js";
import { allArtifactPins, type ArtifactPin } from "./pins.js";
import { cargoInputSha256, npmInputSha256, renderCargoSbom, renderNpmSbom } from "./sbom.js";
import { artifactEvidenceMatchesPin, buildRegisterSubjects, nearestCoveringDecision } from "./register.js";
import {
  validateArtifactEvidence,
  validateComponents,
  validateImageEvidence,
  validatePolicy,
  validateSbom,
} from "./schema.js";
import {
  decisionWarning,
  evaluateSubjects,
  utcDay,
  ledgerPins,
  renderReport,
  renderVerdicts,
  splitRef,
  todayUtcDay,
  type Decision,
  type Evidence,
  type Policy,
  type Row,
  type Subject,
} from "./verdicts.js";

const EXIT_OK = 0;
const EXIT_POLICY = 1;
const EXIT_DRIFT = 2;
const EXIT_USAGE = 3;

export interface Candidate {
  id: string;
  referencePatterns: string[];
}

export interface RuleContext {
  policy: Policy;
  /** Bare lower-case 64-hex digests of subjects in `release`, `operator-only`, or `toolchain`. */
  allowedDigests: ReadonlySet<string>;
  /** `repository:tag` and `repository@digest` references in `reference-blocked`, `lab-only`, or `candidate`. */
  nonAdmittedReferences: string[];
  candidates: Candidate[];
}

export interface CheckInput {
  policy: Policy;
  subjects: Subject[];
  verdictsText: string;
  reportText: string;
  evidence: Map<string, unknown>;
  artifacts: Map<string, unknown>;
  artifactPins?: ArtifactPin[];
  decisions: unknown[];
  nowDay: number;
  inputSha256: { npm: string; cargo: string };
  committedInputSha256: { npm: string; cargo: string };
  files: Map<string, string>;
  /** `repository:tag` values whose scope is `reference-blocked`. */
  referenceBlocked: string[];
  candidates: Candidate[];
  /** Whether the committed npm SBOM equals a fresh in-memory generation. */
  npmSbomFresh?: boolean;
  /** Schema or file-read drift findings collected before evaluation (always exit 2). */
  schemaDrift?: string[];
}

export interface CheckReport {
  exitCode: number;
  drift: string[];
  failures: string[];
  warnings: string[];
}

/**
 * Converts a minimal glob: `**` matches anything across segments, `*` inside one segment, and
 * `/**\/` also matches zero directories (`k8s/**\/*.yaml` covers `k8s/app.yaml`).
 */
function globToRegExp(pattern: string): RegExp {
  let source = "";
  let index = 0;
  while (index < pattern.length) {
    if (pattern.startsWith("/**/", index)) {
      source += "(?:/.*/|/)";
      index += 4;
      continue;
    }
    const char = pattern[index]!;
    if (char === "*" && pattern[index + 1] === "*") {
      source += ".*";
      index += 2;
      continue;
    }
    if (char === "*") source += "[^/]*";
    else source += char.replace(/[.+?^${}()|[\]\\]/g, "\\$&");
    index += 1;
  }
  return new RegExp(`^${source}$`);
}


export function surfaceMatcher(policy: Policy): (path: string) => boolean {
  const patterns = policy.releaseSurface.map(globToRegExp);
  return (path) => patterns.some((pattern) => pattern.test(path));
}

const DIGEST = /sha256:([a-fA-F0-9]{64})/gi;

/**
 * Rule RS (§5.3 rule 6, allowlist): no file of the release surface contains a `sha256:<64-hex>`
 * outside `allowedDigests` (`release`, `operator-only`, `toolchain`), a `repository:tag` or
 * `repository@digest` of a `reference-blocked`/`lab-only`/`candidate` subject (regardless of
 * verdict), or a match of any candidate's `referencePatterns`.
 */
export function ruleReasons(files: Map<string, string>, context: RuleContext): string[] {
  const inSurface = surfaceMatcher(context.policy);
  const allowed = new Set([...context.allowedDigests].map((hex) => hex.replace(/^sha256:/i, "").toLowerCase()));
  const reasons: string[] = [];
  for (const [path, content] of files) {
    if (!inSurface(path)) continue;
    if (path.endsWith("/")) continue; // a directory is not a file of the surface
    for (const match of content.matchAll(DIGEST)) {
      // Allowlist comparison on bare lower-case hex: any unknown or non-admitted digest fails.
      if (!allowed.has(match[1]!.toLowerCase())) {
        reasons.push(`referenced-non-admitted:${path}:${match[0].toLowerCase()}`);
      }
    }
    for (const reference of context.nonAdmittedReferences) {
      if (reference && content.includes(reference)) reasons.push(`referenced-non-admitted:${path}:${reference}`);
    }
    for (const candidate of context.candidates) {
      for (const pattern of candidate.referencePatterns) {
        if (new RegExp(pattern).test(content)) reasons.push(`referenced-non-admitted:${path}:${candidate.id}`);
      }
    }
  }
  return [...new Set(reasons)].sort();
}

function jsonEquals(left: unknown, right: unknown): boolean {
  return stableJson(left) === stableJson(right);
}

const DECISION_ID = /^EX-\d{8}-\d{2}$/;
const COVERABLE_CLASSES = new Set([
  "closure-unverified",
  "copyleft",
  "licence-unknown",
  "licence-not-allowed",
  "network-copyleft",
  "python-present",
  "source-available",
]);

/** Schema problems of one decision; empty when it is well formed. */
function decisionProblems(decision: unknown): string[] {
  if (!decision || typeof decision !== "object") return ["object"];
  const value = decision as Record<string, unknown>;
  const problems: string[] = [];
  if (typeof value.id !== "string" || !DECISION_ID.test(value.id)) problems.push("id");
  for (const field of ["decidedBy", "via", "verbatim", "trackEvent"] as const) {
    if (typeof value[field] !== "string" || (value[field] as string).trim() === "") problems.push(field);
  }
  for (const field of ["decidedAt", "expires"] as const) {
    try {
      utcDay(String(value[field]));
    } catch {
      problems.push(field);
    }
  }
  if (!Array.isArray(value.subjects)) problems.push("subjects");
  if (!Array.isArray(value.covers) || value.covers.some((cls) => !COVERABLE_CLASSES.has(String(cls)))) problems.push("covers");
  return problems;
}

/** Every rule of §5.3 over the in-memory register. Pure: the caller loads the files. */
export function checkRegister(input: CheckInput): CheckReport {
  const drift: string[] = [...(input.schemaDrift ?? [])];
  const failures: string[] = [];
  const warnings: string[] = [];

  for (const err of validatePolicy(input.policy)) drift.push(`invalid-schema:${err}`);

  // 1. Validate decisions before evaluating subjects so malformed files never throw.
  const validDecisions: Decision[] = [];
  for (const raw of input.decisions as (Record<string, unknown> & { __invalid?: string; __filename?: string })[]) {
    if (raw && typeof raw === "object" && raw.__invalid !== undefined) {
      drift.push(`invalid-decision:${raw.__invalid.replace(/\.json$/, "")}`);
      continue;
    }
    const problems = decisionProblems(raw);
    if (raw && typeof raw === "object" && typeof raw.__filename === "string" && raw.__filename !== `${String(raw.id ?? "")}.json`) {
      drift.push(`invalid-decision-filename:${raw.__filename}:${String(raw.id ?? "unknown")}`);
      continue;
    }
    if (problems.length > 0) {
      failures.push(`invalid-decision:${(raw as { id?: string })?.id ?? "unknown"}:${problems.join(",")}`);
      continue;
    }
    const decision = raw as unknown as Decision;
    validDecisions.push(decision);
    if (utcDay(decision.expires) > input.nowDay && decisionWarning(decision, input.nowDay, input.policy)) {
      warnings.push(`decision-expiring:${decision.id}:${decision.expires}`);
    }
  }

  // 4. verdicts.json and REPORT.md recomputed in memory and byte-compared.
  const rows = evaluateSubjects(input.subjects, input.policy, validDecisions, input.nowDay);
  const expectedVerdicts = renderVerdicts(input.policy, rows);
  if (!input.verdictsText) {
    drift.push("verdicts.json is missing");
  } else {
    try {
      if (!jsonEquals(JSON.parse(expectedVerdicts), JSON.parse(input.verdictsText))) {
        drift.push("verdicts.json is stale or hand-edited");
      }
    } catch {
      drift.push("verdicts.json is invalid JSON");
    }
  }
  const expectedReport = renderReport(rows);
  // The report is part of the register: absent is as wrong as stale, never silently exempt.
  if (input.reportText !== expectedReport) drift.push("REPORT.md is stale, hand-edited or missing");

  // 3. every pin has evidence, every evidence file has a pin (images and URL artifacts), and every
  // evidence file conforms to the evidence schema.
  const pinned = new Set<string>();
  const pinnedArtifacts = new Set<string>();
  const artifactPinByHex = new Map((input.artifactPins ?? []).map((pin) => [pin.sha256, pin]));
  for (const subject of input.subjects) {
    if (subject.kind === "image" && subject.digest !== null) {
      const hex = subject.digest.replace(/^sha256:/, "");
      pinned.add(hex);
      if (!input.evidence.has(hex)) drift.push(`no-evidence:${subject.ref}`);
    } else if (subject.kind === "artifact" && subject.digest !== null) {
      const hex = subject.digest.replace(/^sha256:/, "");
      pinnedArtifacts.add(hex);
      const art = input.artifacts.get(hex);
      if (!art) drift.push(`no-evidence:${subject.ref}`);
      else {
        const pin = artifactPinByHex.get(hex);
        if (pin && !artifactEvidenceMatchesPin(art, pin)) drift.push(`invalid-artifact-evidence:${hex}`);
      }
    }
  }
  for (const [hex, ev] of input.evidence.entries()) {
    if (!pinned.has(hex)) drift.push(`orphan-evidence:${hex}`);
    const problems = validateImageEvidence(hex, ev);
    if (problems.length > 0) drift.push(`invalid-evidence:${hex}:${problems.join(",")}`);
  }
  for (const [hex, art] of input.artifacts.entries()) {
    if (!pinnedArtifacts.has(hex)) drift.push(`orphan-artifact-evidence:${hex}`);
    const problems = validateArtifactEvidence(hex, art);
    if (problems.length > 0) drift.push(`invalid-artifact-evidence:${hex}:${problems.join(",")}`);
  }

  // 2. SBOM input hashes, and the npm document itself: it reads only committed files.
  if (input.inputSha256.npm !== input.committedInputSha256.npm) drift.push("sbom/npm.cdx.json inputSha256 is stale");
  if (input.npmSbomFresh === false) drift.push("sbom/npm.cdx.json differs from a fresh generation");
  if (input.inputSha256.cargo !== input.committedInputSha256.cargo) drift.push("sbom/cargo.cdx.json inputSha256 is stale");

  // 5. every reference-blocked row is blocked.
  for (const reference of input.referenceBlocked) {
    const row = rows.find((item) => item.ref === reference);
    // A missing row is as wrong as a passing one: the ledger names a pin the register never read.
    if (!row) drift.push(`reference-blocked:${reference}:missing`);
    else if (row.verdict !== "blocked") drift.push(`reference-blocked:${reference}:${row.verdict}`);
  }

  // 7. gate.
  for (const row of rows) {
    if (!input.policy.gatedScopes.includes(row.scope)) {
      if (row.verdict === "blocked") warnings.push(`${row.scope}:${row.ref}:blocked`);
      continue;
    }
    if (row.verdict === "blocked") failures.push(`blocked:${row.ref}:${row.reasons.join(",")}`);
  }

  // 6. rule RS (allowlist over release surface).
  const allowedRsScopes = new Set(["release", "operator-only", "toolchain"]);
  const nonAdmittedRsScopes = new Set(["reference-blocked", "lab-only", "candidate"]);
  const allowedDigests = new Set<string>();
  const nonAdmittedReferences = new Set<string>();
  for (const row of rows) {
    if (row.digest !== null && allowedRsScopes.has(row.scope)) {
      allowedDigests.add(row.digest.replace(/^sha256:/i, "").toLowerCase());
    }
    if (nonAdmittedRsScopes.has(row.scope)) {
      nonAdmittedReferences.add(row.ref);
      if (row.kind === "image" && row.digest !== null) {
        const { repository } = splitRef(row.ref);
        nonAdmittedReferences.add(`${repository}@${row.digest}`);
      }
    }
  }
  failures.push(
    ...ruleReasons(input.files, {
      policy: input.policy,
      allowedDigests,
      nonAdmittedReferences: [...nonAdmittedReferences].sort(),
      candidates: input.candidates,
    }),
  );

  const exitCode = drift.length > 0 ? EXIT_DRIFT : failures.length > 0 ? EXIT_POLICY : EXIT_OK;
  return { exitCode, drift, failures, warnings };
}

const IGNORED_DIRS = new Set([".git", "node_modules", "tmp", "target"]);

export function referencedFiles(root: string, policy: Policy): Map<string, string> {
  const inSurface = surfaceMatcher(policy);
  const files = new Map<string, string>();
  const walk = (directory: string) => {
    for (const entry of readdirSync(join(root, directory), { withFileTypes: true })) {
      if (IGNORED_DIRS.has(entry.name)) continue;
      const path = directory === "" ? entry.name : `${directory}/${entry.name}`;
      if (entry.isDirectory()) {
        walk(path);
        continue;
      }
      if (!entry.isFile() || !inSurface(path)) continue;
      const bytes = readFileSync(join(root, path));
      if (bytes.includes(0)) continue; // skip binary files
      files.set(path, bytes.toString("utf8"));
    }
  };
  walk("");
  return files;
}

/** Loads the committed register and runs every check. `offline` skips nothing but cargo. */
export function runCheck(root = ROOT, options: { offline: boolean; nowDay?: number }): {
  report: CheckReport;
  rows: Row[];
  status: Record<string, unknown> | null;
} {
  const admission = join(root, "admission");
  const schemaDrift: string[] = [];
  const policyText = readFileSync(join(admission, "policy.json"), "utf8");
  const policy = JSON.parse(policyText) as Policy;
  const nowDay = options.nowDay ?? todayUtcDay();

  const tryReadJson = (path: string, label: string): { ok: true; value: unknown; text: string } | { ok: false } => {
    if (!existsSync(path)) {
      schemaDrift.push(`missing:${label}`);
      return { ok: false };
    }
    const text = readFileSync(path, "utf8");
    try {
      return { ok: true, value: JSON.parse(text), text };
    } catch {
      schemaDrift.push(`invalid-json:${label}`);
      return { ok: false };
    }
  };

  const evidence = new Map<string, Evidence>();
  for (const file of listDir(join(admission, "evidence/images"))) {
    if (!file.endsWith(".json")) continue;
    const loaded = tryReadJson(join(admission, "evidence/images", file), `evidence/images/${file}`);
    if (loaded.ok) evidence.set(file.slice(0, -5), loaded.value as Evidence);
  }
  const artifacts = new Map<string, unknown>();
  for (const file of listDir(join(admission, "evidence/artifacts"))) {
    if (!file.endsWith(".json")) continue;
    const loaded = tryReadJson(join(admission, "evidence/artifacts", file), `evidence/artifacts/${file}`);
    if (loaded.ok) artifacts.set(file.slice(0, -5), loaded.value);
  }
  const versions = readJson<Parameters<typeof ledgerPins>[0]>(join(root, "tools/cnpg-lab/versions.json"));
  const pins = ledgerPins(versions);
  const artifactPins = allArtifactPins(root);

  const componentsLoaded = tryReadJson(join(admission, "components.json"), "components.json");
  let candidates: Candidate[] = [];
  if (componentsLoaded.ok) {
    const compErrors = validateComponents(componentsLoaded.value);
    for (const err of compErrors) schemaDrift.push(`invalid-schema:${err}`);
    if (compErrors.length === 0) candidates = componentsLoaded.value as Candidate[];
  }

  const npmLoaded = tryReadJson(join(admission, "sbom/npm.cdx.json"), "sbom/npm.cdx.json");
  const cargoLoaded = tryReadJson(join(admission, "sbom/cargo.cdx.json"), "sbom/cargo.cdx.json");
  if (npmLoaded.ok) {
    for (const err of validateSbom(npmLoaded.value, "npm")) schemaDrift.push(`invalid-schema:npm:${err}`);
  }
  if (cargoLoaded.ok) {
    for (const err of validateSbom(cargoLoaded.value, "cargo")) schemaDrift.push(`invalid-schema:cargo:${err}`);
  }

  let subjects: Subject[] = [];
  if (componentsLoaded.ok && npmLoaded.ok && cargoLoaded.ok) {
    try {
      subjects = buildRegisterSubjects(root, policy);
    } catch (error) {
      schemaDrift.push(`invalid-register:${(error as Error).message}`);
    }
  }

  const decisions: unknown[] = [];
  const decisionsDir = join(admission, "decisions");
  if (existsSync(decisionsDir)) {
    for (const file of listDir(decisionsDir)) {
      if (!/^EX-\d{8}-\d{2}\.json$/.test(file)) {
        decisions.push({ __invalid: file });
        continue;
      }
      try {
        const parsed = readJson<Record<string, unknown>>(join(decisionsDir, file));
        decisions.push({ ...parsed, __filename: file });
      } catch {
        decisions.push({ __invalid: file });
      }
    }
  }

  const withReasons = subjects;

  const sbomProperty = (value: unknown) => {
    const document = value as { metadata?: { properties?: { name: string; value: string }[] } };
    return document?.metadata?.properties?.find((property) => property.name === "sentbase:inputSha256")?.value ?? "";
  };
  const npmInput = npmInputSha256(root);
  // The npm SBOM reads only committed files, so it is recomputed even offline: a hand-edited
  // licence cannot hide behind an intact `sentbase:inputSha256`.
  const npmDrift = npmLoaded.ok ? jsonEquals(JSON.parse(renderNpmSbom(root)), npmLoaded.value) : false;
  const verdictsPath = join(admission, "verdicts.json");
  const verdictsText = existsSync(verdictsPath) ? readFileSync(verdictsPath, "utf8") : "";

  const input: CheckInput = {
    policy,
    subjects: withReasons,
    verdictsText,
    reportText: existsSync(join(admission, "REPORT.md")) ? readFileSync(join(admission, "REPORT.md"), "utf8") : "",
    evidence: evidence as Map<string, unknown>,
    artifacts,
    artifactPins,
    decisions,
    nowDay,
    inputSha256: { npm: npmInput, cargo: cargoInputSha256(root) },
    committedInputSha256: {
      npm: npmLoaded.ok ? sbomProperty(npmLoaded.value) : "",
      cargo: cargoLoaded.ok ? sbomProperty(cargoLoaded.value) : "",
    },
    files: referencedFiles(root, policy),
    referenceBlocked: pins.filter((pin) => pin.scope === "reference-blocked").map((pin) => `${pin.repository}:${pin.tag}`),
    candidates,
    npmSbomFresh: npmDrift,
    schemaDrift,
  };

  const report = checkRegister(input);
  const rows = evaluateSubjects(withReasons, policy, decisions as never, nowDay);
  let status: Record<string, unknown> | null = null;
  if (report.exitCode === EXIT_OK) {
    // The receipt refuses a lapsed exception, so the earliest expiry is computed here, not left null.
    const expiries = new Map<string, string | null>();
    for (const row of rows) {
      expiries.set(
        row.ref,
        nearestCoveringDecision(decisions as never, row.ref, row.reasons, nowDay, policy, row.digest),
      );
    }
    status = {
      sourceSha: process.env.GITHUB_SHA ?? null,
      policySha256: sha256(stableJson(policy)),
      verdictsSha256: sha256(expectedVerdictsText(policy, rows)),
      ourImage: ourImage(rows, expiries),
      gate: "pass",
    };
  }
  return { report, rows, status };
}

function expectedVerdictsText(policy: Policy, rows: Row[]): string {
  return renderVerdicts(policy, rows);
}

/**
 * The receipt's view of our own image: its Dockerfile row and the earliest expiry of the decisions
 * that keep it admissible. A subject that is not in the register is reported as `blocked`, never
 * admitted by default.
 */
export function ourImage(rows: Row[], decisionExpiries: Map<string, string | null>): { verdict: string; earliestExpiry: string | null } {
  const row = rows.find((item) => item.ref === "Dockerfile.alpine");
  if (!row) return { verdict: "blocked", earliestExpiry: null };
  return { verdict: row.verdict, earliestExpiry: decisionExpiries.get(row.ref) ?? null };
}

function main(): number {
  const offline = process.argv.includes("--offline");
  const full = !offline;
  if (full && !existsSync(join(ROOT, "Cargo.lock"))) {
    process.stderr.write("check-admission: Cargo.lock missing\n");
    return EXIT_USAGE;
  }
  if (full) {
    // Full mode only adds the SBOM byte comparison, which needs `cargo metadata`.
    const fresh = renderNpmSbom(ROOT);
    const committedNpm = readFileSync(join(ADMISSION, "sbom/npm.cdx.json"), "utf8");
    if (!jsonEquals(JSON.parse(fresh), JSON.parse(committedNpm))) {
      process.stderr.write("check-admission: sbom/npm.cdx.json differs from a fresh generation\n");
      return EXIT_DRIFT;
    }
    const cargo = renderCargoSbom(ROOT);
    const committedCargo = readFileSync(join(ADMISSION, "sbom/cargo.cdx.json"), "utf8");
    if (!jsonEquals(JSON.parse(cargo), JSON.parse(committedCargo))) {
      process.stderr.write("check-admission: sbom/cargo.cdx.json differs from a fresh generation\n");
      return EXIT_DRIFT;
    }  }

  let result: ReturnType<typeof runCheck>;
  try {
    result = runCheck(ROOT, { offline });
  } catch (error) {
    process.stderr.write(`check-admission: ${(error as Error).message}\n`);
    return EXIT_USAGE;
  }
  const { report } = result;
  for (const line of report.drift) process.stderr.write(`drift: ${line}\n`);
  for (const line of report.failures) process.stderr.write(`failure: ${line}\n`);
  for (const line of report.warnings) process.stdout.write(`warning: ${line}\n`);
  if (result.status) {
    const statusPath = join(ROOT, "tmp/ci/admission-status.json");
    writeStable(statusPath, result.status);
    process.stdout.write(`${relative(ROOT, statusPath)}\n`);
  }
  process.stdout.write(`check-admission${offline ? " (offline)" : ""}: exit ${report.exitCode}\n`);
  return report.exitCode;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  process.exitCode = main();
}
