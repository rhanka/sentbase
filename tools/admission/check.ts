// Offline-capable register check (DESIGN-LOT-0.2.r2 §5.3).
// Exit codes: 0 ok, 1 policy failure, 2 register drift, 3 usage or environment error.
// Offline mode touches no network, no cargo and no docker; full mode only adds the SBOM recomputation.

import { existsSync, readFileSync, readdirSync } from "node:fs";
import { join, relative } from "node:path";
import { pathToFileURL } from "node:url";
import { ADMISSION, ROOT, listDir, readJson, sha256, stableJson, writeStable } from "./common.js";
import { allArtifactPins, readBinaryRegistry, rsReferencePatterns, type ArtifactPin } from "./pins.js";
import { cargoInputSha256, npmInputSha256, renderCargoSbom, renderNpmSbom } from "./sbom.js";
import { artifactEvidenceMatchesPin, buildRegisterSubjects, nearestCoveringDecision } from "./register.js";
import {
  loadDecisions,
  validateArtifactEvidence,
  validateComponents,
  validateDecision,
  validateImageEvidence,
  validatePolicy,
  validateSbom,
} from "./schema.js";
import {
  decisionCovers,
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

/**
 * One registry binary as rule RS reads it: its id and reference patterns, the scope of the subject
 * its pin produced, and that subject's verdict with the expiry of the decision that admits it. A
 * pin alone is not enough: only an eligible scope and an admitted verdict let the surface name it
 * (review P0, RS scope bypass).
 */
export interface BinaryBinding {
  id: string;
  scope: string;
  referencePatterns: string[];
  verdict: "conforming" | "exception-received" | "blocked";
  /** The covering decision's expiry, `null` when no decision covers the subject. */
  expires: string | null;
}

export interface RuleContext {
  policy: Policy;
  /** Bare lower-case 64-hex digests of subjects in `release`, `operator-only`, or `toolchain`. */
  allowedDigests: ReadonlySet<string>;
  /** `repository:tag` and `repository@digest` references in `reference-blocked`, `lab-only`, or `candidate`. */
  nonAdmittedReferences: string[];
  candidates: Candidate[];
  /** The registry binaries of `tools/admission/binaries.json` with their own subject's scope and verdict. */
  binaryReferences?: BinaryBinding[];
  /** The evaluation day: an `exception-received` binary is admitted only while its expiry is still ahead. */
  nowDay?: number;
  /** Every binary the registry must pin (P1.2): a required id absent from `binaryReferences` fails RS. */
  requiredBinaries?: string[];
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
  /** Verbatim Track event ids loaded from `.track/events.jsonl` (§4 condition 6). */
  trackEvents?: ReadonlySet<string> | null;
  nowDay: number;
  inputSha256: { npm: string; cargo: string };
  committedInputSha256: { npm: string; cargo: string };
  files: Map<string, string>;
  /** `repository:tag` values whose scope is `reference-blocked`. */
  referenceBlocked: string[];
  candidates: Candidate[];
  /** The registry binaries of `tools/admission/binaries.json` with their own subject's scope and verdict (rule RS). */
  binaryReferences?: BinaryBinding[];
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
 * The binaries the release surface references by name (rule RS). Each one must have a registry pin;
 * a registry that drops one leaves the reference unpinned, and RS refuses it by name.
 */
export const REQUIRED_BINARIES: readonly string[] = ["s5cmd", "kubectl"];

/** The scopes whose binary subject may be named by the release surface (§2: a release binary only). */
const ELIGIBLE_BINARY_SCOPES: ReadonlySet<string> = new Set(["release"]);

const utcDayPattern = /^\d{4}-\d{2}-\d{2}$/;

/**
 * Why a gated registry binary may not be named by the release surface, or `null` when it may. The
 * verdict decides first: a blocked subject is refused whatever its scope, then a subject outside the
 * eligible release scope, then an exception with no live decision behind it.
 */
function binaryRefusal(binding: BinaryBinding, nowDay: number): string | null {
  if (binding.verdict === "blocked") return "blocked";
  if (!ELIGIBLE_BINARY_SCOPES.has(binding.scope)) return binding.scope;
  if (binding.verdict === "exception-received") {
    if (binding.expires === null || !utcDayPattern.test(binding.expires) || utcDay(binding.expires) <= nowDay) {
      return "exception-received";
    }
  }
  return null;
}

/**
 * Rule RS (§5.3 rule 6, allowlist): no file of the release surface contains a `sha256:<64-hex>`
 * outside `allowedDigests` (`release`, `operator-only`, `toolchain`), a `repository:tag` or
 * `repository@digest` of a `reference-blocked`/`lab-only`/`candidate` subject (regardless of
 * verdict), a match of any candidate's `referencePatterns`, or a binary the registry does not pin
 * (`referenced-unpinned`). A binary the registry does pin is named only when its own subject is of
 * release scope with an admitted verdict; otherwise every surface file that matches its reference
 * patterns fails with `referenced-unadmitted` (review P0: a pin alone must not clear the surface).
 */
export function ruleReasons(files: Map<string, string>, context: RuleContext): string[] {
  const inSurface = surfaceMatcher(context.policy);
  const allowed = new Set([...context.allowedDigests].map((hex) => hex.replace(/^sha256:/i, "").toLowerCase()));
  const reasons: string[] = [];
  const binaries = context.binaryReferences ?? [];
  const required = context.requiredBinaries ?? [];
  // A registry binary nothing pins is only refused where the surface names it; a pinned one is
  // refused everywhere its own reference patterns match.
  const declined = new Map<string, string>();
  for (const binding of binaries) {
    const refusal = binaryRefusal(binding, context.nowDay ?? 0);
    if (refusal !== null) declined.set(binding.id, refusal);
  }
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
    for (const binding of binaries) {
      const textual = mentions(binding.id, content);
      // The registry patterns are evaluated, not copied: a file that mentions the binary is admitted
      // only through an eligible scope with an admitted verdict, and a mention that matches none of
      // the binary's own patterns is refused as a broken pin.
      if (declined.has(binding.id)) {
        if (referenceMatches(binding, content)) reasons.push(`referenced-unadmitted:${binding.id}:${declined.get(binding.id)!}`);
      } else if (textual && patternMisses(binding, content)) {
        reasons.push(`referenced-unadmitted:${binding.id}:reference-pattern`);
      }
    }
    for (const id of required) {
      if (binaries.some((entry) => entry.id === id)) continue;
      if (namesBinary(id, content)) reasons.push(`referenced-unpinned:${id}`);
    }
  }
  return [...new Set(reasons)].sort();
}

/** A whole-word occurrence of a binary name, or a match of one of its registry reference patterns. */
function referenceMatches(binding: BinaryBinding, content: string): boolean {
  if (namesBinary(binding.id, content)) return true;
  return binding.referencePatterns.some((pattern) => {
    try {
      return new RegExp(pattern).test(content);
    } catch {
      // A pattern that does not compile proves nothing: the word search above still applies.
      return false;
    }
  });
}

/**
 * A pattern that never matches cannot carry RS's weight: it is a registry value nothing evaluated,
 * so a file naming the binary but matching no pattern fails with `reference-pattern` rather than
 * passing unexamined.
 */
function patternMisses(binding: BinaryBinding, content: string): boolean {
  return !binding.referencePatterns.some((pattern) => {
    try {
      return new RegExp(pattern).test(content);
    } catch {
      return false;
    }
  });
}

/** The file mentions the binary: an unescaped, case-insensitive occurrence of its id anywhere. */
function mentions(id: string, content: string): boolean {
  return id.length > 0 && content.toLowerCase().includes(id.toLowerCase());
}

function namesBinary(id: string, content: string): boolean {
  return new RegExp(`\\b${id.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}\\b`).test(content);
}

/**
 * Resolves each registry entry to the subject its own pin produced. A registry entry no subject
 * accounts for is reported as a blocked binding under its declared scope, and an entry whose pin
 * landed on another scope keeps the subject's: RS reads the subject, never the registry's claim.
 */
/**
 * Resolves each registry entry to the subject its own pin produced. A registry entry the register
 * does not scan, or whose pin landed on no row, keeps the entry's declared values but is reported as
 * `blocked`: RS never inherits an admission the register did not compute.
 */
export function binaryBindings(
  entries: readonly (BinaryBinding | { id: string; referencePatterns: string[]; scope?: string })[],
  rows: readonly Row[],
  artifacts: readonly ArtifactPin[] = [],
  decisions: readonly Decision[] = [],
): BinaryBinding[] {
  const artifactRows = rows.filter((row) => row.kind === "artifact");
  return entries.map((entry) => {
    const declared = "verdict" in entry ? entry : null;
    const base = {
      id: entry.id,
      referencePatterns: [...entry.referencePatterns],
      scope: declared ? entry.scope : (entry.scope ?? "lab-only"),
      verdict: declared ? declared.verdict : ("blocked" as const),
      expires: declared ? declared.expires : null,
    };
    // The subject of a binary is the artifact row of its pin's digest: the pin's own sha256 is the
    // only trustworthy link back to the row, and the row's scope and verdict win over any claim.
    const pin = artifacts.find((candidate) => candidate.kind === "binary" && candidate.key === entry.id);
    const row = pin ? artifactRows.find((candidate) => candidate.digest === `sha256:${pin.sha256}`) : undefined;
    if (!row) return base;
    const covering = decisions.find((decision) => decision.id === row.decision);
    return { ...base, scope: row.scope, verdict: row.verdict, expires: covering ? covering.expires : null };
  });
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
    const problems = validateDecision(raw, { trackEvents: input.trackEvents });
    if (raw && typeof raw === "object" && typeof raw.__filename === "string" && raw.__filename !== `${String(raw.id ?? "")}.json`) {
      drift.push(`invalid-decision-filename:${raw.__filename}:${String(raw.id ?? "unknown")}`);
      continue;
    }
    if (problems.length > 0) {
      drift.push(`invalid-decision:${(raw as { id?: string })?.id ?? "unknown"}:${problems.join(",")}`);
      continue;
    }
    const decision = raw as unknown as Decision;
    validDecisions.push(decision);
    if (utcDay(decision.expires) > input.nowDay && decisionWarning(decision, input.nowDay, input.policy)) {
      warnings.push(`decision-expiring:${decision.id}:${decision.expires}`);
    }
  }

  // 4. verdicts.json and REPORT.md recomputed in memory and byte-compared.
  const rows = evaluateSubjects(input.subjects, input.policy, validDecisions, input.nowDay, {
    trackEvents: input.trackEvents,
  });
  const expectedVerdicts = renderVerdicts(input.policy, rows);
  if (!input.verdictsText) {
    drift.push("verdicts.json is missing");
  } else if (input.verdictsText !== expectedVerdicts) {
    drift.push("verdicts.json is stale or hand-edited");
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
      binaryReferences: binaryBindings(input.binaryReferences ?? [], rows, input.artifactPins ?? [], validDecisions),
      requiredBinaries: REQUIRED_BINARIES.filter((id) => !(input.binaryReferences ?? []).some((entry) => entry.id === id)),
      nowDay: input.nowDay,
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
  // The binary registry is read strictly: a missing, malformed or incomplete registry is register
  // drift, never an empty binary set the gate would silently pass (rule RS, P0.1).
  const binaryRegistry = readBinaryRegistry(root);
  for (const problem of binaryRegistry.problems) schemaDrift.push(`binaries:${problem}`);
  const binaryReferences = rsReferencePatterns(binaryRegistry.binaries);

  const componentsLoaded = tryReadJson(join(admission, "components.json"), "components.json");
  let candidates: Candidate[] = [];
  if (componentsLoaded.ok) {
    const compErrors = validateComponents(componentsLoaded.value);
    for (const err of compErrors) schemaDrift.push(`invalid-schema:${err}`);
    if (compErrors.length === 0) {
      // Only a `candidate` scope is refused by name: a component registered with an admitted scope
      // (`release` here, through `tools/admission/binaries.json`) carries its own pin and evidence,
      // so its subject is evaluated like any other artifact and the name pattern no longer applies.
      candidates = (componentsLoaded.value as (Candidate & { scope?: string })[]).filter(
        (component) => (component.scope ?? "candidate") === "candidate",
      );
    }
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

  const loadedDecisions = loadDecisions(root);
  const decisions = loadedDecisions.entries;
  const trackEvents = loadedDecisions.trackEvents;

  const withReasons = subjects;

  const sbomProperty = (value: unknown) => {
    const document = value as { metadata?: { properties?: { name: string; value: string }[] } };
    return document?.metadata?.properties?.find((property) => property.name === "sentbase:inputSha256")?.value ?? "";
  };
  const npmInput = npmInputSha256(root);
  // The npm SBOM reads only committed files, so it is recomputed even offline and compared byte
  // for byte: a hand-reformatted or edited SBOM cannot hide behind an intact `sentbase:inputSha256`.
  const npmDrift = npmLoaded.ok && renderNpmSbom(root) === npmLoaded.text;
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
    trackEvents,
    nowDay,
    inputSha256: { npm: npmInput, cargo: cargoInputSha256(root) },
    committedInputSha256: {
      npm: npmLoaded.ok ? sbomProperty(npmLoaded.value) : "",
      cargo: cargoLoaded.ok ? sbomProperty(cargoLoaded.value) : "",
    },
    files: referencedFiles(root, policy),
    referenceBlocked: pins.filter((pin) => pin.scope === "reference-blocked").map((pin) => `${pin.repository}:${pin.tag}`),
    candidates,
    binaryReferences,
    npmSbomFresh: npmDrift,
    schemaDrift,
  };

  const report = checkRegister(input);
  const rows = evaluateSubjects(withReasons, policy, loadedDecisions.valid, nowDay, { trackEvents });
  let status: Record<string, unknown> | null = null;
  if (report.exitCode === EXIT_OK) {
    // The receipt is bound to every exception the release relies on, not only to our own image: each
    // admitted row's nearest covering expiry is recorded, and the earliest of them bounds the receipt.
    const expiries = new Map<string, string | null>();
    for (const row of rows) {
      expiries.set(
        row.ref,
        nearestCoveringDecision(loadedDecisions.valid, row.ref, row.reasons, nowDay, policy, row.digest, undefined, {
          trackEvents,
        }),
      );
    }
    const reliedOn = rowExceptions(rows, loadedDecisions.valid, policy, nowDay, trackEvents);
    // The receipt refuses a bare hex digest, so the status writes both hashes in `sha256:<hex>` form,
    // the same form `verdicts.json` and the evidence files use.
    status = {
      sourceSha: process.env.GITHUB_SHA ?? null,
      policySha256: `sha256:${sha256(stableJson(policy))}`,
      verdictsSha256: `sha256:${sha256(expectedVerdictsText(policy, rows))}`,
      ourImage: ourImage(rows, expiries),
      earliestExpiry: reliedOn.length > 0 ? reliedOn[0]!.expires : null,
      exceptions: reliedOn,
      gate: "pass",
    };
  }
  return { report, rows, status };
}

function expectedVerdictsText(policy: Policy, rows: Row[]): string {
  return renderVerdicts(policy, rows);
}

/**
 * Every exception the release relies on: each decision covering an admitted row, with the rows it
 * keeps admissible, sorted by expiry then id. The receipt is bound to the earliest entry, so a
 * dependency's lapse bounds the release exactly like our own image's would (review P0.3).
 */
export function rowExceptions(
  rows: Row[],
  decisions: Decision[],
  policy: Policy,
  nowDay: number,
  trackEvents?: ReadonlySet<string> | null,
): { id: string; expires: string; subjects: string[] }[] {
  const byId = new Map<string, { id: string; expires: string; subjects: Set<string> }>();
  for (const row of rows) {
    if (!policy.gatedScopes.includes(row.scope)) continue;
    if (row.verdict !== "exception-received") continue;
    for (const decision of decisions) {
      const subject: Subject = { kind: row.kind as Subject["kind"], ref: row.ref, digest: row.digest, scope: row.scope, reasons: row.reasons };
      if (!decisionCovers(decision, subject, nowDay, policy, { trackEvents })) continue;
      const existing = byId.get(decision.id) ?? { id: decision.id, expires: decision.expires, subjects: new Set<string>() };
      existing.subjects.add(row.ref);
      byId.set(decision.id, existing);
    }
  }
  return [...byId.values()]
    .map((entry) => ({ id: entry.id, expires: entry.expires, subjects: [...entry.subjects].sort() }))
    .sort((a, b) => (a.expires === b.expires ? (a.id < b.id ? -1 : 1) : a.expires < b.expires ? -1 : 1));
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
    const npmPath = join(ADMISSION, "sbom/npm.cdx.json");
    const fresh = renderNpmSbom(ROOT);
    const committedNpm = existsSync(npmPath) ? readFileSync(npmPath, "utf8") : "";
    if (fresh !== committedNpm) {
      process.stderr.write("check-admission: sbom/npm.cdx.json differs from a fresh generation\n");
      return EXIT_DRIFT;
    }
    const cargoPath = join(ADMISSION, "sbom/cargo.cdx.json");
    const cargo = renderCargoSbom(ROOT);
    const committedCargo = existsSync(cargoPath) ? readFileSync(cargoPath, "utf8") : "";
    if (cargo !== committedCargo) {
      process.stderr.write("check-admission: sbom/cargo.cdx.json differs from a fresh generation\n");
      return EXIT_DRIFT;
    }
  }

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
