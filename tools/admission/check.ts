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
 * One registry binary as rule RS reads it, built only from the register: its id and reference
 * patterns, and — when the register resolves the pin — the scope, verdict and covering expiry of the
 * subject the pin produced. An entry the register does not resolve carries no verdict at all: RS
 * refuses it by `refused`, and no caller-supplied admission exists to inherit (review round 3, P0).
 */
export type BinaryBinding =
  | {
      id: string;
      referencePatterns: string[];
      resolved: true;
      scope: string;
      verdict: "conforming" | "exception-received" | "blocked";
      /** The covering decision's expiry, `null` when no decision covers the subject. */
      expires: string | null;
    }
  | {
      id: string;
      referencePatterns: string[];
      resolved: false;
      /** No scope is read from the registry: an unresolved pin is outside every eligible scope. */
      scope: "lab-only";
      expires: null;
      /** Why RS must refuse this binary by name. */
      refused: "no-registered-artifact";
    };

export interface RuleContext {
  policy: Policy;
  /** Bare lower-case 64-hex digests of subjects in `release`, `operator-only`, or `toolchain`. */
  allowedDigests: ReadonlySet<string>;
  /** `repository:tag` and `repository@digest` references in `reference-blocked`, `lab-only`, or `candidate`. */
  nonAdmittedReferences: string[];
  candidates: Candidate[];
  /** The registry binaries of `tools/admission/binaries.json`, as the register resolves them. */
  binaryReferences?: BinaryBinding[];
  /** The evaluation day: an `exception-received` binary is admitted only while its expiry is still ahead. */
  nowDay: number;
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
  /**
   * The registry entries of `tools/admission/binaries.json` as read, never as admitted: the id and
   * patterns only. Their scope and verdict are resolved from the register itself, so nothing a
   * caller declares can admit a binary (review round 3, P0).
   */
  binaryReferences?: { id: string; referencePatterns: string[] }[];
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

/** The scopes whose binary subject may be named by the release surface (§2: a release binary only). */
const ELIGIBLE_BINARY_SCOPES: ReadonlySet<string> = new Set(["release"]);

const utcDayPattern = /^\d{4}-\d{2}-\d{2}$/;

/**
 * The binaries the release surface hands over, listed here and nowhere derived from the registry:
 * `packages/sentbase-recovery` shells out to both by name. Detection must not depend on the registry's
 * own contents, or a binary the registry forgot would be examined by nothing at all (review round 4,
 * P0). A required binary the registry does not pin is refused wherever the surface names it.
 */
export const REQUIRED_BINARIES: readonly string[] = ["s5cmd", "kubectl"];

/**
 * Why a gated registry binary may not be named by the release surface, or `null` when it may. An
 * entry the register could not resolve is refused first, and by its own reason: there is no verdict
 * to weigh, because none was computed.
 */
function binaryRefusal(binding: BinaryBinding, nowDay: number): string | null {
  if (!binding.resolved) return binding.refused;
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
 * verdict), or a match of any candidate's `referencePatterns`. A binary is named only when the
 * register resolves its own pin to a subject of release scope with an admitted verdict; otherwise
 * every surface file that mentions it fails with `referenced-unadmitted`. The binaries RS looks for
 * are `REQUIRED_BINARIES` plus every registry entry, so a binary the registry does not list — or a
 * registry that is empty — is still examined and refused as `missing-registration` where the surface
 * names it. (Review P0: a pin alone must not clear the surface; review round 3: nor may a declared
 * verdict the register never computed; review round 4: nor may the registry decide what is looked at.)
 */
export function ruleReasons(files: Map<string, string>, context: RuleContext): string[] {
  // The day is what decides whether an `exception-received` binding is still live. A caller that did
  // not resolve it must be refused: defaulting it to day 0 would read every lapsed exception as live
  // (review round 3, P1). The type already requires it; this is the runtime half.
  if (!Number.isFinite(context.nowDay)) throw Error("ruleReasons requires the evaluation day");
  const inSurface = surfaceMatcher(context.policy);
  const allowed = new Set([...context.allowedDigests].map((hex) => hex.replace(/^sha256:/i, "").toLowerCase()));
  const reasons: string[] = [];
  const binaries = context.binaryReferences ?? [];
  // Every registry binary is resolved, so why it may or may not be named is decided once here. A
  // refused one is reported wherever the surface names it; an admitted one only where a mention its
  // own patterns do not cover breaks the pin.
  const refused = new Map<string, string>();
  for (const binding of binaries) {
    const refusal = binaryRefusal(binding, context.nowDay);
    if (refusal !== null) refused.set(binding.id, refusal);
  }
  // A required binary the registry never listed has no binding to refuse it: it is examined from the
  // independent list, so a registry that lost an entry cannot shrink what RS looks for (round 4, P0).
  for (const id of REQUIRED_BINARIES) {
    if (!refused.has(id) && !binaries.some((binding) => binding.id === id)) refused.set(id, "missing-registration");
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
    for (const id of refused.keys()) {
      const binding = binaries.find((item) => item.id === id);
      // An unresolved binary is refused wherever its own patterns reach as well: a pattern the
      // registry declares is a reference to that binary, and leaving it out let an entry's pattern
      // decide whether the reference was examined at all (review round 4, P0). A required binary the
      // registry never listed has no patterns, so only its name can name it. The two searches are
      // independent — a mention of the name anywhere, a match of any pattern anywhere — so neither
      // can switch the other off (review round 5, P0: containment in the whole file reached only a
      // file that was itself one match).
      const patterns = binding?.referencePatterns ?? [];
      if (mentions(id, content).length > 0 || matchesAny(patterns, content)) {
        reasons.push(`referenced-unadmitted:${id}:${refused.get(id)!}`);
      }
    }
    for (const binding of binaries) {
      if (refused.has(binding.id)) continue;
      // The registry patterns are evaluated, not copied, and every occurrence of the id is: a file
      // that names the binary is admitted only when each occurrence lies inside a pattern of the
      // binary's own registry entry (review round 3: one covered occurrence used to clear the file).
      if (!occurrencesCovered(binding.id, binding.referencePatterns, content)) {
        reasons.push(`referenced-unadmitted:${binding.id}:reference-pattern`);
      }
    }
  }
  return [...new Set(reasons)].sort();
}

/**
 * True when every whole-word occurrence of `id` in `content` lies inside a match of one of the
 * registry's patterns. Each occurrence is judged on its own, so one covered spelling cannot clear a
 * second spelling the patterns never reach; a pattern that does not compile covers nothing.
 */
function occurrencesCovered(id: string, patterns: readonly string[], content: string): boolean {
  const occurrences = mentions(id, content);
  if (occurrences.length === 0) return true;
  return occurrences.every(([start, end]) => covers(patterns, content, start, end));
}

/**
 * True when some pattern of the registry matches anywhere in `content`, the existence half of the
 * reference search: a registered pattern is a way of spelling the binary, so one non-empty match
 * anywhere in the file makes the file a reference to it, however much text surrounds the match. A
 * pattern that does not compile reaches nothing.
 */
function matchesAny(patterns: readonly string[], content: string): boolean {
  for (const pattern of patterns) {
    const regexp = compileReference(pattern);
    if (regexp === null) continue;
    for (const match of content.matchAll(regexp)) {
      if (match[0].length > 0) return true;
    }
  }
  return false;
}

/** True when some match of `patterns` encloses the whole of the `[start, end)` span of `content`. */
function covers(patterns: readonly string[], content: string, start: number, end: number): boolean {
  for (const pattern of patterns) {
    const regexp = compileReference(pattern);
    if (regexp === null) continue;
    for (const match of content.matchAll(regexp)) {
      if (match[0].length === 0) continue;
      const at = match.index!;
      if (at <= start && at + match[0].length >= end) return true;
    }
  }
  return false;
}

/** A registry pattern as a global `RegExp`, or `null` when it will not compile (it then covers nothing). */
function compileReference(pattern: string): RegExp | null {
  let flags = "g";
  let source = pattern;
  // `(?i)` is not a JS flag: honour it where a fixture or a registry writes it, or the match stays
  // case-sensitive while claiming otherwise. `new RegExp` refuses anything else that will not compile.
  if (source.startsWith("(?i)")) {
    source = source.slice(4);
    flags += "i";
  }
  try {
    return new RegExp(source, flags);
  } catch {
    return null;
  }
}

/**
 * Every occurrence of `id` in `content`, by span, in either of the two forms a reference takes: the
 * whole word (bounded by anything but a word character or `-`, which no identifier or version string
 * continues) and the identifier an occurrence is embedded in (`guardKubectlCommand`). Both are
 * case-insensitive, and the two searches are independent: an embedded occurrence is not a whole word,
 * so a pattern-only or word-only search would miss one of the two forms entirely (review round 4, P0).
 */
function mentions(id: string, content: string): [number, number][] {
  if (!id.trim()) return [];
  const literal = id.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const spans: [number, number][] = [];
  for (const source of [`(?<![\\w-])${literal}(?![\\w-])`, `[A-Za-z0-9_$]*${literal}[A-Za-z0-9_$]*`]) {
    for (const match of content.matchAll(new RegExp(source, "gi"))) {
      const at = match.index!;
      const end = at + match[0].length;
      // An occurrence is reported once, by its own span: a longer identifier that contains the word
      // covers the word, so only the identifier is tested. That is the stricter form, and reporting
      // both would make the identifier's coverage depend on the word's pattern.
      if (spans.some(([start, stop]) => at >= start && end <= stop)) continue;
      spans.push([at, end]);
    }
  }
  return spans.sort((left, right) => left[0] - right[0]);
}

/**
 * Resolves each registry entry to the subject its own pin produced: the artifact row of the pin's
 * digest, read through the register. Nothing is inherited from the entry — not its scope, not a
 * verdict — so an entry whose pin the register never scanned, or never admitted, is `blocked` by
 * name (review round 3: the missing-row fallback kept a declared `conforming`).
 */
export function binaryBindings(
  entries: readonly { id: string; referencePatterns: string[] }[],
  rows: readonly Row[],
  artifacts: readonly ArtifactPin[] = [],
  decisions: readonly Decision[] = [],
): BinaryBinding[] {
  const artifactRows = rows.filter((row) => row.kind === "artifact");
  return entries.map((entry) => {
    const patterns = [...entry.referencePatterns];
    const unresolved: BinaryBinding = {
      id: entry.id,
      referencePatterns: patterns,
      resolved: false,
      scope: "lab-only",
      expires: null,
      refused: "no-registered-artifact",
    };
    // The subject of a binary is the artifact row of its pin's digest: the pin's own sha256 is the
    // only trustworthy link back to the row, and the row's scope and verdict are the register's. A
    // row that is `blocked` — the scanner never matched the pin's evidence, or evidence is absent —
    // is no subject at all, so it resolves nothing rather than resolving to a verdict.
    const pin = artifacts.find((candidate) => candidate.kind === "binary" && candidate.key === entry.id);
    const row = pin ? artifactRows.find((candidate) => candidate.digest === `sha256:${pin.sha256}`) : undefined;
    if (!row || row.verdict === "blocked") return unresolved;
    const covering = decisions.find((decision) => decision.id === row.decision);
    return {
      id: entry.id,
      referencePatterns: patterns,
      resolved: true,
      scope: row.scope,
      verdict: row.verdict,
      expires: covering ? covering.expires : null,
    };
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
