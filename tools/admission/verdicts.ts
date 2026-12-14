// Pure admission verdict function (DESIGN-LOT-0.2.r2 §3.6 and §4).
// Inputs: policy, components, SBOMs, evidence, decisions and the current UTC day. No I/O in the rules;
// the CLI half at the bottom reads the register and writes `verdicts.json` and `REPORT.md`.

import { readFileSync, writeFileSync } from "node:fs";
import { join, relative } from "node:path";
import { pathToFileURL } from "node:url";
import { ADMISSION, ROOT, listDir, readJson, readJsonIfPresent, sha256, stableJson, writeStable } from "./common.js";
import { buildRegisterSubjects } from "./register.js";
import { loadDecisions, VALID_SCOPES } from "./schema.js";
import { reasonClassFor, reasonClassesFor } from "./spdx.js";

export type ReasonClass =
  | "copyleft"
  | "licence-unknown"
  | "licence-not-allowed"
  | "closure-unverified"
  | "python-present"
  | "network-copyleft"
  | "source-available"
  | "structural";

/** Classes a decision may cover at all (§3.6 table). */
const COVERABLE: ReadonlySet<ReasonClass> = new Set<ReasonClass>([
  "copyleft",
  "licence-unknown",
  "licence-not-allowed",
  "closure-unverified",
  "python-present",
  "network-copyleft",
  "source-available",
]);

/** Classes that are never covered, whatever the decision says. */
const STRUCTURAL_PREFIXES = [
  "ledger-not-admitted",
  "forbidden-variant",
  "unmatched-operand-tag",
  "missing-binary:",
  "binary-not-executable:",
  "binary-version-mismatch",
  "unpinned-base",
  "dockerfile-live-resolution",
  "no-evidence",
  "unlisted-image:",
  "node-major-not-allowed",
  "not-pinned",
  "first-party-not-mit",
  "ledger-contradiction",
  "referenced-non-admitted",
  "oversized-entry:",
] as const;

/**
 * Class of one reason string. The prefix before the first `:` is used when it names a class;
 * every other string is structural.
 */
export function reasonClass(reason: string): ReasonClass {
  if (STRUCTURAL_PREFIXES.some((prefix) => reason === prefix || reason.startsWith(prefix))) return "structural";
  const head = reason.split(":", 1)[0]!;
  if (head === "copyleft") return "copyleft";
  if (head === "licence-unknown") return "licence-unknown";
  if (head === "licence-not-allowed") return "licence-not-allowed";
  if (head === "closure-unverified") return "closure-unverified";
  if (head === "python-present") return "python-present";
  if (head === "network-copyleft") return "network-copyleft";
  if (head === "source-available") return "source-available";
  return "structural";
}

// --- UTC day arithmetic (§4) -------------------------------------------------------------

const PLAIN_DATE = /^(\d{4})-(\d{2})-(\d{2})$/;
const ISO_INSTANT = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.\d+)?(Z|[+-]\d{2}:\d{2})$/;

function isValidCalendarDate(year: number, month: number, day: number): boolean {
  if (month < 1 || month > 12 || day < 1 || day > 31) return false;
  const check = new Date(Date.UTC(year, month - 1, day));
  return check.getUTCFullYear() === year && check.getUTCMonth() === month - 1 && check.getUTCDate() === day;
}

/**
 * Integer UTC calendar day of a plain date (`YYYY-MM-DD`) or an ISO-8601 instant with an explicit
 * timezone offset (`Z` or `±HH:MM`), offset resolved first. Rejects offset-less instants and
 * non-existent calendar dates.
 */
export function utcDay(value: string, expectedKind?: "date" | "instant"): number {
  const dateMatch = PLAIN_DATE.exec(value);
  if (dateMatch) {
    if (expectedKind === "instant") throw new Error(`invalid ISO instant (plain date given): ${value}`);
    const year = Number(dateMatch[1]);
    const month = Number(dateMatch[2]);
    const day = Number(dateMatch[3]);
    if (!isValidCalendarDate(year, month, day)) throw new Error(`invalid calendar date: ${value}`);
    return Date.UTC(year, month - 1, day) / 86_400_000;
  }
  const instantMatch = ISO_INSTANT.exec(value);
  if (instantMatch) {
    if (expectedKind === "date") throw new Error(`invalid plain date (instant given): ${value}`);
    const year = Number(instantMatch[1]);
    const month = Number(instantMatch[2]);
    const day = Number(instantMatch[3]);
    if (!isValidCalendarDate(year, month, day)) throw new Error(`invalid calendar date in instant: ${value}`);
    const instant = Date.parse(value);
    if (Number.isNaN(instant)) throw new Error(`invalid ISO instant: ${value}`);
    const date = new Date(instant);
    return Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), date.getUTCDate()) / 86_400_000;
  }
  throw new Error(`invalid date or instant: ${value}`);
}

export function todayUtcDay(): number {
  const now = new Date();
  return Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate()) / 86_400_000;
}

// --- policy shapes ----------------------------------------------------------------------

export interface Operand {
  repository: string;
  admittedTagPatterns: string[];
  forbiddenTagPatterns: string[];
  requiredBinaries: string[];
  serverBinary: string;
  inventoryBinaries: string[];
}

export interface Policy {
  allow: string[];
  firstPartyAllow: string[];
  copyleftFamilies: string[];
  networkCopyleftFamilies: string[];
  sourceAvailableFamilies: string[];
  dep5Aliases: Record<string, string>;
  commonLicenceFamilies: Record<string, string>;
  gatedScopes: string[];
  operands: Operand[];
  allowedNodeMajors: number[];
  releaseSurface: string[];
  /** The build outputs §3.6 rule 6 lets `Dockerfile.alpine` `COPY`. */
  dockerfileBuildOutputs?: string[];
  exceptionMaxDays: number;
  exceptionWarnDays: number;
}

export interface PackageFact {
  origin: string;
  name: string;
  version: string;
  licences: string[];
  licenceSource: string;
  families: string[];
}

export interface BinaryFact {
  resolved: string;
  type: string;
  mode: string;
  size: number;
  sha256: string;
}

export interface Evidence {
  pinnedDigest?: string;
  platform?: string;
  platformManifestDigest?: string;
  config?: { diffIds: string[]; labels: Record<string, string>; env: Record<string, string> };
  osRelease?: { id: string | null; versionId: string | null };
  python?: { interpreters: string[]; libraries: string[]; packages: string[]; markers: string[]; shebangs: string[] };
  barman?: string[];
  barmanCloud?: string[];
  walG?: string[];
  shell?: string[];
  binaries?: Record<string, BinaryFact | undefined>;
  inventoryBinaries?: Record<string, string[]>;
  unpackagedExecutables?: string[];
  oversizedEntries?: { path: string; size: number; limit: number }[];
  postgres?: {
    major: number | null;
    serverPackage: { name: string; version: string; ownsServer: boolean } | null;
    clientPackage: { name: string; version: string; owns: string[] } | null;
  };
  packages?: PackageFact[];
  upstreamSbom?: {
    present: boolean;
    sha256: string | null;
    predicateType: string | null;
    packageCount: number;
    applicationPackageCount: number;
  };
  ledger?: string | null;
}

export interface Subject {
  kind: "image" | "npm" | "crate" | "artifact" | "dockerfile" | "component";
  ref: string;
  digest: string | null;
  scope: string;
  /** Set by the caller when the policy applies no licence evaluation (component rows). */
  reasons?: string[];
  evidence?: Evidence;
  base?: { kind: string; ref: string | null };
  firstParty?: boolean;
  /** True for the `node` stage of `tools/Dockerfile.pins` (rule 8). */
  nodeStage?: boolean;
  /** True for the `nodedev` stage of `tools/Dockerfile.pins`: the toolchain base, also rule 8. */
  nodeDevStage?: boolean;
}

export interface DecisionSubject {
  ref: string;
  digest: string;
  reasonsSha256: string;
}

export interface Decision {
  id: string;
  decidedBy: string;
  decidedAt: string;
  via: string;
  verbatim: string;
  subjects: DecisionSubject[];
  covers: string[];
  restrictScope: string | null;
  expires: string;
  trackEvent: string;
}

// --- reasons ----------------------------------------------------------------------------

/** Sorted, de-duplicated reason list. */
export function sortedReasons(reasons: string[]): string[] {
  return [...new Set(reasons)].sort();
}

export function reasonsSha256(reasons: string[]): string {
  return sha256(sortedReasons(reasons).join("\n"));
}

/** `repository:tag` split of an image reference; a bare digest reference has no tag. */
export function splitRef(ref: string): { repository: string; tag: string | null } {
  const at = ref.indexOf("@");
  const head = at < 0 ? ref : ref.slice(0, at);
  const colon = head.lastIndexOf(":");
  if (colon <= head.lastIndexOf("/")) return { repository: head, tag: null };
  return { repository: head.slice(0, colon), tag: head.slice(colon + 1) };
}

function captureMajor(pattern: RegExp, tag: string): string | null {
  const match = pattern.exec(tag);
  return match?.[1] ?? null;
}

function isExecutable(fact: BinaryFact): boolean {
  return fact.type === "file" && fact.size > 0 && (parseInt(fact.mode, 8) & 0o111) !== 0;
}

// --- operand rules (rule 5) -------------------------------------------------------------

/**
 * Operand rules for one image subject: forbidden variant (by tag or by digest), unmatched tag in a
 * gated scope, required binaries, and the server/client version agreement.
 */
export function operandReasons(
  subject: Subject,
  policy: Policy,
  options: { forbiddenDigests?: ReadonlySet<string> } = {},
): string[] {
  const { repository, tag } = splitRef(subject.ref);
  const operand = policy.operands.find((entry) => entry.repository === repository);
  if (!operand) return [];
  const reasons: string[] = [];
  const gated = policy.gatedScopes.includes(subject.scope);

  const forbidden = tag !== null && operand.forbiddenTagPatterns.some((pattern) => new RegExp(pattern).test(tag));
  const shared = subject.digest !== null && (options.forbiddenDigests?.has(subject.digest) ?? false);
  if (forbidden || shared) reasons.push("forbidden-variant");

  if (tag === null) {
    if (gated) reasons.push("unmatched-operand-tag");
    return sortedReasons(reasons);
  }

  const admitted = operand.admittedTagPatterns.map((pattern) => new RegExp(pattern));
  const match = admitted.map((pattern) => captureMajor(pattern, tag)).find((major) => major !== null) ?? null;
  if (match === null) {
    if (gated) reasons.push("unmatched-operand-tag");
    return sortedReasons(reasons);
  }

  const evidence = subject.evidence ?? {};
  for (const declared of operand.requiredBinaries) {
    const path = declared.replaceAll("$1", match);
    const fact = evidence.binaries?.[path];
    if (!fact || fact.size === 0 || !/^[a-f0-9]{64}$/.test(fact.sha256)) reasons.push(`missing-binary:${path}`);
    else if (!isExecutable(fact)) reasons.push(`binary-not-executable:${path}`);
  }

  const postgres = evidence.postgres;
  const serverPath = operand.serverBinary.replaceAll("$1", match);
  if (!postgres || postgres.major === null) reasons.push("binary-version-mismatch");
  else if (postgres.major !== Number(match)) reasons.push("binary-version-mismatch");
  else {
    const server = postgres.serverPackage;
    const client = postgres.clientPackage;
    const ownsServer = server !== null && server.ownsServer;
    const ownsClients =
      client !== null && operand.requiredBinaries.every((declared) => client.owns.includes(declared.replaceAll("$1", match)));
    if (!ownsServer || !ownsClients) reasons.push("binary-version-mismatch");
    else if (server.version !== client.version) reasons.push("binary-version-mismatch");
    const serverFact = evidence.binaries?.[serverPath];
    if (!serverFact || serverFact.size === 0 || !/^[a-f0-9]{64}$/.test(serverFact.sha256)) reasons.push(`missing-binary:${serverPath}`);
    else if (!isExecutable(serverFact)) reasons.push(`binary-not-executable:${serverPath}`);
  }
  return sortedReasons(reasons);
}

// --- dockerfile rules (rule 6) ----------------------------------------------------------

// Mutating or network-resolving commands. `apk` is matched on its subcommand against the full RUN
// body, never on bare words, because `apk info -v` is a read-only assertion: any options between
// `apk` and the subcommand (`--no-cache`, `-U`, `--update`, …) are skipped.
const APK_MUTATION = /\bapk(?:\s+-{1,2}[A-Za-z0-9][A-Za-z0-9=.-]*)*\s+(?:add|del|upgrade|update|fetch)\b/;
const LIVE_RESOLUTION = /\b(apt(?:-get)?|dnf|yum|pip3?|npm|cargo|curl|wget)\b/;
// A pinned base is a reference whose digest is a full lower-case sha256, anchored at the end of the
// word so a truncated digest, another algorithm or an upper-case hex cannot pass.
const PINNED_DIGEST = /@sha256:[a-f0-9]{64}$/;
const VARIABLE = /\$\{?[A-Za-z_]/;

/**
 * Dockerfile instructions, one per entry. A line ending with `\\` continues the previous
 * instruction, so a command split over two lines is scanned as the single command it is. A comment
 * ends an instruction: nothing after it belongs to the command above.
 */
function instructions(text: string): string[] {
  const lines: string[] = [];
  let pending: string | null = null;
  for (const raw of text.split("\n")) {
    const line = raw.trim();
    if (!line || line.startsWith("#")) {
      pending = null;
      continue;
    }
    const continued = line.endsWith("\\");
    const stripped = continued ? line.slice(0, -1).trimEnd() : line;
    if (pending !== null) {
      lines[lines.length - 1] = `${pending} ${stripped}`.trim();
    } else {
      lines.push(stripped);
    }
    pending = continued ? lines[lines.length - 1]! : null;
  }
  return lines;
}

function shellWords(value: string): string[] {
  return value.split(/\s+/).filter((word) => word.length > 0);
}

function runCommandText(body: string): string {
  const trimmed = body.trim();
  if (trimmed.startsWith("[")) {
    try {
      const parsed: unknown = JSON.parse(trimmed);
      if (Array.isArray(parsed) && parsed.every((item) => typeof item === "string")) {
        return parsed.join(" ");
      }
    } catch {
      // Fall through to raw shell text when not valid JSON exec form.
    }
  }
  return body;
}

/**
 * Rule 6: an unpinned `FROM` (no `@sha256:`, or a variable in its reference) and live resolution
 * (mutating or fetching commands, `ADD`, or a `COPY` outside the listed build outputs).
 */
export function dockerfileReasons(text: string, options: { buildOutputs: string[] }): string[] {
  const reasons: string[] = [];
  const pinnedStages = new Set<string>();
  for (const line of instructions(text)) {
    const [verb] = shellWords(line);
    const upper = (verb ?? "").toUpperCase();
    if (upper === "FROM") {
      const words = shellWords(line).filter((word) => !word.startsWith("--"));
      const reference = words[1] ?? "";
      const stageName = (words[2] ?? "").toUpperCase() === "AS" ? words[3] : undefined;
      const isPinnedRef = PINNED_DIGEST.test(reference) && !VARIABLE.test(reference);
      const isPinnedStage = !VARIABLE.test(reference) && pinnedStages.has(reference.toLowerCase());
      if (isPinnedRef || isPinnedStage) {
        if (stageName) pinnedStages.add(stageName.toLowerCase());
      } else {
        reasons.push("unpinned-base");
      }
      continue;
    }
    const body = line.slice(verb!.length);
    if (upper === "ADD") {
      reasons.push("dockerfile-live-resolution");
      continue;
    }
    if (upper === "RUN") {
      // A read-only `apk info -v` assertion resolves nothing and passes. Mutating `apk`
      // subcommands and live-resolution tools are checked across the full joined RUN body.
      const command = runCommandText(body);
      if (LIVE_RESOLUTION.test(command) || APK_MUTATION.test(command)) reasons.push("dockerfile-live-resolution");
      continue;
    }
    if (upper === "COPY") {
      const sources = shellWords(body)
        .filter((word) => !word.startsWith("--"))
        .slice(0, -1);
      if (sources.some((source) => !options.buildOutputs.includes(source.replace(/^\.\//, "")))) {
        reasons.push("dockerfile-live-resolution");
      }
    }
  }
  return sortedReasons(reasons);
}

// --- decisions (§4) ---------------------------------------------------------------------

const DECISION_ID = /^EX-\d{8}-\d{2}$/;
const TRACK_EVENT = /^[A-Za-z0-9._:-]+$/;

/** Rule 6 of §4: `decidedDay <= nowDay < expiresDay` and a lifetime within `exceptionMaxDays`. Total over malformed input. */
export function decisionCovers(
  decision: Decision,
  subject: Subject,
  nowDay: number,
  policy: Policy,
  options: { trackEvents?: ReadonlySet<string> | null } = {},
): boolean {
  if (!decision || typeof decision !== "object") return false;
  if (typeof decision.id !== "string" || !DECISION_ID.test(decision.id)) return false;
  if (typeof decision.decidedBy !== "string" || decision.decidedBy.trim() === "") return false;
  if (typeof decision.via !== "string" || decision.via.trim() === "") return false;
  if (typeof decision.verbatim !== "string" || decision.verbatim.trim() === "") return false;
  if (!Array.isArray(decision.subjects) || !Array.isArray(decision.covers)) return false;
  if (decision.covers.some((cls) => typeof cls !== "string")) return false;
  if (
    decision.restrictScope !== null &&
    (typeof decision.restrictScope !== "string" || !VALID_SCOPES.has(decision.restrictScope))
  ) {
    return false;
  }

  const digest = subject.digest;
  if (digest === null) return false;
  const entry = decision.subjects.find(
    (item) =>
      Boolean(item) &&
      typeof item === "object" &&
      typeof item.ref === "string" &&
      typeof item.digest === "string" &&
      typeof item.reasonsSha256 === "string" &&
      item.ref === subject.ref &&
      item.digest === digest,
  );
  if (!entry) return false;
  const reasons = subject.reasons ?? [];
  if (entry.reasonsSha256 !== reasonsSha256(reasons)) return false;

  const classes = sortedReasons(reasons).map(reasonClass);
  if (classes.length === 0) return false;
  for (const cls of classes) {
    if (!COVERABLE.has(cls)) return false;
    if (!decision.covers.includes(cls)) return false;
    if ((cls === "network-copyleft" || cls === "source-available") && decision.subjects.length !== 1) return false;
    if (cls === "python-present" && decision.restrictScope !== "operator-only") return false;
  }
  if (decision.restrictScope !== null && decision.restrictScope !== subject.scope) return false;
  if (typeof decision.trackEvent !== "string" || !TRACK_EVENT.test(decision.trackEvent)) return false;
  if (options.trackEvents && !options.trackEvents.has(decision.trackEvent)) return false;

  if (typeof decision.decidedAt !== "string" || typeof decision.expires !== "string") return false;
  let decidedDay: number;
  let expiresDay: number;
  try {
    decidedDay = utcDay(decision.decidedAt, "instant");
    expiresDay = utcDay(decision.expires, "date");
  } catch {
    return false;
  }
  if (expiresDay - decidedDay > policy.exceptionMaxDays) return false;
  return decidedDay <= nowDay && nowDay < expiresDay;
}

export function decisionWarning(decision: Decision, nowDay: number, policy: Policy): boolean {
  return utcDay(decision.expires) - nowDay <= policy.exceptionWarnDays;
}

// --- licence reasons (§3.5) -------------------------------------------------------------

export function licenceReasons(packages: PackageFact[], policy: Policy, firstParty = false): string[] {
  const reasons: string[] = [];
  const allow = firstParty ? policy.firstPartyAllow : policy.allow;
  for (const pkg of packages) {
    const origin = pkg.origin;
    if (pkg.licenceSource === "none" || pkg.licences.length === 0) {
      reasons.push(`${firstParty ? "first-party-not-mit" : "licence-unknown"}:${origin}:${pkg.name}`);
      continue;
    }
    if (pkg.licenceSource === "prose") {
      // Prose may hold inline licences the scanner cannot read: always also `licence-unknown`.
      for (const family of pkg.families) {
        if (policy.copyleftFamilies.includes(family)) reasons.push(`copyleft:${origin}:${pkg.name}(${family})`);
        else if (policy.networkCopyleftFamilies.includes(family)) reasons.push(`network-copyleft:${origin}:${pkg.name}(${family})`);
        else if (policy.sourceAvailableFamilies.includes(family)) reasons.push(`source-available:${origin}:${pkg.name}(${family})`);
        else reasons.push(`licence-unknown:${origin}:${pkg.name}`);
      }
      reasons.push(`licence-unknown:${origin}:${pkg.name}`);
      continue;
    }
    // `apk-L` and `spdx` already hold SPDX expressions. DEP-5 fields hold short names
    // (`Expat`, `GPL-2+`) and lower-case operators (`and`, `or`, `with`): normalize token-wise
    // first, then evaluate the combined AND expression. For DEP-5, an unmapped/missing licence
    // emits `licence-unknown` in addition to any recognised refusal (§3.5).
    const expressions = pkg.licenceSource === "dep5" ? pkg.licences.map((name) => normalizeDep5Expression(name, policy)) : pkg.licences;
    // Several DEP-5 stanzas of one copyright are the licences of the same package: they hold with AND.
    const expression = expressions.length === 1 ? expressions[0]! : expressions.map((one) => `(${one})`).join(" AND ");
    if (pkg.licenceSource === "dep5") {
      const classes = reasonClassesFor(expression, { ...policy, allow });
      if (classes.length === 0) continue;
      if (firstParty) {
        reasons.push(`first-party-not-mit:${origin}:${pkg.name}(${expression})`);
        continue;
      }
      for (const cls of classes) {
        if (cls === "licence-unknown") reasons.push(`licence-unknown:${origin}:${pkg.name}`);
        else reasons.push(`${cls}:${origin}:${pkg.name}(${expression})`);
      }
      continue;
    }
    const cls = reasonClassFor(expression, { ...policy, allow });
    if (cls === null) continue;
    if (firstParty) {
      reasons.push(`first-party-not-mit:${origin}:${pkg.name}(${expression})`);
      continue;
    }
    if (cls === "licence-unknown") reasons.push(`licence-unknown:${origin}:${pkg.name}`);
    else reasons.push(`${cls}:${origin}:${pkg.name}(${expression})`);
  }
  return sortedReasons(reasons);
}

/**
 * Normalizes one DEP-5 `License:` field token-wise: maps whole short-name tokens (including
 * trailing `+` forms like `GPL-2+`) through `dep5Aliases`, translates standalone `and`/`or`/`with`
 * to upper-case SPDX operators, and preserves parentheses and unknown tokens (which fail closed).
 */
export function normalizeDep5Expression(raw: string, policy: Policy): string {
  const aliases = policy.dep5Aliases ?? {};
  const aliasesCi = new Map(Object.entries(aliases).map(([k, v]) => [k.toLowerCase(), v]));
  return raw.replace(/[A-Za-z0-9.+-]+/g, (token) => {
    const lower = token.toLowerCase();
    if (lower === "and" || lower === "or" || lower === "with") return lower.toUpperCase();
    return aliases[token] ?? aliasesCi.get(lower) ?? token;
  });
}

// --- rule application -------------------------------------------------------------------

const PYTHON_CATEGORIES = ["interpreters", "libraries", "packages", "markers", "shebangs"] as const;

function pythonPresent(evidence: Evidence): boolean {
  return PYTHON_CATEGORIES.some((key) => (evidence.python?.[key]?.length ?? 0) > 0);
}

export interface EvaluateOptions {
  /** Digests of pins whose tag matches a forbidden operand pattern (§3.6 rule 5). */
  forbiddenDigests?: ReadonlySet<string>;
  /** Evidence of every pin, keyed by digest, for matched-layers base detection. */
  evidenceByDigest?: Map<string, Evidence>;
  /** Optional `engines.node` constraint from root `package.json` (§3.6 rule 8). */
  enginesNode?: string | null;
  /** Verbatim Track event ids from `.track/events.jsonl` when verifying decisions (§4 condition 6). */
  trackEvents?: ReadonlySet<string> | null;
}

/**
 * The Node major of an image that carries no Node tag. The toolchain base is tagless: its Node comes
 * from the Wolfi package it ships (`nodejs-26-official`, `nodejs-26-official-npm` on the `nodedev`
 * scan), with the `dev.rhanka.base.track` label of the base build as the fallback. A package whose
 * name and version disagree is no answer at all.
 */
function evidenceNodeMajor(evidence: Evidence | undefined): number | null {
  for (const pkg of evidence?.packages ?? []) {
    const name = /^nodejs-(\d+)-official/.exec(pkg.name);
    if (!name) continue;
    const version = /^v?(\d+)/.exec(pkg.version ?? "");
    return version?.[1] === name[1] ? Number(name[1]) : null;
  }
  const track = evidence?.config?.labels?.["dev.rhanka.base.track"];
  const match = typeof track === "string" ? /^v?(\d+)/.exec(track.trim()) : null;
  return match ? Number(match[1]) : null;
}

/**
 * Rule 8 (§3.6): Node major of the `node` pin in `tools/Dockerfile.pins` must be in
 * `policy.allowedNodeMajors`, cross-checked against `config.env.NODE_VERSION` and `package.json`
 * `engines.node` when present.
 *
 * The `nodedev` stage is the base the toolchain image is built `FROM`, so it carries the Node the
 * toolchain actually runs and is checked the same way. It has no tag to read a major from, and its
 * environment declares no `NODE_VERSION`: the major comes from its scan (see `evidenceNodeMajor`),
 * and a base whose Node cannot be read at all is refused rather than assumed.
 */
export function nodeMajorReasons(
  subject: Subject,
  policy: Policy,
  options: { enginesNode?: string | null } = {},
): string[] {
  if (subject.kind !== "image") return [];
  const { repository, tag } = splitRef(subject.ref);
  const isNodeDev = subject.nodeDevStage === true || repository === "ghcr.io/rhanka/base/node-dev";
  const isNodePin = isNodeDev || subject.nodeStage === true || repository === "node" || repository === "docker.io/library/node";
  if (!isNodePin) return [];
  const tagMatch = /^(\d+)/.exec(tag ?? "");
  const declaredMajor = tagMatch ? Number(tagMatch[1]) : isNodeDev ? evidenceNodeMajor(subject.evidence) : null;
  if (declaredMajor === null) return ["node-major-not-allowed"];
  if (!policy.allowedNodeMajors.includes(declaredMajor)) return ["node-major-not-allowed"];

  const envVersion = subject.evidence?.config?.env?.NODE_VERSION;
  if (typeof envVersion === "string" && envVersion.trim().length > 0) {
    const envMatch = /^v?(\d+)/.exec(envVersion.trim());
    if (!envMatch) return ["node-major-not-allowed"];
    const envMajor = Number(envMatch[1]);
    if (envMajor !== declaredMajor || !policy.allowedNodeMajors.includes(envMajor)) {
      return ["node-major-not-allowed"];
    }
  }

  if (typeof options.enginesNode === "string" && options.enginesNode.trim().length > 0) {
    const matches = [...options.enginesNode.matchAll(/(>=|<=|>|<|\^|~|=)?\s*v?(\d+)(?:\.\d+)*/g)];
    if (matches.length === 0) return ["node-major-not-allowed"];
    for (const m of matches) {
      const op = m[1] ?? "=";
      const major = Number(m[2]);
      if (op === "<") {
        if (!(declaredMajor < major)) return ["node-major-not-allowed"];
      } else if (op === "<=") {
        if (!(declaredMajor <= major)) return ["node-major-not-allowed"];
      } else if (!policy.allowedNodeMajors.includes(major)) {
        return ["node-major-not-allowed"];
      }
    }
  }

  return [];
}

/**
 * Computes `base` for every image subject with evidence (§3.3, §3.4):
 * `matched-layers` (longest leading `diffIds` match against another image digest) ->
 * `declared` (`org.opencontainers.image.base.name` label) ->
 * `os-release` (`ID[:VERSION_ID]`) -> `unknown`.
 */
export function detectImageBases(subjects: Subject[]): Subject[] {
  const candidates = subjects
    .filter((s) => s.kind === "image" && s.digest !== null && (s.evidence?.config?.diffIds?.length ?? 0) > 0)
    .map((s) => ({
      ref: s.ref,
      digest: s.digest!,
      diffIds: s.evidence!.config!.diffIds,
    }))
    .sort((a, b) => (a.ref < b.ref ? -1 : a.ref > b.ref ? 1 : 0));

  return subjects.map((subject) => {
    if (subject.kind !== "image" || !subject.evidence || subject.base !== undefined) return subject;
    const myDiffIds = subject.evidence.config?.diffIds ?? [];
    let best: { ref: string; length: number } | null = null;
    if (myDiffIds.length > 0) {
      for (const candidate of candidates) {
        if (candidate.digest === subject.digest) continue;
        if (candidate.diffIds.length > myDiffIds.length) continue;
        const matches = candidate.diffIds.every((id, idx) => myDiffIds[idx] === id);
        if (!matches) continue;
        if (best === null || candidate.diffIds.length > best.length) {
          best = { ref: candidate.ref, length: candidate.diffIds.length };
        }
      }
    }
    if (best !== null) return { ...subject, base: { kind: "matched-layers", ref: best.ref } };

    const declared = subject.evidence.config?.labels?.["org.opencontainers.image.base.name"]?.trim();
    if (declared) return { ...subject, base: { kind: "declared", ref: declared } };

    const osId = subject.evidence.osRelease?.id?.trim();
    if (osId) {
      const ver = subject.evidence.osRelease?.versionId?.trim();
      return { ...subject, base: { kind: "os-release", ref: ver ? `${osId}:${ver}` : osId } };
    }

    return { ...subject, base: { kind: "unknown", ref: null } };
  });
}

/**
 * Reasons of one subject, from its own evidence and the policy. `verdicts` are computed afterwards so
 * decisions can be matched on the exact reason set.
 */
export function subjectReasons(subject: Subject, policy: Policy, options: EvaluateOptions = {}): string[] {
  if (subject.kind === "component") {
    // A candidate has no pin in the repo: nothing to evaluate, and no licence verdict in this lot.
    return sortedReasons(["not-pinned", "closure-unverified"]);
  }
  if (subject.kind === "dockerfile") return sortedReasons(subject.reasons ?? []);
  if (subject.kind === "npm" || subject.kind === "crate") {
    // A closure entry carries its licence in `ledger`; a first-party workspace carries package facts
    // whose one entry is the licence its own manifest declares.
    const packages = subject.evidence?.packages ?? [];
    const reasons: string[] = [];
    const expression = subject.evidence?.ledger ?? packages[0]?.licences[0] ?? null;
    if (expression === null) {
      reasons.push(
        subject.firstParty
          ? `first-party-not-mit:${subject.ref}`
          : `licence-unknown:${subject.kind === "npm" ? "npm" : "cargo"}:${subject.ref}`,
      );
    } else {
      const allow = subject.firstParty ? policy.firstPartyAllow : policy.allow;
      const cls = reasonClassFor(expression, { ...policy, allow });
      // A first-party workspace is ours: any licence outside `firstPartyAllow` is the structural
      // `first-party-not-mit`, never a class a decision could cover (§3.6).
      if (cls !== null) {
        if (subject.firstParty) reasons.push(`first-party-not-mit:${subject.ref}`);
        else if (cls === "licence-unknown") reasons.push(`licence-unknown:${subject.kind === "npm" ? "npm" : "cargo"}:${subject.ref}`);
        else reasons.push(`${cls}:${subject.kind === "npm" ? "npm" : "cargo"}:${subject.ref}(${expression})`);
      }
    }
    return sortedReasons(reasons);
  }

  const evidence = subject.evidence;
  if (!evidence) return ["no-evidence"];
  const reasons: string[] = [];
  reasons.push(...licenceReasons(evidence.packages ?? [], policy, subject.firstParty ?? false));
  reasons.push(...operandReasons(subject, policy, { forbiddenDigests: options.forbiddenDigests }));
  reasons.push(...nodeMajorReasons(subject, policy, { enginesNode: options.enginesNode }));

  // Oversized entries that could not be buffered or scanned fail closed structurally: never silently skipped.
  if (Array.isArray(evidence.oversizedEntries)) {
    for (const item of evidence.oversizedEntries) {
      reasons.push(`oversized-entry:${item.path}`);
    }
  }

  // Rule 3: Python in every scope. The scope only decides whether `blocked` gates.
  if (pythonPresent(evidence)) reasons.push("python-present");

  // Rule 2: closure is verified only when either (a) a package database is present AND every
  // regular executable in the image is owned by a package (`unpackagedExecutables` is empty), or
  // (b) a verified upstream SPDX SBOM with application packages is present AND those `spdx`
  // packages are actually recorded in `evidence.packages` for evaluation (§3.6 rule 2, §5.2).
  const sbom = evidence.upstreamSbom;
  const osPackages = (evidence.packages ?? []).filter((pkg) => pkg.origin === "dpkg" || pkg.origin === "apk");
  const spdxPackages = (evidence.packages ?? []).filter((pkg) => pkg.origin === "spdx");
  const sbomVerified =
    Boolean(sbom?.present) &&
    (sbom?.applicationPackageCount ?? 0) > 0 &&
    spdxPackages.length >= (sbom?.applicationPackageCount ?? 0);
  const dbCoversAll =
    osPackages.length > 0 &&
    Array.isArray(evidence.unpackagedExecutables) &&
    evidence.unpackagedExecutables.length === 0;
  const closureVerified = sbomVerified || dbCoversAll;
  if (!closureVerified && subject.kind === "image") reasons.push("closure-unverified");

  // Rule 4: ledger.
  if (evidence.ledger === "not-admitted") reasons.push("ledger-not-admitted");
  if (evidence.ledger === "standard-python-free" && pythonPresent(evidence)) reasons.push("ledger-contradiction");

  // Rule 7 needs the artifact registries; applied by the caller with `unlisted-image:<ref>` reasons.
  if (subject.reasons) reasons.push(...subject.reasons);
  return sortedReasons(reasons);
}

export interface Row {
  kind: Subject["kind"];
  ref: string;
  digest: string | null;
  scope: string;
  verdict: "conforming" | "exception-received" | "blocked";
  reasons: string[];
  reasonsSha256: string;
  base: { kind: string; ref: string | null } | null;
  decision: string | null;
  evidenceSha256: string | null;
}

/**
 * Rows of `verdicts.json` for one set of subjects with their reasons already computed.
 * `conforming` when there is no reason, `exception-received` when one decision covers all of them.
 */
export function evaluateSubjects(
  subjects: Subject[],
  policy: Policy,
  decisions: Decision[],
  nowDay: number,
  options: EvaluateOptions = {},
): Row[] {
  const rows: Row[] = [];
  for (const subject of subjects) {
    const reasons = sortedReasons(subject.reasons ?? subjectReasons(subject, policy, options));
    const sha = reasonsSha256(reasons);
    const withReasons: Subject = { ...subject, reasons };
    const decision =
      decisions.find((item) => decisionCovers(item, withReasons, nowDay, policy, { trackEvents: options.trackEvents })) ?? null;
    const verdict = reasons.length === 0 ? "conforming" : decision === null ? "blocked" : "exception-received";
    rows.push({
      kind: subject.kind,
      ref: subject.ref,
      digest: subject.digest,
      scope: subject.scope,
      verdict,
      reasons,
      reasonsSha256: sha,
      base: subject.base ?? null,
      decision: decision === null ? null : decision.id,
      evidenceSha256: subject.digest === null ? null : sha256(stableJson(subject.evidence ?? {})),
    });
  }
  return rows.sort((a, b) => (a.ref === b.ref ? (a.digest ?? "").localeCompare(b.digest ?? "") : a.ref < b.ref ? -1 : 1));
}

// --- register loading (CLI half) --------------------------------------------------------

export interface Pin {
  repository: string;
  tag: string;
  digest: string;
  scope: string;
  ledger: string | null;
}

export interface ArtifactPinSpec {
  version?: string;
  url: string;
  sha256: string;
}

export interface Versions {
  operator?: ArtifactPinSpec;
  plugin?: ArtifactPinSpec;
  certManager?: ArtifactPinSpec;
  k3d?: ArtifactPinSpec;
  images?: {
    repository: string;
    tag: string;
    digest: string;
    admission?: string;
    scope?: string;
  }[];
  legacy?: Record<string, { repository: string; tag: string; digest: string; admission?: string; scope?: string }>;
}

/** `versions.json` pins with their scope, per the first-match-wins table of §2. */
export function ledgerPins(versions: Versions): Pin[] {
  const source = [...(versions.images ?? []), ...Object.values(versions.legacy ?? {})];
  return source.map((pin) => {
    const scope =
      pin.admission === "not-admitted"
        ? "reference-blocked"
        : pin.scope === "lab-only"
          ? "lab-only"
          : pin.admission === "d4-admitted-python"
            ? "operator-only"
            : "release";
    return {
      repository: pin.repository,
      tag: pin.tag,
      digest: pin.digest,
      scope,
      ledger: pin.admission ?? null,
    };
  });
}

export function loadRegister(root = ROOT): {
  policy: Policy;
  components: { id: string; kind: string; scope: string; state: string }[];
  pins: Pin[];
  evidence: Map<string, Evidence>;
  decisions: Decision[];
  trackEvents: Set<string>;
  sboms: { npm: ReturnType<typeof readJson>; cargo: ReturnType<typeof readJson> };
} {
  const admission = join(root, "admission");
  const versions = readJson<Versions>(join(root, "tools/cnpg-lab/versions.json"));
  const evidence = new Map<string, Evidence>();
  for (const file of listDir(join(admission, "evidence/images"))) {
    if (!file.endsWith(".json")) continue;
    evidence.set(file.slice(0, -5), readJson<Evidence>(join(admission, "evidence/images", file)));
  }
  const loadedDecisions = loadDecisions(root);
  return {
    policy: readJson<Policy>(join(admission, "policy.json")),
    components: readJson(join(admission, "components.json")),
    pins: ledgerPins(versions),
    evidence,
    decisions: loadedDecisions.valid,
    trackEvents: loadedDecisions.trackEvents,
    sboms: {
      npm: readJsonIfPresent(join(admission, "sbom/npm.cdx.json"), {} as ReturnType<typeof readJson>),
      cargo: readJsonIfPresent(join(admission, "sbom/cargo.cdx.json"), {} as ReturnType<typeof readJson>),
    },
  };
}

function hexOfDigest(digest: string): string {
  return digest.startsWith("sha256:") ? digest.slice("sha256:".length) : digest;
}

/** Image subjects of the ledger, one per pin, with the evidence of its digest when committed. */
export function imageSubjects(pins: Pin[], evidence: Map<string, Evidence>): Subject[] {
  return pins.map((pin) => {
    const facts = evidence.get(hexOfDigest(pin.digest));
    return {
      kind: "image",
      ref: pin.tag ? `${pin.repository}:${pin.tag}` : pin.repository,
      digest: pin.digest,
      scope: pin.scope,
      evidence: facts ? { ...facts, ledger: pin.ledger } : undefined,
    };
  });
}

export function renderVerdicts(policy: Policy, rows: Row[]): string {
  return stableJson({
    policySha256: sha256(stableJson(policy)),
    subjects: rows.map((row) => ({
      kind: row.kind,
      ref: row.ref,
      digest: row.digest,
      scope: row.scope,
      verdict: row.verdict,
      reasons: row.reasons,
      reasonsSha256: row.reasonsSha256,
      base: row.base,
      decision: row.decision,
      evidenceSha256: row.evidenceSha256,
    })),
  });
}

export function renderReport(rows: Row[]): string {
  const lines: string[] = ["# Admission report", ""];
  lines.push("Generated by `make admission-verdicts`. Do not edit; recompute instead.", "");
  const counts = new Map<string, number>();
  for (const row of rows) counts.set(row.verdict, (counts.get(row.verdict) ?? 0) + 1);
  // No generation day: the file is byte-reproducible and `check-admission` compares it verbatim.
  lines.push(`Subjects: ${rows.length} — ` + [...counts].sort().map(([verdict, count]) => `${verdict}: ${count}`).join(", "), "");
  for (const scope of ["release", "operator-only", "toolchain", "lab-only", "reference-blocked", "candidate"]) {
    const inScope = rows.filter((row) => row.scope === scope);
    if (inScope.length === 0) continue;
    lines.push(`## ${scope}`, "");
    lines.push("| Subject | Digest | Base | Python | Verdict | Reasons |", "|---|---|---|---|---|---|");
    for (const row of inScope) {
      const base = row.base ? (row.base.ref ? `${row.base.kind}:${row.base.ref}` : row.base.kind) : "";
      const python = row.reasons.includes("python-present")
        ? "yes"
        : row.kind === "image"
          ? row.reasons.includes("no-evidence")
            ? "unknown"
            : "no"
          : "";
      lines.push(
        `| \`${row.ref}\` | ${row.digest === null ? "" : `\`${row.digest.slice(0, 19)}…\``} | ${base} | ${python} | ${row.verdict} | ${row.reasons.join("<br>")} |`,
      );
    }
    lines.push("");
  }
  return lines.join("\n");
}

/** CLI: recompute `admission/verdicts.json` and `admission/REPORT.md` from the committed register. */
export function main(root = ROOT, nowDay = todayUtcDay()): { rows: Row[]; verdictsPath: string; reportPath: string } {
  const register = loadRegister(root);
  // One subject list for the verdicts and for the gate: `register.ts` owns it (§3.4).
  const subjects = buildRegisterSubjects(root, register.policy);
  const rows = evaluateSubjects(subjects, register.policy, register.decisions, nowDay, {
    trackEvents: register.trackEvents,
  });
  const verdictsPath = join(root, "admission/verdicts.json");
  const reportPath = join(root, "admission/REPORT.md");
  writeStable(verdictsPath, JSON.parse(renderVerdicts(register.policy, rows)));
  writeFileSync(reportPath, renderReport(rows));
  return { rows, verdictsPath, reportPath };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const result = main();
  const blocked = result.rows.filter((row) => row.verdict === "blocked");
  process.stderr.write(`${relative(ROOT, result.verdictsPath)}: ${result.rows.length} subjects, ${blocked.length} blocked\n`);
}
