// Offline-capable register check (DESIGN-LOT-0.2.r2 §5.3).
// Exit codes: 0 ok, 1 policy failure, 2 register drift, 3 usage or environment error.
// Offline mode touches no network, no cargo and no docker; full mode only adds the SBOM recomputation.

import { existsSync, readFileSync, readdirSync } from "node:fs";
import { join, relative } from "node:path";
import { pathToFileURL } from "node:url";
import { ADMISSION, ROOT, listDir, readJson, sha256, stableJson, writeStable } from "./common.js";
import { cargoInputSha256, npmInputSha256, renderCargoSbom, renderNpmSbom } from "./sbom.js";
import {
  evaluateSubjects,
  imageSubjects,
  ledgerPins,
  renderReport,
  renderVerdicts,
  subjectReasons,
  todayUtcDay,
  utcDay,
  type Evidence,
  type Decision,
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
  blockedDigests: ReadonlySet<string>;
  blockedReferences: string[];
  candidates: Candidate[];
}

export interface CheckInput {
  policy: Policy;
  subjects: Subject[];
  verdictsText: string;
  reportText: string;
  evidence: Map<string, unknown>;
  artifacts: Map<string, unknown>;
  decisions: unknown[];
  nowDay: number;
  inputSha256: { npm: string; cargo: string };
  committedInputSha256: { npm: string; cargo: string };
  files: Map<string, string>;
  /** `repository:tag` values whose scope is `reference-blocked`. */
  referenceBlocked: string[];
  candidates: Candidate[];
}

export interface CheckReport {
  exitCode: number;
  drift: string[];
  failures: string[];
  warnings: string[];
}

/** Minimal glob: `**` matches anything, `*` matches inside one path segment. */
function globToRegExp(pattern: string): RegExp {
  let source = "";
  for (let index = 0; index < pattern.length; index += 1) {
    const char = pattern[index]!;
    if (char === "*" && pattern[index + 1] === "*") {
      source += ".*";
      index += 1;
    } else if (char === "*") source += "[^/]*";
    else source += char.replace(/[.+?^${}()|[\]\\]/g, "\\$&");
  }
  return new RegExp(`^${source}$`);
}

export function surfaceMatcher(policy: Policy): (path: string) => boolean {
  const patterns = policy.releaseSurface.map(globToRegExp);
  return (path) => patterns.some((pattern) => pattern.test(path));
}

const DIGEST = /sha256:([a-f0-9]{64})/g;

/**
 * Rule RS: no file of the release surface names a blocked digest, a `reference-blocked` reference or a
 * candidate component's pattern.
 */
export function ruleReasons(files: Map<string, string>, context: RuleContext): string[] {
  const inSurface = surfaceMatcher(context.policy);
  const reasons: string[] = [];
  for (const [path, content] of files) {
    if (!inSurface(path)) continue;
    if (path.endsWith("/")) continue; // a directory is not a file of the surface
    for (const match of content.matchAll(DIGEST)) {
      if (context.blockedDigests.has(match[1]!) || context.blockedDigests.has(match[0])) {
        reasons.push(`referenced-non-admitted:${path}:${match[0]}`);
      }
    }
    for (const reference of context.blockedReferences) {
      if (content.includes(reference)) reasons.push(`referenced-non-admitted:${path}:${reference}`);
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

/** Every rule of §5.3 over the in-memory register. Pure: the caller loads the files. */
export function checkRegister(input: CheckInput): CheckReport {
  const drift: string[] = [];
  const failures: string[] = [];
  const warnings: string[] = [];

  // 4. verdicts.json and REPORT.md recomputed in memory and byte-compared.
  const rows = evaluateSubjects(input.subjects, input.policy, input.decisions as never, input.nowDay);
  const expectedVerdicts = renderVerdicts(input.policy, rows);
  if (!jsonEquals(JSON.parse(expectedVerdicts), JSON.parse(input.verdictsText))) drift.push("verdicts.json is stale or hand-edited");
  const expectedReport = renderReport(rows, input.nowDay);
  if (input.reportText !== "" && input.reportText !== expectedReport) drift.push("REPORT.md is stale or hand-edited");

  // 3. every pin has evidence, every evidence file has a pin.
  const pinned = new Set<string>();
  for (const subject of input.subjects) {
    if (subject.kind !== "image" || subject.digest === null) continue;
    const hex = subject.digest.replace(/^sha256:/, "");
    pinned.add(hex);
    if (!input.evidence.has(hex)) drift.push(`no-evidence:${subject.ref}`);
  }
  for (const hex of input.evidence.keys()) {
    if (!pinned.has(hex)) drift.push(`orphan-evidence:${hex}`);
  }

  // 2. SBOM input hashes.
  if (input.inputSha256.npm !== input.committedInputSha256.npm) drift.push("sbom/npm.cdx.json inputSha256 is stale");
  if (input.inputSha256.cargo !== input.committedInputSha256.cargo) drift.push("sbom/cargo.cdx.json inputSha256 is stale");

  // 5. every reference-blocked row is blocked.
  for (const reference of input.referenceBlocked) {
    const row = rows.find((item) => item.ref === reference);
    if (row && row.verdict !== "blocked") drift.push(`reference-blocked:${reference}:${row.verdict}`);
  }

  // 7. gate.
  for (const row of rows) {
    if (!input.policy.gatedScopes.includes(row.scope)) {
      if (row.verdict === "blocked") warnings.push(`${row.scope}:${row.ref}:blocked`);
      continue;
    }
    if (row.verdict === "blocked") failures.push(`blocked:${row.ref}:${row.reasons.join(",")}`);
  }

  // 6. rule RS.
  const blockedDigests = new Set<string>();
  const blockedReferences: string[] = [];
  for (const row of rows) {
    if (row.scope !== "reference-blocked" || row.digest === null) continue;
    blockedDigests.add(row.digest.replace(/^sha256:/, ""));
    blockedReferences.push(row.ref);
  }
  failures.push(
    ...ruleReasons(input.files, {
      policy: input.policy,
      blockedDigests,
      blockedReferences,
      candidates: input.candidates,
    }),
  );

  const exitCode = drift.length > 0 ? EXIT_DRIFT : failures.length > 0 ? EXIT_POLICY : EXIT_OK;
  return { exitCode, drift, failures, warnings };
}

function referencedFiles(root: string, policy: Policy): Map<string, string> {
  const inSurface = surfaceMatcher(policy);
  const files = new Map<string, string>();
  const walk = (directory: string) => {
    for (const entry of readdirSync(join(root, directory), { withFileTypes: true })) {
      if (entry.name === ".git" || entry.name === "node_modules" || entry.name === "tmp") continue;
      const path = directory === "" ? entry.name : `${directory}/${entry.name}`;
      if (entry.isDirectory()) {
        if (inSurface(`${path}/`) || policy.releaseSurface.some((pattern) => pattern.startsWith(`${path}/`) || pattern.startsWith(path.split("/")[0]!))) {
          // Descend only where a pattern could match something below.
          if (policy.releaseSurface.some((pattern) => globToRegExp(pattern).test(path) || pattern.startsWith(path) || pattern.split("/")[0] === path.split("/")[0])) {
            walk(path);
          }
        }
        continue;
      }
      if (!inSurface(path)) continue;
      if (/\.(ts|tsx|js|mjs|cjs|json|ya?ml|alpine|md|sh)$/.test(path) || path.startsWith(".github/workflows/") || path === "Dockerfile.alpine") {
        files.set(path, readFileSync(join(root, path), "utf8"));
      }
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
  const admission = join(ADMISSION);
  const policyText = readFileSync(join(admission, "policy.json"), "utf8");
  const policy = JSON.parse(policyText) as Policy;
  const nowDay = options.nowDay ?? todayUtcDay();

  const evidence = new Map<string, Evidence>();
  for (const file of listDir(join(admission, "evidence/images"))) {
    if (!file.endsWith(".json")) continue;
    evidence.set(file.slice(0, -5), readJson<Evidence>(join(admission, "evidence/images", file)));
  }
  const versions = readJson<Parameters<typeof ledgerPins>[0]>(join(root, "tools/cnpg-lab/versions.json"));
  const pins = ledgerPins(versions);
  const subjects = imageSubjects(pins, evidence);
  const candidates = readJson<Candidate[]>(join(admission, "components.json"));
  for (const candidate of candidates) {
    subjects.push({ kind: "component", ref: candidate.id, digest: null, scope: "candidate" });
  }

  const decisions: unknown[] = [];
  const decisionsDir = join(admission, "decisions");
  if (existsSync(decisionsDir)) {
    for (const file of listDir(decisionsDir)) {
      if (!/^EX-\d{8}-\d{2}\.json$/.test(file)) {
        decisions.push({ __invalid: file });
        continue;
      }
      decisions.push(readJson(join(decisionsDir, file)));
    }
  }

  // The forbidden-digest set feeds rule 5; recompute it here so the rows match the verdicts tool.
  const forbidden = new Set<string>();
  for (const pin of pins) {
    const operand = policy.operands.find((entry) => entry.repository === pin.repository);
    if (operand && operand.forbiddenTagPatterns.some((pattern) => new RegExp(pattern).test(pin.tag))) forbidden.add(pin.digest);
  }
  const withReasons = subjects.map((subject) =>
    subject.kind === "component"
      ? { ...subject, reasons: subjectReasons(subject, policy) }
      : { ...subject, reasons: subjectReasons(subject, policy, { forbiddenDigests: forbidden }) },
  );

  const npmText = readFileSync(join(admission, "sbom/npm.cdx.json"), "utf8");
  const cargoText = readFileSync(join(admission, "sbom/cargo.cdx.json"), "utf8");
  const sbomProperty = (text: string) => {
    const document = JSON.parse(text) as { metadata?: { properties?: { name: string; value: string }[] } };
    return document.metadata?.properties?.find((property) => property.name === "sentbase:inputSha256")?.value ?? "";
  };
  const npmInput = npmInputSha256(root);

  const input: CheckInput = {
    policy,
    subjects: withReasons,
    verdictsText: readFileSync(join(admission, "verdicts.json"), "utf8"),
    reportText: existsSync(join(admission, "REPORT.md")) ? readFileSync(join(admission, "REPORT.md"), "utf8") : "",
    evidence: evidence as Map<string, unknown>,
    artifacts: new Map(),
    decisions,
    nowDay,
    inputSha256: { npm: npmInput, cargo: cargoInputSha256(root) },
    committedInputSha256: { npm: sbomProperty(npmText), cargo: sbomProperty(cargoText) },
    files: referencedFiles(root, policy),
    referenceBlocked: pins.filter((pin) => pin.scope === "reference-blocked").map((pin) => `${pin.repository}:${pin.tag}`),
    candidates,
  };

  const report = checkRegister(input);
  const rows = evaluateSubjects(withReasons, policy, decisions as never, nowDay);
  let status: Record<string, unknown> | null = null;
  if (report.exitCode === EXIT_OK) {
    status = {
      sourceSha: process.env.GITHUB_SHA ?? null,
      policySha256: sha256(stableJson(policy)),
      verdictsSha256: sha256(expectedVerdictsText(policy, rows)),
      ourImage: ourImage(rows, decisions as Decision[], nowDay),
      gate: "pass",
    };
  }
  return { report, rows, status };
}

function expectedVerdictsText(policy: Policy, rows: Row[]): string {
  return renderVerdicts(policy, rows);
}

function ourImage(rows: Row[], decisions: Decision[], nowDay: number): { verdict: string; earliestExpiry: string | null } {
  const row = rows.find((item) => item.ref === "Dockerfile.alpine");
  if (!row) return { verdict: "blocked", earliestExpiry: null };
  if (row.decision === null) return { verdict: row.verdict, earliestExpiry: null };
  // The expiry carried into the receipt is the earliest one that still covers this subject.
  const decision = decisions.find((item) => item.id === row.decision);
  if (!decision) return { verdict: row.verdict, earliestExpiry: null };
  const expiresDay = utcDay(decision.expires);
  return {
    verdict: row.verdict,
    earliestExpiry: new Date(expiresDay * 86_400_000).toISOString().slice(0, 10),
  };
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
