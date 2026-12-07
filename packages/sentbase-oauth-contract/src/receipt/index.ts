/**
 * Receipt (§6): one JSON document per host run, sealed with a SHA-256 over its RFC 8785
 * canonical form. The receipt holds references, integers and closed vocabularies only; a
 * value never appears in it, and the seal step of §5.1 redacts any member that does.
 */

import { createHash } from "node:crypto";
import { canonicalize } from "../support/jcs.js";

export const RECEIPT_FORMAT = "sentbase.l0-3.receipt/1";

export const CASE_IDS = ["C1", "C2", "C3", "C4", "C5", "C6", "C7", "C8", "C9", "C10"] as const;
export type CaseId = (typeof CASE_IDS)[number];

/** Frozen check-id set per case (§5.2), single source of truth for receipt verification. */
export const CASE_CHECK_IDS: Readonly<Record<CaseId, readonly string[]>> = Object.freeze({
  C1: Object.freeze(["c1.redeem-once", "c1.repeat", "c1.race", "c1.expired", "c1.wrong-binding", "c1.uniform", "c1.rollback"]),
  C2: Object.freeze(["c2.rotate", "c2.race", "c2.reuse-revokes", "c2.client-binding", "c2.expiry"]),
  C3: Object.freeze(["c3.revoke-affected", "c3.tenant-isolation", "c3.refuse-new", "c3.return"]),
  C4: Object.freeze(["c4.remove", "c4.fact-only", "c4.tenant-isolation", "c4.workspace", "c4.re-enrol", "c4.account", "c4.ttl-bound"]),
  C5: Object.freeze(["c5.publish-before-use", "c5.activate", "c5.keep-old", "c5.at-rest", "c5.aad"]),
  C6: Object.freeze(["c6.refuse-startup", "c6.rewrap-online", "c6.rewrap-resume", "c6.retire-old", "c6.independent-recovery", "c6.no-recovery-without-kek"]),
  C7: Object.freeze(["c7.state-once", "c7.state-race", "c7.state-expiry", "c7.state-rollback", "c7.consent-key", "c7.cross-tenant-grant", "c7.tenantless"]),
  C8: Object.freeze(["c8.atomic-each", "c8.storage-failure", "c8.jwks-atomic", "c8.revoke-then-refresh", "c8.refresh-then-revoke", "c8.race-mix"]),
  C9: Object.freeze(["c9.ordered", "c9.replay-noop", "c9.concurrent", "c9.own-schema", "c9.downgrade", "c9.two-schemas"]),
  C10: Object.freeze(["c10.logs", "c10.errors", "c10.sql", "c10.rows", "c10.receipt"]),
});

/** Frozen check-id set for route probes (§5.3). */
export const ROUTE_PROBE_IDS: readonly string[] = Object.freeze([
  "r1.code-uniform",
  "r1.offline-gate",
  "r2.refresh-race",
  "r3.ttl",
  "r4.no-secret",
]);

export const CHECK_RESULTS = ["pass", "fail", "not-covered"] as const;
export type CheckResult = (typeof CHECK_RESULTS)[number];

/** Closed list (§6). Any one reason makes the receipt inadmissible. */
export const INADMISSIBLE_REASONS = [
  "workspace-link",
  "missing-integrity",
  "ambiguous-resolution",
  "suite-mismatch",
  "prerelease-suite",
  "unsupported-lockfile",
  "dirty-tree",
  "partial-run",
  "not-covered-check",
  "receipt-redacted",
] as const;
export type InadmissibleReason = (typeof INADMISSIBLE_REASONS)[number];

export const FAILURE_CODES = [
  "assertion",
  "timeout",
  "refused",
  "accepted",
  "wrong-code",
  "state-change",
  "secret-found",
  "not-covered",
  "storage-failure",
  "protocol-error",
] as const;
export type FailureCode = (typeof FAILURE_CODES)[number];

export interface CheckReceiptV1 {
  id: string;
  result: CheckResult;
  code?: FailureCode;
  /** Opaque record reference, never a value. */
  ref?: string;
}

export interface CaseReceiptV1 {
  id: CaseId;
  result: CheckResult;
  checks: CheckReceiptV1[];
  durationMs: number;
}

export interface PolicyReceiptV1 {
  accessTokenTtlSeconds: number;
  maxAccessTokenTtlSeconds: number;
  refreshTtlSeconds: number;
  authCodeTtlSeconds: number;
  jwksPropagationSeconds: number;
  verificationSkewSeconds: number;
  c2RaceLoserPolicy: string;
  c3PartialWithdrawal: string;
}

export interface PackageIdentityV1 {
  name: string;
  version: string;
  integrity: string;
}

export interface UpstreamReceiptV1 {
  name: string;
  repository: string;
  sourceSha: string;
  workflow: string;
  runId: string;
}

export interface ReceiptDraftV1 {
  suite: PackageIdentityV1 & { fixtureDigest: string };
  library: PackageIdentityV1;
  upstream: UpstreamReceiptV1[];
  host: { id: string; repository: string; sha: string; dirty: boolean };
  peers: { node: string; pg: { version: string; integrity: string }; postgresServer: string };
  closure: { lockfileSha256: string; lockfileVersion: number; licenceVerdictRef: string };
  schema: { names: string[]; migrationHead: string; catalogDigest: string };
  policy: PolicyReceiptV1;
  kek: { providerId: string; versionsSeen: string[]; recoverySource: "live-schema" };
  cases: CaseReceiptV1[];
  routeProbes:
    | { status: "covered"; checks: CheckReceiptV1[] }
    | { status: "N-A"; reason: string };
  startedAt: string;
  finishedAt: string;
}

export interface ReceiptV1 extends ReceiptDraftV1 {
  format: typeof RECEIPT_FORMAT;
  admissible: boolean;
  inadmissibleReasons: InadmissibleReason[];
  sha256: string;
}

/** Facts the host supplies about how the run was materialised (§6 lockfile rules). */
export interface ReceiptFactsV1 {
  workspaceLinks?: string[];
  missingIntegrity?: string[];
  ambiguousResolution?: string[];
  suiteMismatch?: boolean;
  unsupportedLockfile?: boolean;
  partialRun?: boolean;
  redacted?: boolean;
}

export interface VerifyResult {
  ok: boolean;
  issues: string[];
}

export function sha256Hex(text: string): string {
  return createHash("sha256").update(text).digest("hex");
}

/** The seal: SHA-256 over the JCS of the receipt without its `sha256` member. */
export function receiptDigest(receipt: Omit<ReceiptV1, "sha256"> | ReceiptV1): string {
  const { sha256: _ignored, ...rest } = receipt as ReceiptV1;
  return sha256Hex(canonicalize(rest as unknown));
}

function reasons(draft: ReceiptDraftV1, facts: ReceiptFactsV1): InadmissibleReason[] {
  const found: InadmissibleReason[] = [];
  const library = draft.library.name;
  const suite = draft.suite.name;
  if (facts.workspaceLinks?.some((name) => name === library || name === suite)) found.push("workspace-link");
  if (facts.missingIntegrity?.some((name) => name === library || name === suite)) found.push("missing-integrity");
  if (facts.ambiguousResolution?.some((name) => name === library || name === suite))
    found.push("ambiguous-resolution");
  if (facts.suiteMismatch) found.push("suite-mismatch");
  if (draft.suite.version.includes("-")) found.push("prerelease-suite");
  if (facts.unsupportedLockfile) found.push("unsupported-lockfile");
  if (draft.host.dirty) found.push("dirty-tree");
  if (facts.partialRun) found.push("partial-run");
  const cases = draft.cases.map((entry) => entry.result);
  const caseChecks = draft.cases.flatMap((entry) => entry.checks.map((c) => c.result));
  const probes = draft.routeProbes.status === "covered" ? draft.routeProbes.checks.map((c) => c.result) : [];
  if ([...cases, ...caseChecks, ...probes].includes("not-covered")) found.push("not-covered-check");
  if (facts.redacted) found.push("receipt-redacted");
  return found;
}

/** Assembles a sealed receipt. The digest is computed last, over the settled document. */
export function buildReceipt(draft: ReceiptDraftV1, facts: ReceiptFactsV1 = {}): ReceiptV1 {
  const inadmissibleReasons = reasons(draft, facts);
  const body = {
    format: RECEIPT_FORMAT,
    admissible: inadmissibleReasons.length === 0,
    inadmissibleReasons,
    ...draft,
  } as Omit<ReceiptV1, "sha256">;
  return { ...body, sha256: receiptDigest(body) };
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function integersOnly(value: unknown): boolean {
  if (typeof value === "number") return Number.isInteger(value);
  if (Array.isArray(value)) return value.every(integersOnly);
  if (isPlainObject(value)) return Object.values(value).every(integersOnly);
  return true;
}

function isString(value: unknown): value is string {
  return typeof value === "string";
}

function isInt(value: unknown): value is number {
  return typeof value === "number" && Number.isInteger(value);
}

function isStringArray(value: unknown): value is string[] {
  return Array.isArray(value) && value.every(isString);
}

function hasExactSet(actual: readonly string[], expected: readonly string[]): boolean {
  if (actual.length !== expected.length) return false;
  const seen = new Set(actual);
  if (seen.size !== expected.length) return false;
  return expected.every((id) => seen.has(id));
}

function expectedCaseResult(checks: readonly Record<string, unknown>[]): CheckResult {
  if (checks.every((check) => check.result === "not-covered")) return "not-covered";
  return checks.every((check) => check.result === "pass") ? "pass" : "fail";
}

function validateChecks(
  raw: unknown,
  expectedIds: readonly string[],
  issueBucket: "cases" | "routes",
  issues: string[],
): Record<string, unknown>[] {
  if (!Array.isArray(raw) || raw.length === 0) {
    issues.push(issueBucket);
    return [];
  }
  const list: Record<string, unknown>[] = [];
  const ids: string[] = [];
  for (const item of raw) {
    if (!isPlainObject(item) || !isString(item.id)) {
      issues.push(issueBucket);
      continue;
    }
    list.push(item);
    ids.push(item.id);
    if (!(CHECK_RESULTS as readonly unknown[]).includes(item.result)) issues.push("vocabulary");
    if (item.code !== undefined && !(FAILURE_CODES as readonly unknown[]).includes(item.code)) issues.push("vocabulary");
    if (item.ref !== undefined && !isString(item.ref)) issues.push("format");
  }
  if (!hasExactSet(ids, expectedIds)) issues.push(issueBucket);
  return list;
}

function validateMetadata(receipt: Record<string, unknown>, issues: string[]): void {
  const { suite, library, upstream, host, peers, closure, schema, policy, kek } = receipt;
  if (!isPlainObject(suite) || !isString(suite.name) || !isString(suite.version) || !isString(suite.integrity) || !isString(suite.fixtureDigest))
    issues.push("format");
  if (!isPlainObject(library) || !isString(library.name) || !isString(library.version) || !isString(library.integrity))
    issues.push("format");
  if (
    !Array.isArray(upstream) ||
    !upstream.every(
      (u) => isPlainObject(u) && isString(u.name) && isString(u.repository) && isString(u.sourceSha) && isString(u.workflow) && isString(u.runId),
    )
  )
    issues.push("format");
  if (!isPlainObject(host) || !isString(host.id) || !isString(host.repository) || !isString(host.sha) || typeof host.dirty !== "boolean")
    issues.push("format");
  if (
    !isPlainObject(peers) ||
    !isString(peers.node) ||
    !isString(peers.postgresServer) ||
    !isPlainObject(peers.pg) ||
    !isString(peers.pg.version) ||
    !isString(peers.pg.integrity)
  )
    issues.push("format");
  if (!isPlainObject(closure) || !isString(closure.lockfileSha256) || !isInt(closure.lockfileVersion) || !isString(closure.licenceVerdictRef))
    issues.push("format");
  if (!isPlainObject(schema) || !isStringArray(schema.names) || !isString(schema.migrationHead) || !isString(schema.catalogDigest))
    issues.push("format");
  if (
    !isPlainObject(policy) ||
    !isInt(policy.accessTokenTtlSeconds) ||
    !isInt(policy.maxAccessTokenTtlSeconds) ||
    !isInt(policy.refreshTtlSeconds) ||
    !isInt(policy.authCodeTtlSeconds) ||
    !isInt(policy.jwksPropagationSeconds) ||
    !isInt(policy.verificationSkewSeconds) ||
    !isString(policy.c2RaceLoserPolicy) ||
    !isString(policy.c3PartialWithdrawal)
  )
    issues.push("format");
  if (!isPlainObject(kek) || !isString(kek.providerId) || !isStringArray(kek.versionsSeen) || kek.recoverySource !== "live-schema")
    issues.push("format");
  if (!isString(receipt.startedAt) || !isString(receipt.finishedAt)) issues.push("format");
}

function shapeIssues(receipt: Record<string, unknown>): string[] {
  const issues: string[] = [];
  if (receipt.format !== RECEIPT_FORMAT) issues.push("format");
  if (typeof receipt.admissible !== "boolean") issues.push("admissible");
  const validReasons =
    Array.isArray(receipt.inadmissibleReasons) &&
    receipt.inadmissibleReasons.every((r) => (INADMISSIBLE_REASONS as readonly unknown[]).includes(r));
  if (!validReasons) issues.push("vocabulary");
  if (!integersOnly(receipt)) issues.push("integer");
  validateMetadata(receipt, issues);

  let hasNotCovered = false;
  const cases = Array.isArray(receipt.cases) ? receipt.cases : null;
  if (!cases || cases.length !== CASE_IDS.length) {
    issues.push("cases");
  } else {
    const declared = new Set<unknown>();
    for (const entry of cases) {
      if (!isPlainObject(entry)) {
        issues.push("cases");
        continue;
      }
      declared.add(entry.id);
      if (!(CASE_IDS as readonly unknown[]).includes(entry.id)) {
        issues.push("vocabulary");
        continue;
      }
      if (!(CHECK_RESULTS as readonly unknown[]).includes(entry.result)) issues.push("vocabulary");
      if (!isInt(entry.durationMs) || entry.durationMs < 0) issues.push("format");
      const expectedIds = CASE_CHECK_IDS[entry.id as CaseId];
      const checks = validateChecks(entry.checks, expectedIds, "cases", issues);
      if (checks.length > 0 && entry.result !== expectedCaseResult(checks)) issues.push("cases");
      if (entry.result === "not-covered" || checks.some((c) => c.result === "not-covered")) hasNotCovered = true;
    }
    if (CASE_IDS.some((id) => !declared.has(id))) issues.push("cases");
  }

  const probes = receipt.routeProbes;
  if (!isPlainObject(probes) || (probes.status !== "covered" && probes.status !== "N-A")) {
    issues.push("routes");
  } else if (probes.status === "N-A") {
    if (!isString(probes.reason) || probes.reason.length === 0) issues.push("routes");
  } else {
    const probeChecks = validateChecks(probes.checks, ROUTE_PROBE_IDS, "routes", issues);
    if (probeChecks.some((c) => c.result === "not-covered")) hasNotCovered = true;
  }

  // Derivable admissibility consistency rules (§6).
  if (typeof receipt.admissible === "boolean" && validReasons) {
    const reasonList = receipt.inadmissibleReasons as InadmissibleReason[];
    if (receipt.admissible !== (reasonList.length === 0)) issues.push("admissible");
    if (isPlainObject(receipt.host) && receipt.host.dirty === true && !reasonList.includes("dirty-tree")) {
      issues.push("admissible");
    }
    if (isPlainObject(receipt.suite) && isString(receipt.suite.version) && receipt.suite.version.includes("-") && !reasonList.includes("prerelease-suite")) {
      issues.push("admissible");
    }
    if (hasNotCovered && !reasonList.includes("not-covered-check")) issues.push("admissible");
  }
  return issues;
}

function digestIssue(receipt: Record<string, unknown>): string[] {
  if (typeof receipt.sha256 !== "string") return ["digest"];
  try {
    return receiptDigest(receipt as unknown as ReceiptV1) === receipt.sha256 ? [] : ["digest"];
  } catch {
    return ["format", "digest"];
  }
}

/** Checks shape, closed vocabularies and the digest. */
export function verifyReceiptV1(receipt: unknown): VerifyResult {
  if (!isPlainObject(receipt)) return { ok: false, issues: ["format"] };
  const issues = [...shapeIssues(receipt), ...digestIssue(receipt)];
  return { ok: issues.length === 0, issues: [...new Set(issues)] };
}

export interface PairOptionsV1 {
  sentbaseRoutes: "covered" | "N-A";
}

const FROZEN_POLICY = ["c2RaceLoserPolicy", "c3PartialWithdrawal", "maxAccessTokenTtlSeconds"] as const;

function routesPass(probes: ReceiptV1["routeProbes"]): boolean {
  return probes.status === "covered" && probes.checks.length > 0 && probes.checks.every((check) => check.result === "pass");
}

/** The L0-3 verdict over the sentropic and sentbase receipts (§6). */
export function verifyReceiptPairV1(a: unknown, b: unknown, options: PairOptionsV1): VerifyResult {
  const issues: string[] = [];
  for (const [side, receipt] of [["a", a], ["b", b]] as const) {
    const verdict = verifyReceiptV1(receipt);
    if (!verdict.ok) issues.push(...verdict.issues.map((issue) => `${side}:${issue}`));
    if (verdict.issues.includes("digest")) issues.push("digest");
  }
  if (issues.length > 0 || !isPlainObject(a) || !isPlainObject(b)) {
    return { ok: false, issues: [...new Set(issues)] };
  }
  if (!options || (options.sentbaseRoutes !== "covered" && options.sentbaseRoutes !== "N-A")) {
    return { ok: false, issues: ["routes"] };
  }
  const left = a as unknown as ReceiptV1;
  const right = b as unknown as ReceiptV1;

  const ids = new Set([left.host.id, right.host.id]);
  if (ids.size !== 2 || !ids.has("sentropic-api") || !ids.has("sentbase-gateway")) issues.push("hosts");
  if (left.host.repository === right.host.repository) issues.push("repository");
  if (!left.admissible || !right.admissible) issues.push("admissible");
  if (left.suite.version !== right.suite.version) issues.push("suite");
  if (left.suite.integrity !== right.suite.integrity) issues.push("suite");
  if (left.suite.fixtureDigest !== right.suite.fixtureDigest) issues.push("suite");
  if (left.library.version !== right.library.version) issues.push("library");
  if (left.library.integrity !== right.library.integrity) issues.push("library");
  for (const key of FROZEN_POLICY) {
    if (left.policy[key] !== right.policy[key]) issues.push("frozen");
  }
  for (const receipt of [left, right]) {
    if (receipt.cases.some((entry) => entry.result !== "pass")) issues.push("cases");
    if (receipt.policy.accessTokenTtlSeconds > receipt.policy.maxAccessTokenTtlSeconds) issues.push("frozen");
  }
  const sentropic = left.host.id === "sentropic-api" ? left : right;
  const sentbase = left.host.id === "sentropic-api" ? right : left;
  if (!routesPass(sentropic.routeProbes)) issues.push("routes");
  if (sentbase.routeProbes.status !== options.sentbaseRoutes) issues.push("routes");
  else if (options.sentbaseRoutes === "covered" && !routesPass(sentbase.routeProbes)) issues.push("routes");
  return { ok: issues.length === 0, issues: [...new Set(issues)] };
}
