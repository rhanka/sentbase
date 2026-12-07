import { instantNanos } from "./backup.js";
import type { Profile } from "./config.js";
import { PROFILES } from "./config.js";

/**
 * Acceptance receipt of design §11: one JSON file per run, schema versioned in the package. The receipt
 * is what makes RTO and RPO comparable between runs, so the thresholds live here rather than in prose.
 */

export const RECEIPT_SCHEMA = "sentbase-recovery/receipt/2";

export type TargetReached = "instant" | "end-of-wal" | "latest" | "earlier";

export type PhaseName = "resolve" | "baseDownload" | "extract" | "walFetch" | "replay" | "promote" | "checks";

export type Timings = Record<PhaseName, number>;

export const PHASES: readonly PhaseName[] = [
  "resolve",
  "baseDownload",
  "extract",
  "walFetch",
  "replay",
  "promote",
  "checks",
];

export function emptyTimings(): Timings {
  return { resolve: 0, baseDownload: 0, extract: 0, walFetch: 0, replay: 0, promote: 0, checks: 0 };
}

export interface EndOfWalEvidence {
  baseTimeline: number;
  newestSegmentAt?: string | null;
  heartbeat?: {
    checkedAt: string;
    timeline: number;
    unarchivedBytes: number;
    spoolDepth: number;
  } | null;
}

export interface Receipt {
  schema: string;
  tenant: string;
  cluster: string;
  profile: Profile;
  toolGitSha: string;
  imageDigests: Record<string, string>;
  postgresVersion: string;
  databaseBytes: number;
  base: { backupId: string; ageMinutes: number; bytes: number };
  wal: { segments: number; bytes: number };
  targetTime: string | "latest";
  targetReached: TargetReached;
  /** Required when `targetReached === "end-of-wal"` (S11 idle-period proof). */
  endOfWalEvidence?: EndOfWalEvidence;
  /**
   * Set only when `targetReached === "earlier"`: a WAL gap truncated the chain, so the restore
   * stopped at the end of the continuous chain before the requested target. `gapSegment` names
   * the first missing segment.
   */
  allowEarlier?: boolean;
  gapSegment?: string;
  kid: string | "none";
  bucket: string;
  failureDomain: string;
  timings: Timings;
  rates: Record<PhaseName, number>;
  totals: { phaseMs: number; bytes: number; plaintextBytes: number; ciphertextBytes: number };
  thresholds: { rpoMinutes: number; rtoMinutes: number };
  verdict: "pass" | "fail";
  synthetic: boolean;
  findings: string[];
}

/** Every field the schema promises; `receipt check` reports a missing one rather than guessing. */
export const RECEIPT_FIELDS = [
  "schema",
  "tenant",
  "cluster",
  "profile",
  "toolGitSha",
  "imageDigests",
  "postgresVersion",
  "databaseBytes",
  "base",
  "wal",
  "targetTime",
  "targetReached",
  "kid",
  "bucket",
  "failureDomain",
  "timings",
  "rates",
  "totals",
  "thresholds",
  "verdict",
  "synthetic",
  "findings",
] as const;

/** RTO thresholds of design §11: 2 h standard, 4 h geo. */
export function rtoMinutes(profile: Profile): number {
  return profile === "geo" ? 240 : 120;
}

export function rateMiB(bytes: number, ms: number): number {
  if (bytes <= 0 || ms <= 0) return 0;
  return bytes / 1024 ** 2 / (ms / 1000);
}

export interface ReceiptInput {
  tenant: string;
  cluster: string;
  profile: Profile;
  toolGitSha: string;
  imageDigests: Record<string, string>;
  postgresVersion: string;
  databaseBytes: number;
  base: { backupId: string; ageMinutes: number; bytes: number };
  wal: { segments: number; bytes: number };
  targetTime: string | "latest";
  targetReached: TargetReached;
  endOfWalEvidence?: EndOfWalEvidence;
  allowEarlier?: boolean;
  gapSegment?: string;
  kid: string | "none";
  bucket: string;
  failureDomain: string;
  timings: Timings;
  verdict: "pass" | "fail";
  synthetic?: boolean;
  plaintextBytes?: number;
  ciphertextBytes?: number;
  /**
   * Per-phase byte counts for rates: base download moves ciphertext, extract writes plaintext tar
   * bytes, WAL fetch moves ciphertext. Each falls back to the legacy aggregate when absent, and
   * every other phase reports 0 (no bulk data moves there).
   */
  baseCiphertextBytes?: number;
  extractBytes?: number;
  walCiphertextBytes?: number;
  findings?: string[];
}

export function buildReceipt(input: ReceiptInput): Receipt {
  const rates = emptyTimings() as Record<PhaseName, number>;
  // Only the phases that move bytes have a meaningful rate; the others report zero rather than Infinity.
  rates.baseDownload = rateMiB(input.baseCiphertextBytes ?? input.base.bytes, input.timings.baseDownload);
  rates.extract = rateMiB(input.extractBytes ?? 0, input.timings.extract);
  rates.walFetch = rateMiB(input.walCiphertextBytes ?? input.wal.bytes, input.timings.walFetch);
  const phaseMs = PHASES.reduce((sum, phase) => sum + input.timings[phase], 0);
  return {
    schema: RECEIPT_SCHEMA,
    tenant: input.tenant,
    cluster: input.cluster,
    profile: input.profile,
    toolGitSha: input.toolGitSha,
    imageDigests: input.imageDigests,
    postgresVersion: input.postgresVersion,
    databaseBytes: input.databaseBytes,
    base: input.base,
    wal: input.wal,
    targetTime: input.targetTime,
    targetReached: input.targetReached,
    ...(input.endOfWalEvidence !== undefined ? { endOfWalEvidence: input.endOfWalEvidence } : {}),
    ...(input.allowEarlier !== undefined ? { allowEarlier: input.allowEarlier } : {}),
    ...(input.gapSegment !== undefined ? { gapSegment: input.gapSegment } : {}),
    kid: input.kid,
    bucket: input.bucket,
    failureDomain: input.failureDomain,
    timings: input.timings,
    rates,
    totals: {
      phaseMs,
      bytes: input.base.bytes + input.wal.bytes,
      plaintextBytes: input.plaintextBytes ?? 0,
      ciphertextBytes: input.ciphertextBytes ?? 0,
    },
    thresholds: { rpoMinutes: PROFILES[input.profile].rpoMinutes, rtoMinutes: rtoMinutes(input.profile) },
    verdict: input.verdict,
    synthetic: input.synthetic === true,
    findings: input.findings ?? [],
  };
}

export interface CheckOptions {
  rtoMinutes: number;
}

export interface CheckResult {
  pass: boolean;
  findings: string[];
}

function validEndOfWalEvidence(evidence: unknown, targetNanos: bigint): boolean {
  if (typeof evidence !== "object" || evidence === null || Array.isArray(evidence)) return false;
  const ev = evidence as Record<string, unknown>;
  if (
    typeof ev.baseTimeline !== "number" ||
    !Number.isInteger(ev.baseTimeline) ||
    ev.baseTimeline < 1 ||
    ev.baseTimeline > 0xffff_ffff
  ) {
    return false;
  }
  if (typeof ev.newestSegmentAt === "string") {
    const segNanos = instantNanos(ev.newestSegmentAt);
    if (segNanos !== null && segNanos >= targetNanos) return true;
  }
  if (typeof ev.heartbeat === "object" && ev.heartbeat !== null && !Array.isArray(ev.heartbeat)) {
    const hb = ev.heartbeat as Record<string, unknown>;
    const checkedNanos = typeof hb.checkedAt === "string" ? instantNanos(hb.checkedAt) : null;
    if (
      checkedNanos !== null &&
      checkedNanos >= targetNanos &&
      hb.timeline === ev.baseTimeline &&
      hb.unarchivedBytes === 0 &&
      hb.spoolDepth === 0
    ) {
      return true;
    }
  }
  return false;
}

/** `receipt check`: a receipt passes only on a pass verdict, a met RTO and a reached target. */
export function checkReceipt(receipt: Receipt, options: CheckOptions): CheckResult {
  const findings: string[] = [];
  if (receipt === null || typeof receipt !== "object") return { pass: false, findings: ["receipt is not an object"] };
  if (receipt.schema !== RECEIPT_SCHEMA) {
    findings.push(`schema ${receipt.schema} is not ${RECEIPT_SCHEMA}`);
  }
  for (const field of RECEIPT_FIELDS) {
    if (!(field in receipt)) findings.push(`field ${field} is missing`);
  }
  if (receipt.verdict !== "pass") findings.push(`verdict is ${receipt.verdict}`);

  // A receipt is written by the run it describes, so nothing it asserts about itself may be believed. The
  // profile is looked up rather than trusted, the phase total is recomputed from the timings, and the
  // thresholds must be the ones the profile implies: an inflated `thresholds.rtoMinutes` cannot buy a pass.
  const profile = receipt.profile;
  const knownProfile = typeof profile === "string" && Object.prototype.hasOwnProperty.call(PROFILES, profile);
  if (!knownProfile) {
    findings.push(`profile ${String(profile)} is not a known profile`);
  } else {
    const declared = receipt.thresholds?.rtoMinutes;
    const expected = rtoMinutes(profile);
    if (declared !== expected) {
      findings.push(`thresholds.rtoMinutes is ${String(declared)}, the ${profile} profile allows ${expected}`);
    }
    if (receipt.thresholds?.rpoMinutes !== PROFILES[profile].rpoMinutes) {
      findings.push(`thresholds.rpoMinutes is ${String(receipt.thresholds?.rpoMinutes)}, the ${profile} profile promises ${PROFILES[profile].rpoMinutes}`);
    }
  }

  const timings = receipt.timings ?? ({} as Timings);
  let computedPhaseMs = 0;
  let timedPhases = 0;
  for (const phase of PHASES) {
    const value = timings[phase];
    if (typeof value !== "number" || !Number.isFinite(value) || value < 0) {
      findings.push(`phase ${phase} is ${String(value)}: a phase must be a finite, non-negative number of ms`);
      continue;
    }
    computedPhaseMs += value;
  }
  for (const phase of PHASES) {
    if (typeof timings[phase] === "number" && timings[phase] > 0) timedPhases += 1;
  }
  if (receipt.totals?.phaseMs !== computedPhaseMs) {
    findings.push(`totals.phaseMs is ${String(receipt.totals?.phaseMs)}, the timings add up to ${computedPhaseMs}`);
  }

  const findingsList = receipt.findings;
  if (!Array.isArray(findingsList)) findings.push("findings is not an array");
  else if (findingsList.length > 0) {
    findings.push(`the run recorded ${findingsList.length} finding(s): ${findingsList.slice(0, 3).join("; ")}`);
  }

  const elapsed = timedPhases > 0 ? computedPhaseMs : Infinity;
  if (!(elapsed <= options.rtoMinutes * 60_000)) {
    findings.push(`RTO ${Math.round(computedPhaseMs / 1000)} s exceeds ${options.rtoMinutes} min or no phase was timed`);
  }
  // A gap-truncated restore never borrows another outcome: `earlier` is the only outcome that may
  // carry `allowEarlier`/`gapSegment`, and it must carry both with a well-formed segment name.
  if (receipt.targetReached === "earlier") {
    if (receipt.allowEarlier !== true) {
      findings.push(`targetReached is "earlier" without allowEarlier: true`);
    }
    if (typeof receipt.gapSegment !== "string" || !/^[0-9A-F]{24}$/.test(receipt.gapSegment)) {
      findings.push(`targetReached is "earlier" without a well-formed gapSegment naming the first missing segment`);
    }
  } else {
    if (receipt.allowEarlier === true || receipt.gapSegment !== undefined) {
      findings.push(`targetReached is ${String(receipt.targetReached)} but the receipt carries gap-truncation fields`);
    }
  }
  if (receipt.targetTime === "latest") {
    if (receipt.targetReached !== "latest" && receipt.targetReached !== "earlier") {
      findings.push(`targetTime is "latest" but targetReached is ${String(receipt.targetReached)}`);
    }
  } else if (typeof receipt.targetTime === "string") {
    const targetNanos = instantNanos(receipt.targetTime);
    if (targetNanos === null) {
      findings.push(`targetTime ${receipt.targetTime} is neither "latest" nor an RFC 3339 instant`);
    } else if (receipt.targetReached === "instant") {
      // Exact instant reached.
    } else if (receipt.targetReached === "end-of-wal") {
      if (!validEndOfWalEvidence(receipt.endOfWalEvidence, targetNanos)) {
        findings.push(
          `targetReached is "end-of-wal" without valid archive-extent evidence covering ${receipt.targetTime}`,
        );
      }
    } else if (receipt.targetReached !== "earlier") {
      findings.push(`targetTime ${receipt.targetTime} is incompatible with targetReached ${String(receipt.targetReached)}`);
    }
  } else {
    findings.push(`targetTime ${String(receipt.targetTime)} is neither "latest" nor an RFC 3339 instant`);
  }
  if (timings.checks === undefined || typeof timings.checks !== "number" || timings.checks <= 0) {
    findings.push("the check phase was not timed: the restore did not complete");
  }
  return { pass: findings.length === 0, findings };
}
