import { contiguity, lastRestorableInstant, parseSegment } from "./analysis.js";

/** Exit codes of `verify` (design §5, §8). */
export type VerifyLevel = 0 | 1 | 2 | 3;

export interface Heartbeat {
  checkedAt: string;
  timeline: number;
  currentInsertLsn: string;
  lastArchivedSeg: string | null;
  lastArchivedAt: string | null;
  unarchivedBytes: number;
  spoolDepth: number;
  oldestSpoolFileAgeSeconds: number;
  spoolFreeBytes: number;
  degradedTargets: string[];
}

export interface PartRecord {
  name: string;
  plaintextBytes: number;
  ciphertextBytes: number;
  sha256: string;
}

/** `base/<backupId>/backup.json`, cleartext, no row data (design §4). */
export interface BaseBackupRecord {
  backupId: string;
  systemIdentifier: string;
  timeline: number;
  walSegmentSize: number;
  startLsn: string;
  stopLsn: string;
  startSeg: string;
  stopSeg: string;
  startTime: string;
  stopTime: string;
  uncompressedBytes: number;
  parts: PartRecord[];
  kid: string | null;
  toolVersion: string;
}

export interface ListEntry {
  name: string;
  bytes: number;
  lastModified: string;
}

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;

/**
 * Design §5 "Freshness". The heartbeat is what separates "idle and fully archived" from "archiver
 * stopped", so an idle database stays at level 0 however old its newest segment is.
 */
export function freshnessLevel(input: {
  heartbeat: Heartbeat | null;
  newestSegmentAt: string | null;
  now: number;
  rpoMinutes: number;
}): VerifyLevel {
  const { heartbeat, newestSegmentAt, now, rpoMinutes } = input;
  if (!heartbeat) return 3;
  const checkedAge = (now - Date.parse(heartbeat.checkedAt)) / MINUTE;
  if (checkedAge > rpoMinutes) return 3;
  const idleClean =
    checkedAge < 5 && heartbeat.unarchivedBytes === 0 && heartbeat.spoolDepth === 0;
  if (idleClean) return 0;
  const candidates = [checkedAge];
  if (heartbeat.oldestSpoolFileAgeSeconds > 0) {
    candidates.push(heartbeat.oldestSpoolFileAgeSeconds / 60);
  }
  if (heartbeat.unarchivedBytes > 0 && newestSegmentAt) {
    candidates.push((now - Date.parse(newestSegmentAt)) / MINUTE);
  }
  const lag = Math.max(...candidates);
  if (lag > rpoMinutes) return 3;
  if (lag > 10) return 2;
  return 0;
}

/**
 * Design §5 "Base coverage and age": the newest complete base is level 3 past twice its interval, level 2
 * past the interval plus a two-hour grace; an incomplete newest base is level 3.
 */
export function baseAgeLevel(input: {
  ageMs: number | null;
  intervalMs: number;
  complete: boolean;
}): VerifyLevel {
  const { ageMs, intervalMs, complete } = input;
  if (!complete || ageMs === null) return 3;
  if (ageMs > 2 * intervalMs) return 3;
  if (ageMs > intervalMs + 2 * HOUR) return 2;
  return 0;
}

export interface TargetListing {
  name: string;
  required: boolean;
  /** Every object of the prefix, bucket-relative. */
  objects: ListEntry[];
  heartbeat: Heartbeat | null;
}

export interface BasePrefix {
  backupId: string;
  /** null when `backup.json` is missing or unreadable. */
  record: BaseBackupRecord | null;
  hasCompletionMarker: boolean;
  oldestLastModified: string | null;
}

export interface Finding {
  check: string;
  level: VerifyLevel;
  detail: string;
}

export interface TargetReport {
  target: string;
  required: boolean;
  level: VerifyLevel;
  findings: Finding[];
  lastRestorableInstant: string | null;
  newestBase: { backupId: string; ageMinutes: number } | null;
}

/** Object keys of the archive layout (design §3.3), bucket-relative under `<tenant>/<cluster>/v1/`. */
export function objectPrefix(tenant: string, cluster: string): string {
  return `${tenant}/${cluster}/v1/`;
}

export function fenceKey(prefix: string): string {
  return `${prefix}fence/`;
}

export function walKey(prefix: string, name: string): string {
  const parsed = parseSegment(name, 16 * 1024 * 1024) ?? null;
  const timeline = parsed ? parsed.timeline : Number.parseInt(name.slice(0, 8), 16);
  const hex = timeline.toString(16).toUpperCase().padStart(8, "0");
  return `${prefix}wal/${hex}/${name}.zst.sbenc`;
}

/**
 * Shallow `verify` for one target: fence, contiguity, base coverage and age, freshness, incomplete bases
 * (design §5). An optional target is capped at level 2 because recovery does not depend on it.
 */
export function verifyTarget(input: {
  target: TargetListing;
  tenant: string;
  cluster: string;
  systemIdentifier: string;
  profileBaseIntervalMs: number;
  rpoMinutes: number;
  now: number;
  bases: BasePrefix[];
  expectedSystemIdentifier?: string;
}): TargetReport {
  const prefix = objectPrefix(input.tenant, input.cluster);
  const findings: Finding[] = [];
  const cap = (level: VerifyLevel): VerifyLevel => (input.target.required ? level : (Math.min(level, 2) as VerifyLevel));

  const fenceEntries = input.target.objects.filter((entry) => entry.name.startsWith(fenceKey(prefix)));
  const expectedFence = `${fenceKey(prefix)}${input.systemIdentifier}-`;
  const fence = fenceEntries.length === 1 ? fenceEntries[0]!.name : null;
  if (!fence || !fence.startsWith(expectedFence)) {
    findings.push({
      check: "fence",
      level: 3,
      detail:
        fenceEntries.length === 0
          ? "no fence object: run init"
          : fenceEntries.length > 1
            ? `${fenceEntries.length} fence objects: one timeline per prefix`
            : `fence ${fence} does not match ${expectedFence}<timeline>`,
    });
  }

  const basePrefixes = input.bases;
  const complete = basePrefixes.filter((base) => base.record !== null && base.hasCompletionMarker);
  const newest = complete
    .map((base) => ({ base, stopTime: Date.parse(base.record!.stopTime) }))
    .sort((a, b) => b.stopTime - a.stopTime)[0];

  if (!newest) {
    findings.push({ check: "base", level: 3, detail: "no complete base backup" });
  } else {
    const ageMs = input.now - newest.stopTime;
    const level = baseAgeLevel({ ageMs, intervalMs: input.profileBaseIntervalMs, complete: true });
    if (level !== 0) {
      findings.push({
        check: "base-age",
        level,
        detail: `newest complete base is ${Math.round(ageMs / MINUTE)} min old`,
      });
    }
  }
  for (const base of basePrefixes) {
    if (base.record !== null && base.hasCompletionMarker) continue;
    const ageMs = base.oldestLastModified === null ? Infinity : input.now - Date.parse(base.oldestLastModified);
    if (ageMs > 24 * HOUR) {
      findings.push({
        check: "incomplete-base",
        level: 2,
        detail: `${base.backupId} has no completion marker and is older than 24 h`,
      });
    }
  }

  let lastInstant: string | null = null;
  const baseRecord = newest?.base.record ?? null;
  if (baseRecord) {
    const timeline = baseRecord.timeline;
    const walPrefix = `${prefix}wal/`;
    const walObjects: string[] = [];
    for (const entry of input.target.objects) {
      if (!entry.name.startsWith(walPrefix)) continue;
      const relative = entry.name.slice(walPrefix.length);
      const slash = relative.indexOf("/");
      if (slash <= 0) continue;
      walObjects.push(relative.slice(slash + 1).replace(/\.zst\.sbenc$/, ""));
    }
    const result = contiguity({
      names: walObjects,
      timeline,
      walSegmentSize: baseRecord.walSegmentSize,
      from: BigInt(baseRecord.startSeg),
      // `pg_basebackup -X none`: the base cannot reach consistency without the WAL through `stopSeg`.
      through: BigInt(baseRecord.stopSeg),
    });
    if (result.foreignTimeline.length) {
      findings.push({
        check: "timeline",
        level: 3,
        detail: `${result.foreignTimeline.length} object(s) under another timeline directory`,
      });
    }
    if (result.missing.length) {
      const missing = result.missing
        .map((index) => index.toString())
        .slice(0, 10)
        .join(",");
      findings.push({
        check: "contiguity",
        level: 3,
        detail: `missing segment index(es) ${missing}${result.missingTruncated ? "…" : ""}`,
      });
    }
    lastInstant = lastRestorableInstant(result, timeline, baseRecord.walSegmentSize);
  }

  const newestSegmentAt =
    input.target.objects
      .filter((entry) => /(?:[0-9A-F]{24})\.zst\.sbenc$/.test(entry.name))
      .map((entry) => entry.lastModified)
      .sort()
      .pop() ?? null;
  const fresh = freshnessLevel({
    heartbeat: input.target.heartbeat,
    newestSegmentAt,
    now: input.now,
    rpoMinutes: input.rpoMinutes,
  });
  if (fresh !== 0) {
    findings.push({
      check: "freshness",
      level: fresh,
      detail: input.target.heartbeat
        ? `archiver last checked at ${input.target.heartbeat.checkedAt}`
        : "no status/archiver.json heartbeat",
    });
  }

  const level = cap(Math.max(0, ...findings.map((finding) => finding.level)) as VerifyLevel);
  return {
    target: input.target.name,
    required: input.target.required,
    level,
    findings: input.target.required ? findings : findings.map((f) => ({ ...f, level: cap(f.level) })),
    lastRestorableInstant: lastInstant,
    newestBase: newest
      ? { backupId: newest.base.backupId, ageMinutes: Math.round((input.now - newest.stopTime) / MINUTE) }
      : null,
  };
}

/** Exit code of `verify`: the worst level across targets (design §5). */
export function worstLevel(reports: readonly TargetReport[]): VerifyLevel {
  return Math.max(0, ...reports.map((report) => report.level)) as VerifyLevel;
}
