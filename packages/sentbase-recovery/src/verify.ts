import { contiguity, formatMissingRanges, formatSegment, parseLsn, parseSegment } from "./analysis.js";
import { instantNanos } from "./backup.js";
import { parseFence } from "./fence.js";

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

const SEGMENT_NAME_RE = /^[0-9A-F]{24}$/;

/** Strict validator for `status/archiver.json` so a malformed heartbeat becomes a level-3 finding, never a crash. */
export function parseHeartbeat(raw: unknown): Heartbeat {
  if (typeof raw !== "object" || raw === null || Array.isArray(raw)) {
    throw new Error("heartbeat is not a JSON object");
  }
  const obj = raw as Record<string, unknown>;
  if (typeof obj.checkedAt !== "string" || instantNanos(obj.checkedAt) === null) {
    throw new Error("heartbeat.checkedAt is not an RFC 3339 instant");
  }
  if (
    typeof obj.timeline !== "number" ||
    !Number.isInteger(obj.timeline) ||
    obj.timeline < 1 ||
    obj.timeline > 0xffff_ffff
  ) {
    throw new Error("heartbeat.timeline is not a valid 32-bit timeline integer");
  }
  if (typeof obj.currentInsertLsn !== "string") {
    throw new Error("heartbeat.currentInsertLsn is missing");
  }
  parseLsn(obj.currentInsertLsn);
  if (obj.lastArchivedSeg !== null) {
    if (typeof obj.lastArchivedSeg !== "string" || !SEGMENT_NAME_RE.test(obj.lastArchivedSeg)) {
      throw new Error("heartbeat.lastArchivedSeg is not a 24-hex segment name or null");
    }
  }
  if (obj.lastArchivedAt !== null) {
    if (typeof obj.lastArchivedAt !== "string" || instantNanos(obj.lastArchivedAt) === null) {
      throw new Error("heartbeat.lastArchivedAt is not an RFC 3339 instant or null");
    }
  }
  for (const field of [
    "unarchivedBytes",
    "spoolDepth",
    "oldestSpoolFileAgeSeconds",
    "spoolFreeBytes",
  ] as const) {
    const val = obj[field];
    if (typeof val !== "number" || !Number.isFinite(val) || val < 0) {
      throw new Error(`heartbeat.${field} is not a finite non-negative number`);
    }
  }
  if (!Array.isArray(obj.degradedTargets) || !obj.degradedTargets.every((item) => typeof item === "string")) {
    throw new Error("heartbeat.degradedTargets is not a string array");
  }
  return {
    checkedAt: obj.checkedAt,
    timeline: obj.timeline,
    currentInsertLsn: obj.currentInsertLsn,
    lastArchivedSeg: obj.lastArchivedSeg as string | null,
    lastArchivedAt: obj.lastArchivedAt as string | null,
    unarchivedBytes: obj.unarchivedBytes as number,
    spoolDepth: obj.spoolDepth as number,
    oldestSpoolFileAgeSeconds: obj.oldestSpoolFileAgeSeconds as number,
    spoolFreeBytes: obj.spoolFreeBytes as number,
    degradedTargets: obj.degradedTargets as string[],
  };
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

/** Timestamp in ms, or null when the timestamp is absent or unparsable. */
function parseInstant(text: string | null): number | null {
  if (text === null) return null;
  const value = Date.parse(text);
  return Number.isNaN(value) ? null : value;
}

/** Age in minutes, or null when the timestamp is absent or unparsable. */
function ageMinutes(text: string | null, now: number): number | null {
  const instant = parseInstant(text);
  return instant === null ? null : (now - instant) / MINUTE;
}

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
  // An unparsable heartbeat timestamp must not read as "just checked": nothing can be proven.
  const checkedAge = ageMinutes(heartbeat.checkedAt, now);
  if (checkedAge === null) return 3;
  if (checkedAge > rpoMinutes) return 3;
  const idleClean =
    checkedAge < 5 && heartbeat.unarchivedBytes === 0 && heartbeat.spoolDepth === 0;
  if (idleClean) return 0;
  const candidates = [checkedAge];
  if (heartbeat.oldestSpoolFileAgeSeconds > 0) {
    candidates.push(heartbeat.oldestSpoolFileAgeSeconds / 60);
  }
  if (heartbeat.unarchivedBytes > 0) {
    // Unarchived bytes with no WAL object at all means the bucket kept nothing: that is not "lag 0".
    const newest = ageMinutes(newestSegmentAt, now);
    candidates.push(newest === null ? Number.POSITIVE_INFINITY : newest);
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
  /** Non-null when `status/archiver.json` was present but failed strict validation. */
  heartbeatError?: string | null;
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
  lastContiguousSegment: string | null;
  /** Upload time of `lastContiguousSegment`: an upper bound, never the instant of a replayed commit. */
  lastContiguousSegmentUploadedAt: string | null;
  newestBase: { backupId: string; ageMinutes: number } | null;
}

/** DNS-label shape of a tenant or cluster slug: lower case, no `/`, no `..`, never empty. */
const SLUG_RE = /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/;
/** A WAL object that can live in the archive: segment, timeline history, or `.backup` label. */
const WAL_OBJECT_RE = /^[0-9A-F]{24}$|^[0-9A-F]{8}\.history$|^[0-9A-F]{24}\.[0-9A-F]{8}\.backup$/;

/** Object keys of the archive layout (design §3.3), bucket-relative under `<tenant>/<cluster>/v1/`. */
export function objectPrefix(tenant: string, cluster: string): string {
  for (const [label, value] of [["tenant", tenant], ["cluster", cluster]] as const) {
    if (!SLUG_RE.test(value)) {
      // A `/` or `..` here would build a key outside this tenant's prefix, so it is refused at the source.
      throw new Error(`invalid ${label} slug ${JSON.stringify(value)}`);
    }
  }
  return `${tenant}/${cluster}/v1/`;
}

export function fenceKey(prefix: string): string {
  return `${prefix}fence/`;
}

export function walKey(prefix: string, name: string): string {
  // Design §3.3: segments and `.backup` labels live under `wal/<8-hex tli>/`, while `<8-hex tli>.history`
  // lives directly under `wal/<8-hex tli>.history.zst.sbenc`.
  if (!WAL_OBJECT_RE.test(name)) throw new Error(`invalid WAL object name ${JSON.stringify(name)}`);
  if (name.endsWith(".history")) return `${prefix}wal/${name}.zst.sbenc`;
  return `${prefix}wal/${name.slice(0, 8)}/${name}.zst.sbenc`;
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

  const identity = input.expectedSystemIdentifier ?? input.systemIdentifier;
  const fencePrefix = fenceKey(prefix);
  const fenceEntries = input.target.objects.filter((entry) => entry.name.startsWith(fencePrefix));
  let parsedFence: ReturnType<typeof parseFence> = null;
  if (fenceEntries.length !== 1) {
    findings.push({
      check: "fence",
      level: 3,
      detail:
        fenceEntries.length === 0
          ? "no fence object: run init"
          : `${fenceEntries.length} fence objects: one timeline per prefix`,
    });
  } else {
    const rel = fenceEntries[0]!.name.slice(fencePrefix.length);
    if (!rel || rel.includes("/")) {
      findings.push({
        check: "fence",
        level: 3,
        detail: `fence entry ${fenceEntries[0]!.name} is not a direct child of fence/`,
      });
    } else {
      parsedFence = parseFence(rel);
      if (!parsedFence) {
        findings.push({
          check: "fence",
          level: 3,
          detail: `fence ${fenceEntries[0]!.name} is malformed`,
        });
      } else if (parsedFence.systemIdentifier !== identity) {
        findings.push({
          check: "fence",
          level: 3,
          detail: `fence ${fenceEntries[0]!.name} names system identifier ${parsedFence.systemIdentifier}, expected ${identity}`,
        });
      }
    }
  }

  const basePrefixes = input.bases;
  const completeOrdered = basePrefixes
    .filter((base) => base.record !== null && base.hasCompletionMarker)
    .map((base) => ({ base, stopTime: Date.parse(base.record!.stopTime) }))
    .sort((a, b) => {
      if (Number.isNaN(a.stopTime) && Number.isNaN(b.stopTime)) return 0;
      if (Number.isNaN(a.stopTime)) return 1;
      if (Number.isNaN(b.stopTime)) return -1;
      return b.stopTime - a.stopTime;
    });
  const newest = completeOrdered[0];
  const baseRecord = newest?.base.record ?? null;

  const present = new Map(input.target.objects.map((entry) => [entry.name, entry] as const));
  for (let i = 0; i < completeOrdered.length; i++) {
    const entry = completeOrdered[i]!;
    const rec = entry.base.record!;
    const isNewest = i === 0;
    if (rec.backupId !== entry.base.backupId) {
      findings.push({
        check: "base-id",
        level: 3,
        detail: `base/${entry.base.backupId}/backup.json declares backupId ${rec.backupId}`,
      });
    }
    if (rec.systemIdentifier !== identity) {
      findings.push({
        check: "system-identifier",
        level: 3,
        detail: `${entry.base.backupId} was taken from system identifier ${rec.systemIdentifier}, expected ${identity}`,
      });
    }
    if (parsedFence !== null && parsedFence.timeline !== rec.timeline) {
      findings.push({
        check: "fence-timeline",
        level: 3,
        detail: `fence names timeline ${parsedFence.timeline}, base ${entry.base.backupId} is ${rec.timeline}`,
      });
    }
    if (baseRecord && rec.walSegmentSize !== baseRecord.walSegmentSize) {
      findings.push({
        check: "base",
        level: 3,
        detail: `base ${entry.base.backupId} walSegmentSize ${rec.walSegmentSize} disagrees with newest base ${baseRecord.walSegmentSize}`,
      });
    }

    const missingParts: string[] = [];
    const wrongSizes: string[] = [];
    for (const part of rec.parts) {
      const name = `${prefix}base/${entry.base.backupId}/${part.name}`;
      const listed = present.get(name);
      if (!listed) {
        missingParts.push(part.name);
        continue;
      }
      if (listed.bytes !== part.ciphertextBytes) {
        wrongSizes.push(`${part.name} (${listed.bytes} != ${part.ciphertextBytes})`);
      }
    }
    if (missingParts.length || wrongSizes.length) {
      findings.push({
        check: "base-parts",
        level: isNewest ? 3 : 2,
        detail:
          missingParts.length > 0
            ? `base ${entry.base.backupId}: ${missingParts.length} part(s) missing from the target: ${missingParts.slice(0, 5).join(",")}`
            : `base ${entry.base.backupId}: part size mismatch: ${wrongSizes.slice(0, 5).join(",")}`,
      });
    }
  }

  if (baseRecord && input.target.heartbeat && input.target.heartbeat.timeline !== baseRecord.timeline) {
    findings.push({
      check: "heartbeat-timeline",
      level: 3,
      detail: `heartbeat says timeline ${input.target.heartbeat.timeline}, newest base is ${baseRecord.timeline}`,
    });
  }

  if (!newest) {
    findings.push({ check: "base", level: 3, detail: "no complete base backup" });
  } else {
    // A base whose stopTime is unparsable has no provable age: it is not "fresh".
    const ageMs = parseInstant(baseRecord!.stopTime) === null ? null : input.now - newest.stopTime;
    const level = baseAgeLevel({ ageMs, intervalMs: input.profileBaseIntervalMs, complete: true });
    if (level !== 0) {
      findings.push({
        check: "base-age",
        level,
        detail:
          ageMs === null
            ? `newest complete base has an unparsable stopTime ${baseRecord!.stopTime}`
            : `newest complete base is ${Math.round(ageMs / MINUTE)} min old`,
      });
    }
  }
  for (const base of basePrefixes) {
    if (base.record !== null && base.hasCompletionMarker) continue;
    const ageMs = ageMinutes(base.oldestLastModified, input.now);
    // An unparsable listing timestamp cannot prove the base is recent: fail closed at the same level.
    // `ageMinutes` returns minutes, so the 24 h grace is 24 * 60 minutes.
    if (ageMs === null || ageMs > 24 * 60) {
      findings.push({
        check: "incomplete-base",
        level: 2,
        detail: `${base.backupId} has no completion marker and is older than 24 h`,
      });
    }
  }

  let lastContiguousSeg: string | null = null;
  let lastInstant: string | null = null;
  if (baseRecord) {
    const timeline = parsedFence ? parsedFence.timeline : baseRecord.timeline;
    const walPrefix = `${prefix}wal/`;
    const walObjects: string[] = [];
    const foreignWal: string[] = [];
    const malformedWal: string[] = [];
    const emptyWal: string[] = [];
    const segmentLastModified = new Map<bigint, string>();
    const TIMELINE_DIR_RE = /^[0-9a-fA-F]{8}$/;

    for (const entry of input.target.objects) {
      if (!entry.name.startsWith(walPrefix)) continue;
      const relative = entry.name.slice(walPrefix.length);
      const parts = relative.split("/");
      // Design §3.3: `wal/<8-hex tli>.history.zst.sbenc` is a direct child of `wal/`.
      if (parts.length === 1 && /^[0-9A-F]{8}\.history\.zst\.sbenc$/.test(parts[0]!)) {
        const histTimeline = Number.parseInt(parts[0]!.slice(0, 8), 16);
        if (histTimeline !== timeline) {
          foreignWal.push(relative);
        }
        continue;
      }
      if (parts.length !== 2 || !TIMELINE_DIR_RE.test(parts[0]!) || !parts[1]!.endsWith(".zst.sbenc")) {
        malformedWal.push(relative);
        continue;
      }
      const dirTimeline = Number.parseInt(parts[0]!, 16);
      const name = parts[1]!.slice(0, -".zst.sbenc".length);
      if (!WAL_OBJECT_RE.test(name) || name.endsWith(".history")) {
        malformedWal.push(relative);
        continue;
      }
      const nameTimeline = Number.parseInt(name.slice(0, 8), 16);
      if (dirTimeline !== timeline || nameTimeline !== dirTimeline) {
        foreignWal.push(relative);
        continue;
      }
      const parsed = parseSegment(name, baseRecord.walSegmentSize);
      if (parsed !== null) {
        walObjects.push(name);
        segmentLastModified.set(parsed.index, entry.lastModified);
        if (entry.bytes === 0) emptyWal.push(name);
      }
    }

    const minStartSeg = completeOrdered.reduce((min, item) => {
      const start = BigInt(item.base.record!.startSeg);
      return start < min ? start : min;
    }, BigInt(baseRecord.startSeg));
    let oldestConsistentStop: bigint | null = null;
    for (const item of completeOrdered) {
      const start = BigInt(item.base.record!.startSeg);
      const stop = BigInt(item.base.record!.stopSeg);
      if (start === minStartSeg && (oldestConsistentStop === null || stop < oldestConsistentStop)) {
        oldestConsistentStop = stop;
      }
    }
    const maxStopSeg = completeOrdered.reduce((max, item) => {
      const stop = BigInt(item.base.record!.stopSeg);
      return stop > max ? stop : max;
    }, BigInt(baseRecord.stopSeg));

    // `pg_basebackup -X none`: the base cannot reach consistency without the WAL through `stopSeg`, and
    // the tail is only restorable through the last segment the archiver reported (`heartbeat.lastArchivedSeg`).
    const lastArchived = input.target.heartbeat?.lastArchivedSeg ?? null;
    let archivedSeg: bigint | null = null;
    if (lastArchived !== null) {
      const parsedLast = parseSegment(lastArchived, baseRecord.walSegmentSize);
      if (parsedLast === null) {
        findings.push({
          check: "heartbeat-segment",
          level: 3,
          detail: `heartbeat lastArchivedSeg ${lastArchived} is not a valid WAL segment for segment size ${baseRecord.walSegmentSize}`,
        });
      } else if (parsedLast.timeline !== timeline) {
        findings.push({
          check: "heartbeat-segment",
          level: 3,
          detail: `heartbeat lastArchivedSeg ${lastArchived} is on timeline ${parsedLast.timeline}, expected ${timeline}`,
        });
      } else {
        archivedSeg = parsedLast.index;
      }
    }
    const through = archivedSeg !== null && archivedSeg > maxStopSeg ? archivedSeg : maxStopSeg;
    const result = contiguity({
      names: walObjects,
      timeline,
      walSegmentSize: baseRecord.walSegmentSize,
      from: minStartSeg,
      through,
    });
    const totalForeign = foreignWal.length + result.foreignTimeline.length;
    if (totalForeign > 0) {
      findings.push({
        check: "timeline",
        level: 3,
        detail: `${totalForeign} object(s) under another or mismatched timeline directory`,
      });
    }
    if (malformedWal.length > 0) {
      findings.push({
        check: "wal-layout",
        level: 3,
        detail: `${malformedWal.length} malformed or nested object(s) under wal/: ${malformedWal.slice(0, 5).join(",")}`,
      });
    }
    if (result.missing.length) {
      const ranges = formatMissingRanges(result.missing, timeline, baseRecord.walSegmentSize);
      findings.push({
        check: "contiguity",
        level: 3,
        detail: `missing segment(s) ${ranges}${result.missingTruncated ? "…" : ""}`,
      });
    } else if (result.lastSegment === null) {
      // No WAL object at all: the base alone cannot be replayed, so this is never a clean target.
      findings.push({
        check: "contiguity",
        level: 3,
        detail: "no WAL segment of this timeline is present",
      });
    } else if (result.lastSegment < maxStopSeg) {
      findings.push({
        check: "contiguity",
        level: 3,
        detail: `WAL ends at index ${result.lastSegment} but the base needs ${maxStopSeg} (-X none)`,
      });
    }
    if (emptyWal.length) {
      findings.push({
        check: "wal-size",
        level: 3,
        detail: `${emptyWal.length} WAL object(s) of zero bytes: ${emptyWal.slice(0, 5).join(",")}`,
      });
    }
    if (
      result.lastContiguous !== null &&
      oldestConsistentStop !== null &&
      result.lastContiguous >= oldestConsistentStop
    ) {
      lastContiguousSeg = formatSegment(timeline, result.lastContiguous, baseRecord.walSegmentSize);
      lastInstant = segmentLastModified.get(result.lastContiguous) ?? null;
    }
  }

  const newestSegmentAt =
    input.target.objects
      .filter((entry) => /(?:[0-9A-F]{24})\.zst\.sbenc$/.test(entry.name))
      .map((entry) => entry.lastModified)
      .sort()
      .pop() ?? null;
  if (input.target.heartbeatError) {
    findings.push({
      check: "heartbeat",
      level: 3,
      detail: `malformed status/archiver.json heartbeat: ${input.target.heartbeatError}`,
    });
  }
  if (input.target.heartbeat?.degradedTargets.includes(input.target.name)) {
    // The archiver itself said this target is not receiving WAL: a replica nobody proves is level 3.
    findings.push({
      check: "degraded",
      level: 3,
      detail: `the archiver reports ${input.target.name} degraded`,
    });
  }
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
  const newestAge = baseRecord === null ? null : ageMinutes(baseRecord.stopTime, input.now);
  return {
    target: input.target.name,
    required: input.target.required,
    level,
    findings: input.target.required ? findings : findings.map((f) => ({ ...f, level: cap(f.level) })),
    lastContiguousSegment: lastContiguousSeg,
    lastContiguousSegmentUploadedAt: lastInstant,
    newestBase:
      newest && newestAge !== null
        ? { backupId: newest.base.backupId, ageMinutes: Math.round(newestAge) }
        : null,
  };
}

/** Exit code of `verify`: the worst level across targets (design §5). */
export function worstLevel(reports: readonly TargetReport[]): VerifyLevel {
  return Math.max(0, ...reports.map((report) => report.level)) as VerifyLevel;
}
