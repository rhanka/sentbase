import { parseSegment } from "./analysis.js";
import type { BaseBackupRecord, ListEntry } from "./verify.js";

/**
 * `prune` of design §3.5 and §8: dry-run by default, and never removes WAL at or after the `startSeg` of the
 * oldest retained complete base backup. Retention itself stays the provider mechanism received in lot 0.2;
 * this command only removes what is provably unreachable.
 */

const HOUR = 3600_000;

export interface PrunePlan {
  prefix: string;
  apply: boolean;
  removals: string[];
  kept: string[];
  reasons: Record<string, string>;
}

export interface PruneInput {
  prefix: string;
  objects: readonly ListEntry[];
  /** Complete bases only, as `verify` reads them. */
  records: readonly BaseBackupRecord[];
  /** How many complete bases to keep. */
  retention: number;
  now: number;
}

interface Candidates {
  bases: { backupId: string; entries: ListEntry[]; complete: boolean }[];
  wal: ListEntry[];
  probes: ListEntry[];
  other: ListEntry[];
}

function backupIdOf(prefix: string, name: string): string | null {
  const rest = name.startsWith(`${prefix}base/`) ? name.slice(`${prefix}base/`.length) : null;
  if (!rest) return null;
  const slash = rest.indexOf("/");
  return slash > 0 ? rest.slice(0, slash) : null;
}

/** Splits a listing into the three groups a prune decision needs. */
export function pruneCandidates(prefix: string, objects: readonly ListEntry[]): Candidates {
  const bases = new Map<string, ListEntry[]>();
  const wal: ListEntry[] = [];
  const probes: ListEntry[] = [];
  const other: ListEntry[] = [];
  for (const entry of objects) {
    const backupId = backupIdOf(prefix, entry.name);
    if (backupId !== null) {
      const list = bases.get(backupId) ?? [];
      list.push(entry);
      bases.set(backupId, list);
      continue;
    }
    if (entry.name.startsWith(`${prefix}wal/`)) wal.push(entry);
    else if (entry.name.startsWith(`${prefix}probes/`)) probes.push(entry);
    else other.push(entry);
  }
  return {
    bases: [...bases.entries()].map(([backupId, entries]) => ({
      backupId,
      entries,
      complete: entries.some((entry) => entry.name.endsWith("/backup.json.sbenc")),
    })),
    wal,
    probes,
    other,
  };
}

/**
 * Design §3.5: an incomplete `base/<id>/` is removed only when every object under it is older than 24 h, and
 * so are probes. WAL below the oldest retained base's `startSeg` is unreachable and goes; anything at or
 * above it is the recovery window and stays.
 */
export function planPrune(input: PruneInput): PrunePlan {
  const { prefix, records, retention, now } = input;
  const candidates = pruneCandidates(prefix, input.objects);
  const removals: string[] = [];
  const kept: string[] = [];
  const reasons: Record<string, string> = {};

  const ordered = [...records].sort((a, b) => Date.parse(b.stopTime) - Date.parse(a.stopTime));
  const retained = ordered.slice(0, Math.max(1, retention));
  const dropped = ordered.slice(Math.max(1, retention));
  for (const record of dropped) {
    for (const entry of input.objects) {
      if (backupIdOf(prefix, entry.name) === record.backupId) {
        removals.push(entry.name);
        reasons[entry.name] = `base ${record.backupId} is beyond the retention of ${retention}`;
      }
    }
  }

  for (const base of candidates.bases) {
    if (base.complete) continue;
    if (ordered.some((record) => record.backupId === base.backupId)) continue;
    const oldest = base.entries.reduce((min, entry) => Math.min(min, Date.parse(entry.lastModified)), Infinity);
    if (now - oldest > 24 * HOUR) {
      for (const entry of base.entries) {
        removals.push(entry.name);
        reasons[entry.name] = `incomplete base ${base.backupId} is older than 24 h`;
      }
    }
  }

  const floor = retained.reduce<bigint | null>((min, record) => {
    if (!/^[0-9A-Fa-f]{24}$/.test(record.startSeg)) return min;
    const value = BigInt(`0x${record.startSeg}`);
    if (min === null || value < min) return value;
    return min;
  }, null);
  // The global segment index depends on the cluster's WAL segment size: reading the file name with a fixed
  // 4096 segments per log file is only right for 1 MiB segments, and the standard 16 MiB size has 256. A
  // `.history` file carries no numeric position at all, so it is never proved unreachable and stays.
  const walSegmentSize = retained.find((record) => Number.isInteger(record.walSegmentSize))?.walSegmentSize ?? null;
  for (const entry of candidates.wal) {
    const name = entry.name.slice(entry.name.lastIndexOf("/") + 1).replace(/\.zst\.sbenc$/, "");
    const parsed = walSegmentSize === null ? null : parseSegment(name, walSegmentSize);
    if (parsed === null) {
      kept.push(entry.name);
      reasons[entry.name] = "non-segment WAL file carries no position to compare: kept";
      continue;
    }
    if (floor === null) {
      kept.push(entry.name);
      reasons[entry.name] = "no retained base backup yet: nothing is provably unreachable";
      continue;
    }
    if (parsed.index < floor) {
      removals.push(entry.name);
      reasons[entry.name] = `segment lies before the oldest retained base's startSeg ${floor}`;
    } else {
      kept.push(entry.name);
      reasons[entry.name] = "inside the recovery window";
    }
  }

  for (const entry of candidates.probes) {
    if (now - Date.parse(entry.lastModified) > 24 * HOUR) {
      removals.push(entry.name);
      reasons[entry.name] = "write probe older than 24 h";
    } else {
      kept.push(entry.name);
    }
  }

  for (const entry of candidates.other) kept.push(entry.name);
  return { prefix, apply: false, removals: [...new Set(removals)], kept, reasons };
}
