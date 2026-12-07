import { formatSegment, parseSegment } from "./analysis.js";
import { instantNanos } from "./backup.js";
import { fenceKeyFor, parseFence } from "./fence.js";
import type { BaseBackupRecord, ListEntry } from "./verify.js";

/**
 * `prune` of design §3.5 and §8: dry-run by default, and never removes WAL at or after the `startSeg` of the
 * oldest retained complete base backup. Retention itself stays the provider mechanism received in lot 0.2;
 * this command only removes what is provably unreachable.
 */

const HOUR = 3600_000;
const MIN_WAL_SEGMENT_BYTES = 1024 * 1024;
const MAX_WAL_SEGMENT_BYTES = 1024 * 1024 * 1024;
const DECIMAL_INDEX = /^\d{1,20}$/;

export interface PrunePlan {
  prefix: string;
  apply: boolean;
  removals: string[];
  kept: string[];
  reasons: Record<string, string>;
  errors: string[];
}

export interface PruneRecordEntry {
  backupId: string;
  record: BaseBackupRecord | null;
  error?: string;
}

export interface PruneInput {
  prefix: string;
  objects: readonly ListEntry[];
  /** Complete bases only, as `verify` reads them. */
  records: readonly BaseBackupRecord[];
  /**
   * Optional per-directory records loaded by the CLI so directory/record `backupId` mismatches and
   * `parseRecord` failures fail closed instead of being silently skipped.
   */
  recordEntries?: readonly PruneRecordEntry[];
  /** How many complete bases to keep. */
  retention: number;
  now: number;
}

export interface BaseCandidateGroup {
  backupId: string;
  entries: ListEntry[];
  hasJson: boolean;
  hasMarker: boolean;
  complete: boolean;
}

interface Candidates {
  bases: BaseCandidateGroup[];
  wal: ListEntry[];
  probes: ListEntry[];
  other: ListEntry[];
}

function isSupportedWalSegmentSize(size: number): boolean {
  return (
    Number.isInteger(size) &&
    size >= MIN_WAL_SEGMENT_BYTES &&
    size <= MAX_WAL_SEGMENT_BYTES &&
    (size & (size - 1)) === 0
  );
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
    bases: [...bases.entries()].map(([backupId, entries]) => {
      const jsonKey = `${prefix}base/${backupId}/backup.json`;
      const markerKey = `${prefix}base/${backupId}/backup.json.sbenc`;
      const hasJson = entries.some((entry) => entry.name === jsonKey);
      const hasMarker = entries.some((entry) => entry.name === markerKey);
      return {
        backupId,
        entries,
        hasJson,
        hasMarker,
        complete: hasJson && hasMarker,
      };
    }),
    wal,
    probes,
    other,
  };
}

function parseSingleDirectFence(
  prefix: string,
  objects: readonly ListEntry[],
): { ok: true; systemIdentifier: string; timeline: number } | { ok: false; error: string } {
  const fencePrefix = fenceKeyFor(prefix);
  const fenceEntries = objects.filter((entry) => entry.name.startsWith(fencePrefix));
  if (fenceEntries.length !== 1) {
    return {
      ok: false,
      error: `fence/ holds ${fenceEntries.length} entry(ies); expected exactly 1`,
    };
  }
  const rel = fenceEntries[0]!.name.slice(fencePrefix.length);
  if (!rel || rel.includes("/")) {
    return { ok: false, error: `fence/ entry ${rel || "<empty>"} is not a direct child` };
  }
  const parsed = parseFence(rel);
  if (!parsed) {
    return { ok: false, error: `fence/ entry ${rel} is malformed` };
  }
  return { ok: true, systemIdentifier: parsed.systemIdentifier, timeline: parsed.timeline };
}

/**
 * Design §3.5: an incomplete `base/<id>/` is removed only when every object under it is older than 24 h, and
 * so are probes. WAL below the oldest retained base's `startSeg` is unreachable and goes; anything at or
 * above it is the recovery window and stays. Every candidate used for retention must be proved complete and
 * consistent against the listing and fence before any removal is emitted.
 */
export function planPrune(input: PruneInput): PrunePlan {
  const { prefix, retention, now } = input;
  const candidates = pruneCandidates(prefix, input.objects);
  const errors: string[] = [];
  const byName = new Map(input.objects.map((entry) => [entry.name, entry]));
  const baseById = new Map(candidates.bases.map((base) => [base.backupId, base]));

  // Collect records bound to their directory name.
  const loadedRecords: { dirId: string; record: BaseBackupRecord }[] = [];
  const reportedDirs = new Set<string>();
  if (input.recordEntries !== undefined) {
    for (const item of input.recordEntries) {
      reportedDirs.add(item.backupId);
      if (item.error) {
        errors.push(`base/${item.backupId}/backup.json: ${item.error}`);
        continue;
      }
      if (!item.record) {
        errors.push(`base/${item.backupId}/backup.json is missing or unreadable`);
        continue;
      }
      if (item.record.backupId !== item.backupId) {
        errors.push(
          `base/${item.backupId}/backup.json declares backupId ${item.record.backupId}`,
        );
        continue;
      }
      loadedRecords.push({ dirId: item.backupId, record: item.record });
    }
  } else {
    for (const record of input.records) {
      loadedRecords.push({ dirId: record.backupId, record });
    }
  }

  // Every marker-bearing base directory must have both direct files and a loaded record.
  for (const base of candidates.bases) {
    if (!base.hasMarker) continue;
    if (!base.hasJson) {
      errors.push(`base/${base.backupId}/ has backup.json.sbenc without direct backup.json`);
      continue;
    }
    if (!reportedDirs.has(base.backupId) && !loadedRecords.some((r) => r.dirId === base.backupId)) {
      errors.push(`base/${base.backupId}/ is marker-bearing but no backup.json record was supplied`);
    }
  }

  const stamped: { dirId: string; record: BaseBackupRecord; stopNanos: bigint }[] = [];
  for (const item of loadedRecords) {
    const nanos = instantNanos(item.record.stopTime);
    if (nanos === null) {
      errors.push(`base/${item.dirId}/backup.json has invalid stopTime ${item.record.stopTime}`);
      continue;
    }
    stamped.push({ ...item, stopNanos: nanos });
  }
  stamped.sort((a, b) => (b.stopNanos > a.stopNanos ? 1 : b.stopNanos < a.stopNanos ? -1 : 0));

  const keepCount = Math.max(1, retention);
  const retained = stamped.slice(0, keepCount);
  const dropped = stamped.slice(keepCount);

  let expectedWalSegmentSize: number | null = null;
  if (retained.length > 0) {
    const fence = parseSingleDirectFence(prefix, input.objects);
    if (!fence.ok) {
      errors.push(fence.error);
    }

    for (const { dirId, record } of retained) {
      const dir = baseById.get(dirId);
      if (!dir || !dir.hasJson || !dir.hasMarker) {
        errors.push(`retained base ${dirId} is missing direct backup.json or backup.json.sbenc`);
      }
      if (record.backupId !== dirId) {
        errors.push(`retained base ${dirId} has mismatched record.backupId ${record.backupId}`);
      }
      if (fence.ok) {
        if (record.systemIdentifier !== fence.systemIdentifier) {
          errors.push(
            `retained base ${dirId} systemIdentifier ${record.systemIdentifier} does not match fence ${fence.systemIdentifier}`,
          );
        }
        if (record.timeline !== fence.timeline) {
          errors.push(
            `retained base ${dirId} timeline ${record.timeline} does not match fence ${fence.timeline}`,
          );
        }
      }
      if (!isSupportedWalSegmentSize(record.walSegmentSize)) {
        errors.push(`retained base ${dirId} has unsupported walSegmentSize ${record.walSegmentSize}`);
      } else if (expectedWalSegmentSize === null) {
        expectedWalSegmentSize = record.walSegmentSize;
      } else if (record.walSegmentSize !== expectedWalSegmentSize) {
        errors.push(
          `retained base ${dirId} walSegmentSize ${record.walSegmentSize} disagrees with ${expectedWalSegmentSize}`,
        );
      }

      const startValid = DECIMAL_INDEX.test(record.startSeg);
      const stopValid = DECIMAL_INDEX.test(record.stopSeg);
      if (!startValid || !stopValid) {
        errors.push(`retained base ${dirId} has non-decimal startSeg/stopSeg`);
      } else {
        const start = BigInt(record.startSeg);
        const stop = BigInt(record.stopSeg);
        if (start > stop) {
          errors.push(`retained base ${dirId} has startSeg ${start} > stopSeg ${stop}`);
        } else if (isSupportedWalSegmentSize(record.walSegmentSize)) {
          const tliDir = record.timeline.toString(16).toLowerCase().padStart(8, "0");
          const walDirPrefix = `${prefix}wal/${tliDir}/`;
          const presentSegs = new Set<bigint>();
          for (const entry of candidates.wal) {
            if (!entry.name.startsWith(walDirPrefix)) continue;
            const rel = entry.name.slice(walDirPrefix.length);
            if (rel.includes("/") || !rel.endsWith(".zst.sbenc")) continue;
            const segName = rel.slice(0, -".zst.sbenc".length);
            const parsed = parseSegment(segName, record.walSegmentSize);
            if (parsed && parsed.timeline === record.timeline) {
              presentSegs.add(parsed.index);
            }
          }
          const requiredCount = stop - start + 1n;
          if (requiredCount > BigInt(presentSegs.size)) {
            errors.push(
              `retained base ${dirId} is missing WAL segments in [${start}, ${stop}] under wal/${tliDir}/`,
            );
          } else {
            for (let seg = start; seg <= stop; seg++) {
              if (!presentSegs.has(seg)) {
                const segName = formatSegment(record.timeline, seg, record.walSegmentSize);
                errors.push(
                  `retained base ${dirId} is missing WAL segment wal/${tliDir}/${segName}.zst.sbenc`,
                );
                break;
              }
            }
          }
        }
      }

      for (const part of record.parts) {
        const partKey = `${prefix}base/${dirId}/${part.name}`;
        const listed = byName.get(partKey);
        if (!listed) {
          errors.push(`retained base ${dirId} is missing listed part ${part.name}`);
        } else if (listed.bytes !== part.ciphertextBytes) {
          errors.push(
            `retained base ${dirId} part ${part.name} has ${listed.bytes} bytes, expected ${part.ciphertextBytes}`,
          );
        }
      }
    }
  }

  if (errors.length > 0) {
    return {
      prefix,
      apply: false,
      removals: [],
      kept: input.objects.map((entry) => entry.name),
      reasons: {},
      errors,
    };
  }

  const removals: string[] = [];
  const kept: string[] = [];
  const reasons: Record<string, string> = {};

  for (const { dirId } of dropped) {
    for (const entry of input.objects) {
      if (backupIdOf(prefix, entry.name) === dirId) {
        removals.push(entry.name);
        reasons[entry.name] = `base ${dirId} is beyond the retention of ${retention}`;
      }
    }
  }

  for (const base of candidates.bases) {
    if (base.complete || base.hasMarker) continue;
    if (stamped.some((item) => item.dirId === base.backupId)) continue;
    const timestamps = base.entries.map((entry) => Date.parse(entry.lastModified));
    const allFinite = timestamps.length > 0 && timestamps.every((ts) => Number.isFinite(ts));
    const youngest = allFinite ? Math.max(...timestamps) : NaN;
    if (allFinite && now - youngest > 24 * HOUR) {
      for (const entry of base.entries) {
        removals.push(entry.name);
        reasons[entry.name] = `incomplete base ${base.backupId} has all objects older than 24 h`;
      }
    } else {
      for (const entry of base.entries) kept.push(entry.name);
    }
  }

  const floor = retained.reduce<bigint | null>((min, { record }) => {
    const value = BigInt(record.startSeg);
    if (min === null || value < min) return value;
    return min;
  }, null);
  const walSegmentSize = expectedWalSegmentSize;
  for (const entry of candidates.wal) {
    const rel = entry.name.slice(`${prefix}wal/`.length);
    const parts = rel.split("/");
    const name = parts.length === 2 && parts[1]!.endsWith(".zst.sbenc")
      ? parts[1]!.slice(0, -".zst.sbenc".length)
      : "";
    const parsed = walSegmentSize === null || !name ? null : parseSegment(name, walSegmentSize);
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
    const ts = Date.parse(entry.lastModified);
    if (Number.isFinite(ts) && now - ts > 24 * HOUR) {
      removals.push(entry.name);
      reasons[entry.name] = "write probe older than 24 h";
    } else {
      kept.push(entry.name);
    }
  }

  for (const entry of candidates.other) kept.push(entry.name);
  return { prefix, apply: false, removals: [...new Set(removals)], kept, reasons, errors: [] };
}
