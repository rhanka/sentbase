/**
 * Segment arithmetic, spool name filtering and chain contiguity (design §3.4, §5).
 *
 * A WAL file name carries the timeline in its high 8 hex digits and, packed below it, the logical
 * position `log * segmentsPerLogFile + segment`. Working on that single integer keeps every gap and
 * boundary case (log-file rollover, timeline change) in one comparison.
 */

export const SEGMENT_BYTES = 16 * 1024 * 1024;
export const LOG_FILE_BYTES = 4 * 1024 * 1024 * 1024;

export type SpoolKind = "segment" | "history" | "backup" | "ignored" | "unknown";

const SEGMENT_RE = /^[0-9A-F]{24}$/;
const HISTORY_RE = /^[0-9A-F]{8}\.history$/;
const BACKUP_RE = /^[0-9A-F]{24}\.[0-9A-F]{8}\.backup$/;
const TEMP_RE = /^\.(?:[0-9A-F]{24}|[0-9A-F]{8}\.history|[0-9A-F]{24}\.[0-9A-F]{8}\.backup)\.tmp$/;

/** Design §3.4 step 1: three handled shapes, one ignored shape, everything else warned and left. */
export function classifySpoolName(name: string): SpoolKind {
  if (SEGMENT_RE.test(name)) return "segment";
  if (HISTORY_RE.test(name)) return "history";
  if (BACKUP_RE.test(name)) return "backup";
  if (TEMP_RE.test(name)) return "ignored";
  return "unknown";
}

export function segmentsPerLogFile(walSegmentSize: number): number {
  if (!Number.isInteger(walSegmentSize) || walSegmentSize <= 0 || walSegmentSize > LOG_FILE_BYTES) {
    throw new Error(`invalid wal segment size ${walSegmentSize}`);
  }
  return LOG_FILE_BYTES / walSegmentSize;
}

export interface ParsedSegment {
  timeline: number;
  logFile: number;
  segment: number;
  /** Global position: `log * segmentsPerLogFile + segment`, independent of the segment size. */
  index: bigint;
}

export function parseSegment(name: string, walSegmentSize: number): ParsedSegment | null {
  if (!SEGMENT_RE.test(name)) return null;
  const perLog = segmentsPerLogFile(walSegmentSize);
  const timeline = Number.parseInt(name.slice(0, 8), 16);
  const logFile = Number.parseInt(name.slice(8, 16), 16);
  const segment = Number.parseInt(name.slice(16, 24), 16);
  if (segment >= perLog) return null;
  return { timeline, logFile, segment, index: BigInt(logFile) * BigInt(perLog) + BigInt(segment) };
}

export function formatSegment(timeline: number, index: bigint | number, walSegmentSize: number): string {
  const perLog = BigInt(segmentsPerLogFile(walSegmentSize));
  const position = BigInt(index);
  const logFile = position / perLog;
  const segment = position % perLog;
  const hex = (value: bigint | number, width: number) =>
    value.toString(16).toUpperCase().padStart(width, "0");
  return hex(timeline, 8) + hex(logFile, 8) + hex(segment, 8);
}

/** `XLByteToPrevSeg`: the segment that holds byte `lsn - 1`, which is where a backup stops. */
export function stopSegmentOf(stopLsn: bigint, walSegmentSize: number): bigint {
  if (stopLsn <= 0n) throw new Error("stop LSN must be positive");
  return (stopLsn - 1n) / BigInt(walSegmentSize);
}

export function parseLsn(text: string): bigint {
  const match = /^([0-9A-Fa-f]{1,8})\/([0-9A-Fa-f]{1,8})$/.exec(text.trim());
  if (!match) throw new Error(`invalid LSN ${text}`);
  return (BigInt(parseInt(match[1]!, 16)) << 32n) + BigInt(parseInt(match[2]!, 16));
}

export function formatLsn(lsn: bigint): string {
  const hi = lsn >> 32n;
  const lo = lsn & 0xffff_ffffn;
  return `${hi.toString(16).toUpperCase()}/${lo.toString(16).toUpperCase().padStart(8, "0")}`;
}

export function isExactSegment(byteCount: number, walSegmentSize: number): boolean {
  return byteCount === walSegmentSize;
}

export interface ContiguityInput {
  names: readonly string[];
  timeline: number;
  walSegmentSize: number;
  /** First segment that must be present, usually the oldest retained complete base's `startSeg`. */
  from: bigint;
  /**
   * Last segment that must be present: a base taken with `-X none` cannot reach consistency without
   * the WAL through its `stopSeg`. Defaults to `from` when the caller only knows a lower bound.
   */
  through?: bigint;
  maxMissing?: number;
}

export interface ContiguityResult {
  complete: boolean;
  missing: bigint[];
  missingTruncated: boolean;
  lastSegment: bigint | null;
  /** Last segment reachable continuously from `from` without hitting a gap, or null if `from` is missing. */
  lastContiguous: bigint | null;
  /** Names that parse as segments of another timeline: one timeline per prefix is the fence rule. */
  foreignTimeline: string[];
}

/**
 * Design §5 "Chain contiguity": walk from `from` to the newest object of this timeline, requiring every
 * index in between. `.backup` objects are not part of the chain; a foreign timeline directory is
 * reported so the caller can refuse it.
 */
export function contiguity(input: ContiguityInput): ContiguityResult {
  const { timeline, walSegmentSize, from, maxMissing = 100 } = input;
  const present = new Set<bigint>();
  const foreignTimeline: string[] = [];
  for (const name of input.names) {
    const parsed = parseSegment(name, walSegmentSize);
    if (!parsed) continue;
    if (parsed.timeline !== timeline) {
      foreignTimeline.push(name);
      continue;
    }
    present.add(parsed.index);
  }
  let lastSegment: bigint | null = null;
  for (const index of present) if (index >= from && (lastSegment === null || index > lastSegment)) lastSegment = index;
  if (lastSegment === null) {
    return {
      complete: false,
      missing: [],
      missingTruncated: false,
      lastSegment: null,
      lastContiguous: null,
      foreignTimeline,
    };
  }
  const requiredEnd = input.through !== undefined && input.through > from ? input.through : from;
  const targetEnd = lastSegment > requiredEnd ? lastSegment : requiredEnd;
  const missing: bigint[] = [];
  let missingTruncated = false;
  for (let index = from; index <= targetEnd; index++) {
    if (present.has(index)) continue;
    if (missing.length === maxMissing) {
      missingTruncated = true;
      break;
    }
    missing.push(index);
  }
  const lastContiguous =
    missing.length === 0 ? lastSegment : missing[0]! > from ? missing[0]! - 1n : null;
  return {
    complete: missing.length === 0,
    missing,
    missingTruncated,
    lastSegment,
    lastContiguous,
    foreignTimeline,
  };
}

/** Formats sorted missing segment indices as compact 24-hex names or `start..end` ranges. */
export function formatMissingRanges(
  missing: readonly bigint[],
  timeline: number,
  walSegmentSize: number,
): string {
  if (missing.length === 0) return "";
  const ranges: string[] = [];
  let rangeStart = missing[0]!;
  let rangeEnd = rangeStart;
  for (let i = 1; i < missing.length; i++) {
    const current = missing[i]!;
    if (current === rangeEnd + 1n) {
      rangeEnd = current;
      continue;
    }
    ranges.push(
      rangeStart === rangeEnd
        ? formatSegment(timeline, rangeStart, walSegmentSize)
        : `${formatSegment(timeline, rangeStart, walSegmentSize)}..${formatSegment(timeline, rangeEnd, walSegmentSize)}`,
    );
    rangeStart = current;
    rangeEnd = current;
  }
  ranges.push(
    rangeStart === rangeEnd
      ? formatSegment(timeline, rangeStart, walSegmentSize)
      : `${formatSegment(timeline, rangeStart, walSegmentSize)}..${formatSegment(timeline, rangeEnd, walSegmentSize)}`,
  );
  return ranges.join(", ");
}

/**
 * The last contiguous segment's name, or null when the chain has no contiguous prefix. It is deliberately
 * named after the segment: the segment's object timestamp is an upload time, and only the archiver knows
 * when that upload happened, so no keyless reader can turn this into the instant of the last replayable
 * commit.
 */
export function lastContiguousSegmentName(
  result: ContiguityResult,
  timeline: number,
  walSegmentSize: number,
): string | null {
  if (result.lastContiguous === null) return null;
  return formatSegment(timeline, result.lastContiguous, walSegmentSize);
}
