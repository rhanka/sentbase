import { isAbsolute } from "node:path";
import { isInside } from "./config.js";
import type { SourceConfig, TransportKind } from "./config.js";

/**
 * Restore procedure of design §7, expressed as the pure steps an operator host can unit test: the target
 * description, the managed `postgresql.auto.conf` block, the WAL window to stage and the classification of
 * a replay that stopped short of its target. The transport side of the procedure lives in `restore-run.ts`.
 */

export interface TargetConfig {
  transport: TransportKind;
  namespace?: string;
  pod?: string;
  container: string;
  pgdata: string;
  stagingDir: string;
  postgresOptions: string[];
}

export class TargetConfigError extends Error {
  readonly messages: string[];
  constructor(messages: string[]) {
    super(messages.join("; "));
    this.name = "TargetConfigError";
    this.messages = messages;
  }
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/**
 * One PostgreSQL server option passed after a builder-owned `pg_ctl -o` flag: a short flag (`-F`), a
 * short flag with a safe argument (`-c max_connections=100`, never `-o`), or a long `--key=value`.
 */
export const POSTGRES_OPTION_RE =
  /^(?:-[A-NP-Za-np-z](?: [A-Za-z0-9_=.,:-]+)?|--[a-z][a-z0-9_-]*=[A-Za-z0-9_=.,:-]+)$/;

/** Validates a space-joined string of PostgreSQL server options passed as the single value to `pg_ctl -o`. */
export function isValidPostgresOptionsString(value: string): boolean {
  if (!value || value !== value.trim() || /\s{2,}|[\t\r\n]/.test(value)) return false;
  const tokens = value.split(" ");
  let i = 0;
  while (i < tokens.length) {
    const tok = tokens[i]!;
    if (/^--[a-z][a-z0-9_-]*=[A-Za-z0-9_=.,:-]+$/.test(tok)) {
      i += 1;
      continue;
    }
    if (/^-[A-NP-Za-np-z]$/.test(tok)) {
      const next = tokens[i + 1];
      if (next !== undefined && !next.startsWith("-")) {
        if (!/^[A-Za-z0-9_=.,:-]+$/.test(next)) return false;
        i += 2;
      } else {
        i += 1;
      }
      continue;
    }
    return false;
  }
  return true;
}

/**
 * `stagingDir` and `pgdata` reach `restore_command = 'cp <stagingDir>/%f %p'`, which PostgreSQL hands to
 * `/bin/sh -c`, and they are parsed out of a single-quoted `postgresql.auto.conf` value. Only a plain
 * absolute path can be interpolated there: no quote, no `%`, no shell metacharacter, no `..` segment.
 */
const SHELL_PATH = /^\/(?!.*(?:^|\/)\.\.(?:\/|$))[A-Za-z0-9/_.-]+$/;

/**
 * Validates `target.json` (design §7). The target must not designate the source: restoring onto the live
 * container would overwrite the database it is reading its archive from, so `source` is mandatory.
 */
export function parseTargetConfig(
  input: unknown,
  source: Pick<SourceConfig, "transport" | "container" | "namespace" | "pod">,
): TargetConfig {
  const errors: string[] = [];
  if (!isObject(input)) throw new TargetConfigError(["target config must be a JSON object"]);
  if (!isObject(source)) {
    throw new TargetConfigError(["source is required to verify the restore target is distinct from the primary"]);
  }

  const transport = input.transport;
  if (transport !== "docker" && transport !== "kubectl") {
    errors.push("target transport must be kubectl or docker");
  }
  const container = typeof input.container === "string" ? input.container : "";
  if (!container) errors.push("target container is required");
  const namespace = typeof input.namespace === "string" ? input.namespace : undefined;
  const pod = typeof input.pod === "string" ? input.pod : undefined;
  if (transport === "kubectl") {
    if (!namespace) errors.push("target namespace is required for the kubectl transport");
    if (!pod) errors.push("target pod is required for the kubectl transport");
  }

  const pgdata = typeof input.pgdata === "string" ? input.pgdata : "";
  const stagingDir = typeof input.stagingDir === "string" ? input.stagingDir : "";
  for (const [field, value] of [["pgdata", pgdata], ["stagingDir", stagingDir]] as const) {
    if (!value) errors.push(`target ${field} is required`);
    else if (!isAbsolute(value)) errors.push(`target ${field} must be an absolute path`);
    else if (!SHELL_PATH.test(value)) errors.push(`target ${field} must be a plain absolute path`);
  }
  if (pgdata && stagingDir && isInside(stagingDir, pgdata)) {
    errors.push("target stagingDir must be outside pgdata");
  }
  if (pgdata && stagingDir && isInside(pgdata, stagingDir)) {
    errors.push("target pgdata must be outside stagingDir");
  }

  const postgresOptions: string[] = [];
  if (input.postgresOptions !== undefined) {
    if (!Array.isArray(input.postgresOptions)) {
      errors.push("target postgresOptions must be an array");
    } else {
      for (const option of input.postgresOptions) {
        if (typeof option !== "string" || !POSTGRES_OPTION_RE.test(option)) {
          errors.push(`target postgresOptions entry ${String(option)} is not a valid server option`);
          continue;
        }
        postgresOptions.push(option);
      }
    }
  }

  if (source) {
    if (source.transport === "docker" && transport === "docker" && container === source.container) {
      errors.push("target designates the same container as source");
    }
    if (
      source.transport === "kubectl" &&
      transport === "kubectl" &&
      pod === source.pod &&
      (namespace ?? "") === (source.namespace ?? "")
    ) {
      errors.push("target designates the same pod as source");
    }
  }

  if (errors.length) throw new TargetConfigError(errors);
  return { transport: transport as TransportKind, namespace, pod, container, pgdata, stagingDir, postgresOptions };
}

/** `pg_verifybackup -n <pgdata>` accepts a leftover `lost+found` with `-i` (design §7 step 2). */
export function lostFoundArg(entries: readonly string[]): string[] {
  return entries.includes("lost+found") ? ["-i", "lost+found"] : [];
}

export const MANAGED_BEGIN = "# managed by sentbase-recovery (restore)";
export const MANAGED_END = "# end sentbase-recovery (restore)";

export function restoreCommandLine(stagingDir: string): string {
  if (!isAbsolute(stagingDir)) throw new Error("stagingDir must be an absolute path");
  if (!SHELL_PATH.test(stagingDir)) throw new Error("stagingDir must be a plain absolute path");
  return `restore_command = 'cp ${stagingDir}/%f %p'`;
}

export interface BlockInput {
  timeline: number;
  stagingDir: string;
  /** RFC 3339 instant, or null for `latest`: PostgreSQL then replays to the end and promotes. */
  targetTime: string | null;
}

/**
 * Design §7 step 4. `recovery_target_timeline` follows the base's timeline rather than `latest`: one
 * timeline per prefix removes the history walk. `hot_standby = on` is required because PostgreSQL treats
 * `pause` as a shutdown without it.
 */
export function managedBlock(input: BlockInput): string {
  const lines = [
    MANAGED_BEGIN,
    restoreCommandLine(input.stagingDir),
    `recovery_target_timeline = '${input.timeline}'`,
    "hot_standby = on",
  ];
  if (input.targetTime !== null) {
    lines.push(`recovery_target_time = '${targetInstant(input.targetTime)}'`);
    lines.push("recovery_target_action = 'pause'");
  }
  lines.push("archive_mode = off");
  lines.push("archive_command = '/bin/false'");
  lines.push(MANAGED_END);
  return lines.join("\n");
}

function targetInstant(targetTime: string): string {
  // PostgreSQL compares `recovery_target_time` against microsecond commit stamps, so the fraction the
  // caller gave must survive verbatim. At postmaster startup PostgreSQL's GUC hook rejects trailing `Z`
  // before timezone abbreviations are loaded, so UTC `Z` is normalized to the equivalent RFC 3339 `+00:00`.
  const match = /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(\.\d{1,6})?(Z|[+-]\d{2}:\d{2})$/.exec(targetTime);
  if (!match || Number.isNaN(Date.parse(targetTime))) {
    throw new Error(`invalid recovery target time ${targetTime}`);
  }
  const zone = match[3] === "Z" ? "+00:00" : match[3]!;
  return `${match[1]}${match[2] ?? ""}${zone}`;
}

/**
 * Leaves every existing line in place and swaps only the managed block: later lines win in
 * `postgresql.auto.conf`, so the block goes last.
 */
export function renderAutoConf(existing: string, block: string): string {
  const begin = existing.indexOf(MANAGED_BEGIN);
  const end = existing.indexOf(MANAGED_END);
  let kept = existing;
  if (begin !== -1 && end > begin) {
    kept = existing.slice(0, begin) + existing.slice(end + MANAGED_END.length);
  }
  const trimmed = kept.replace(/^\n+/, "").replace(/\n+$/, "");
  return (trimmed ? trimmed + "\n" : "") + block + "\n";
}

/**
 * After the write probe, only the permanent part stays: the volume is cut over with archiving off. Every
 * other line of the restored `postgresql.auto.conf` (`shared_preload_libraries`, TLS, `max_connections`…)
 * was set by `ALTER SYSTEM` on the source and must survive, so the argument is the file to rewrite.
 */
export function permanentAutoConf(existing: string): string {
  return renderAutoConf(
    existing,
    [MANAGED_BEGIN, "archive_mode = off", "archive_command = '/bin/false'", MANAGED_END].join("\n"),
  );
}

export interface SegmentObject {
  name: string;
  lastModified: string;
}

/**
 * Design §7 step 3: segments from `startSeg` through the first one whose `LastModified` exceeds
 * `T + 30 min`; every segment for `latest`. Nothing newer is staged, so the slow path of an archiver
 * outage is detected by its absence.
 */
export function walWindowsToStage(input: {
  segments: readonly SegmentObject[];
  targetTime: string | null;
  latest: boolean;
  /** First segment the base backup covers; anything older belongs to another base and is not staged. */
  startSeg?: string;
  /** Window slack past targetTime (design §7 step 3 default: 30 min). */
  slackMs?: number;
}): string[] {
  if (!input.latest && input.targetTime === null) {
    // With neither a target nor `latest` there is no window to compute: staging everything would hide it.
    throw new Error("wal window needs a recovery target time or latest");
  }
  const limit = input.latest ? null : Date.parse(input.targetTime!);
  if (limit !== null && Number.isNaN(limit)) {
    throw new Error(`invalid recovery target time ${input.targetTime}`);
  }
  for (const segment of input.segments) {
    if (Number.isNaN(Date.parse(segment.lastModified))) {
      throw new Error(`invalid lastModified for segment ${segment.name}`);
    }
  }
  // WAL names are fixed-width uppercase hex, so a code-unit comparison is the segment order.
  const ordered = [...input.segments].sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));
  const from = input.startSeg ?? null;
  const window = from === null ? ordered : ordered.filter((segment) => segment.name >= from);
  if (limit === null) return window.map((segment) => segment.name);
  const slackMs = input.slackMs ?? 30 * 60_000;
  const staged: string[] = [];
  for (const segment of window) {
    staged.push(segment.name);
    if (Date.parse(segment.lastModified) > limit + slackMs) break;
  }
  return staged;
}

/** Only the timeline's own history file is ever staged: no other history file enters the chain. */
export function historyFileFor(timeline: number): string | null {
  if (timeline <= 1) return null;
  return `${timeline.toString(16).toUpperCase().padStart(8, "0")}.history`;
}

export const SHORT_OF_TARGET = /recovery ended before (?:the )?configured recovery target was reached/i;

export type ReplayOutcome =
  | { action: "promote"; targetReached: "instant" }
  | { action: "widen-and-retry" }
  | { action: "end-of-wal" }
  | { action: "refuse"; reason: string };

/**
 * Design §7 step 5: the three ways a replay ends, including the single widen-and-retry. A backlog flushed
 * after an outage gives an early segment a `LastModified` newer than `T + 30 min`, so `stagedThroughTarget`
 * cannot be trusted on its own: any segment still waiting in S3 justifies the single retry.
 */
export function classifyReplayOutcome(input: {
  paused: boolean;
  fatal: string | null;
  stagedThroughTarget: boolean;
  hasNewerSegments: boolean;
  alreadyWidened?: boolean;
}): ReplayOutcome {
  if (input.paused) return { action: "promote", targetReached: "instant" };
  if (!input.fatal) {
    return { action: "refuse", reason: "replay neither paused at the target nor reported a reason" };
  }
  if (!SHORT_OF_TARGET.test(input.fatal)) return { action: "refuse", reason: input.fatal.trim() };
  if (input.hasNewerSegments && !input.alreadyWidened) {
    return { action: "widen-and-retry" };
  }
  return { action: "end-of-wal" };
}

/**
 * The end-of-WAL path is a pass only when the archive demonstrably extends to `T`: the newest segment was
 * written after `T`, or a heartbeat checked after `T` shows nothing left unarchived. A segment sitting in
 * the spool (`spoolDepth > 0`) or a degraded target means the archive stops short of the database, so an
 * `unarchivedBytes` of 0 alone is not evidence.
 */
export function endOfWalPasses(input: {
  targetTime: string;
  newestSegmentAt: string | null;
  heartbeat: {
    checkedAt: string;
    unarchivedBytes: number;
    spoolDepth?: number;
    degradedTargets?: readonly string[];
    timeline: number;
  } | null;
  /** The restored cluster's timeline: required so a heartbeat from another timeline can never pass. */
  timeline: number;
}): boolean {
  const target = Date.parse(input.targetTime);
  if (Number.isNaN(target)) throw new Error(`invalid recovery target time ${input.targetTime}`);
  if (!Number.isInteger(input.timeline) || input.timeline < 1) return false;
  if (input.newestSegmentAt && Date.parse(input.newestSegmentAt) >= target) return true;
  const heartbeat = input.heartbeat;
  if (!heartbeat) return false;
  if (Number.isNaN(Date.parse(heartbeat.checkedAt))) return false;
  if (Date.parse(heartbeat.checkedAt) < target) return false;
  if (heartbeat.unarchivedBytes !== 0) return false;
  if ((heartbeat.spoolDepth ?? 0) !== 0) return false;
  if ((heartbeat.degradedTargets ?? []).length > 0) return false;
  if (!Number.isInteger(heartbeat.timeline) || heartbeat.timeline < 1) return false;
  return heartbeat.timeline === input.timeline;
}
