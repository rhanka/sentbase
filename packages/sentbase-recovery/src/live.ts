import type { ExecTransport } from "./transport.js";
import { commandArgv } from "./transport.js";

/** The facts `init`, `archive` and `backup` read from the live database (design §3.6, §4). */
export interface LiveDatabase {
  systemIdentifier: string;
  timeline: number;
  walSegmentSize: number;
  currentInsertLsn: string;
  inRecovery: boolean;
}

const SQL = {
  system: "SELECT system_identifier FROM pg_control_system()",
  checkpoint: "SELECT timeline_id FROM pg_control_checkpoint()",
  segmentSize: "SHOW wal_segment_size",
  insertLsn: "SELECT pg_current_wal_insert_lsn()",
  replayLsn: "SELECT COALESCE(pg_last_wal_replay_lsn()::text, '0/00000000')",
  inRecovery: "SELECT pg_is_in_recovery()",
  // `pg_default` and `pg_global` always exist; only a user tablespace breaks `pg_basebackup -Ft`.
  userTablespaces:
    "SELECT count(*) FROM pg_tablespace WHERE spcname NOT IN ('pg_default', 'pg_global')",
  replicationAttribute:
    "SELECT rolreplication FROM pg_roles WHERE rolname = current_user",
  dataChecksums: "SHOW data_checksums",
} as const;

function single(result: { code: number; stdout: string; stderr: string }, what: string): string {
  if (result.code !== 0) throw new Error(`${what} failed (${result.code}): ${result.stderr.trim()}`);
  const value = result.stdout.trim();
  if (value === "") throw new Error(`${what} returned nothing`);
  return value;
}

/** `16MB`, `1GB`, `64MB` as PostgreSQL prints `wal_segment_size`, to a byte count. */
export function parseSegmentSize(text: string): number {
  const match = /^(\d+)\s*(kB|MB|GB|B)?$/i.exec(text.trim());
  if (!match) throw new Error(`unrecognised wal_segment_size ${text}`);
  const value = Number(match[1]);
  const unit = (match[2] ?? "B").toUpperCase();
  const factor = unit === "GB" ? 1024 ** 3 : unit === "MB" ? 1024 ** 2 : unit === "KB" ? 1024 : 1;
  return value * factor;
}

export async function readLiveDatabase(
  transport: ExecTransport,
  role: string,
): Promise<LiveDatabase> {
  const query = async (sql: string, what: string) =>
    single(await transport.run(commandArgv.psql(role, sql)), what);
  const systemIdentifier = await query(SQL.system, "pg_control_system");
  const timeline = Number(await query(SQL.checkpoint, "pg_control_checkpoint"));
  const walSegmentSize = parseSegmentSize(await query(SQL.segmentSize, "SHOW wal_segment_size"));
  // `pg_current_wal_insert_lsn()` raises on a standby, so recovery decides which LSN the run may read.
  const inRecovery = (await query(SQL.inRecovery, "pg_is_in_recovery")) === "t";
  const currentInsertLsn = inRecovery
    ? await query(SQL.replayLsn, "pg_last_wal_replay_lsn")
    : await query(SQL.insertLsn, "pg_current_wal_insert_lsn");
  return { systemIdentifier, timeline, walSegmentSize, currentInsertLsn, inRecovery };
}

export async function tablespaceCount(transport: ExecTransport, role: string): Promise<number> {
  const text = single(
    await transport.run(commandArgv.psql(role, SQL.userTablespaces)),
    "pg_tablespace count",
  );
  return Number(text);
}

export async function hasReplicationAttribute(
  transport: ExecTransport,
  role: string,
): Promise<boolean> {
  const text = single(
    await transport.run(commandArgv.psql(role, SQL.replicationAttribute)),
    "pg_roles replication attribute",
  );
  return text === "t";
}

export async function dataChecksums(transport: ExecTransport, role: string): Promise<boolean> {
  const text = single(await transport.run(commandArgv.psql(role, SQL.dataChecksums)), "SHOW data_checksums");
  return text === "on";
}

/**
 * `id -u` of the exec user, the container's `postgres` uid and the privilege helpers, used once by
 * `doctor` (design §2). `command` is a shell builtin on Debian and Alpine, so the probe goes through `sh`.
 */
export async function probeExecUser(
  transport: ExecTransport,
): Promise<{ uid: number; postgresUid: number | null; available: string[] }> {
  const uid = single(await transport.run(["id", "-u"]), "id -u");
  const readable = (result: { code: number; stdout: string }): string | null =>
    result.code === 0 && result.stdout.trim() !== "" ? result.stdout.trim() : null;
  const postgresUid = readable(await transport.run(["id", "-u", "postgres"]));
  const available: string[] = [];
  for (const helper of ["su-exec", "gosu"]) {
    const result = await transport.run(["sh", "-c", 'command -v "$1"', "sh", helper]);
    if (result.code === 0 && result.stdout.trim() !== "") available.push(helper);
  }
  return { uid: Number(uid), postgresUid: postgresUid === null ? null : Number(postgresUid), available };
}
