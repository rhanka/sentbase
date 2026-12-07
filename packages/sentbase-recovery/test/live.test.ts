import { describe, expect, it } from "vitest";
import {
  dataChecksums,
  hasReplicationAttribute,
  parseSegmentSize,
  probeExecUser,
  readLiveDatabase,
  tablespaceCount,
} from "../src/live.js";
import type { ExecFileImpl } from "../src/exec.js";
import { ExecTransport } from "../src/transport.js";

const source = {
  transport: "docker" as const,
  container: "pg-primary",
  pgdata: "/var/lib/postgresql/data/pgdata",
  spool: "/var/lib/postgresql/data/sentbase-spool",
  role: "sentbase_archive",
  replicationRole: "sentbase_backup",
  failureDomain: "poc-ca",
};

/** Answers each SQL statement the way the live database would. */
function answering(answers: Record<string, string>, codes: Record<string, number> = {}) {
  const calls: string[][] = [];
  const execFile: ExecFileImpl = async (_file, args) => {
    calls.push([...args]);
    const sql = args[args.length - 1] ?? "";
    for (const [marker, value] of Object.entries(answers)) {
      if (sql.includes(marker)) return { stdout: value, stderr: "", code: codes[marker] ?? 0 };
    }
    return { stdout: "", stderr: "unexpected", code: 1 };
  };
  return { calls, transport: new ExecTransport({ execFile, source }) };
}

describe("segment size parsing", () => {
  it("reads the sizes PostgreSQL prints", () => {
    expect(parseSegmentSize("16MB")).toBe(16 * 1024 * 1024);
    expect(parseSegmentSize("1GB")).toBe(1024 * 1024 * 1024);
    expect(parseSegmentSize("64MB")).toBe(64 * 1024 * 1024);
    expect(parseSegmentSize("16777216")).toBe(16777216);
  });

  it("refuses an unknown unit", () => {
    expect(() => parseSegmentSize("16 elephants")).toThrow(/unrecognised/);
  });
});

describe("live database facts", () => {
  const answers = {
    pg_control_system: "7716262232635494419",
    pg_control_checkpoint: "1",
    "SHOW wal_segment_size": "16MB",
    pg_current_wal_insert_lsn: "0/5000028",
    pg_is_in_recovery: "f",
  };

  it("reads the five facts the fence and the archiver need", async () => {
    const { transport } = answering(answers);
    await expect(readLiveDatabase(transport, "sentbase_archive")).resolves.toEqual({
      systemIdentifier: "7716262232635494419",
      timeline: 1,
      walSegmentSize: 16 * 1024 * 1024,
      currentInsertLsn: "0/5000028",
      inRecovery: false,
    });
  });

  it("reports a database in recovery", async () => {
    const { transport } = answering({
      ...answers,
      pg_is_in_recovery: "t",
      pg_last_wal_replay_lsn: "0/5000028",
    });
    expect((await readLiveDatabase(transport, "sentbase_archive")).inRecovery).toBe(true);
  });

  it("reads the replay LSN on a standby, where the insert LSN raises", async () => {
    const seen: string[] = [];
    const execFile: ExecFileImpl = async (_file, args) => {
      const sql = args[args.length - 1] ?? "";
      seen.push(sql);
      if (sql.includes("pg_current_wal_insert_lsn")) {
        return { stdout: "", stderr: "recovery in progress", code: 1 };
      }
      if (sql.includes("pg_last_wal_replay_lsn")) return { stdout: "0/4000100\n", stderr: "", code: 0 };
      if (sql.includes("pg_is_in_recovery")) return { stdout: "t\n", stderr: "", code: 0 };
      for (const [marker, value] of Object.entries(answers)) {
        if (sql.includes(marker)) return { stdout: value, stderr: "", code: 0 };
      }
      return { stdout: "", stderr: "unexpected", code: 1 };
    };
    const transport = new ExecTransport({ execFile, source });
    await expect(readLiveDatabase(transport, "sentbase_archive")).resolves.toMatchObject({
      inRecovery: true,
      currentInsertLsn: "0/4000100",
    });
    // The insert LSN is never read on a standby: it would raise before recovery was even reported.
    expect(seen.filter((sql) => sql.includes("pg_current_wal_insert_lsn"))).toEqual([]);
  });

  it("raises the failing statement instead of carrying an empty value", async () => {
    const { transport } = answering(answers, { pg_control_checkpoint: 1 });
    await expect(readLiveDatabase(transport, "sentbase_archive")).rejects.toThrow(/pg_control_checkpoint/);
  });

  it("passes the role on every statement, never as root", async () => {
    const { calls, transport } = answering(answers);
    await readLiveDatabase(transport, "sentbase_archive");
    for (const call of calls) {
      expect(call).toContain("-U");
      expect(call[call.indexOf("-U") + 1]).toBe("sentbase_archive");
    }
  });
});

describe("doctor probes", () => {
  it("reads the exec uid, the postgres uid and the privilege helpers", async () => {
    const calls: string[][] = [];
    const execFile: ExecFileImpl = async (_file, args) => {
      calls.push([...args]);
      if (args.slice(-3).join(" ") === "id -u postgres") return { stdout: "999\n", stderr: "", code: 0 };
      if (args.slice(-2).join(" ") === "id -u") return { stdout: "0\n", stderr: "", code: 0 };
      if (args.includes("su-exec")) return { stdout: "/usr/local/bin/su-exec\n", stderr: "", code: 0 };
      return { stdout: "", stderr: "not found", code: 1 };
    };
    const transport = new ExecTransport({ execFile, source });
    await expect(probeExecUser(transport)).resolves.toEqual({
      uid: 0,
      postgresUid: 999,
      available: ["su-exec"],
    });
    // `command` is a shell builtin on Debian and Alpine, so the helper probe runs through `sh -c`.
    expect(calls.some((args) => args.includes("sh"))).toBe(true);
  });

  it("counts tablespaces, reads the replication attribute and the checksum setting", async () => {
    const { transport } = answering({
      pg_tablespace: "1",
      rolreplication: "t",
      data_checksums: "on",
    });
    await expect(tablespaceCount(transport, "sentbase_archive")).resolves.toBe(1);
    await expect(hasReplicationAttribute(transport, "sentbase_archive")).resolves.toBe(true);
    await expect(dataChecksums(transport, "sentbase_archive")).resolves.toBe(true);
  });
});
