import { describe, expect, it } from "vitest";
import {
  commandArgv,
  ExecTransport,
  privilegeDropPrefix,
  type ExecFileImpl,
} from "../src/transport.js";

type Call = { file: string; args: string[]; input?: string };

function recorder(result: { stdout?: string; stderr?: string; code?: number } = {}) {
  const calls: Call[] = [];
  const execFile: ExecFileImpl = async (file, args, options) => {
    calls.push({ file, args: [...args], input: options?.input });
    return { stdout: result.stdout ?? "", stderr: result.stderr ?? "", code: result.code ?? 0 };
  };
  return { calls, execFile };
}

const base = {
  pgdata: "/var/lib/postgresql/data/pgdata",
  spool: "/var/lib/postgresql/data/sentbase-spool",
  role: "sentbase_archive",
  replicationRole: "sentbase_backup",
  failureDomain: "poc-ca",
};

describe("ExecTransport argv rendering", () => {
  it("renders a docker exec with an explicit argv and the postgres user", async () => {
    const { calls, execFile } = recorder();
    const transport = new ExecTransport({
      execFile,
      source: { transport: "docker", container: "pg-primary", ...base },
    });
    await transport.run(["psql", "-U", "sentbase_archive", "-X", "-A", "-t", "-c", "SELECT 1"]);
    expect(calls).toHaveLength(1);
    expect(calls[0]!.file).toBe("docker");
    expect(calls[0]!.args).toEqual([
      "exec",
      "-i",
      "-u",
      "postgres",
      "--",
      "pg-primary",
      "psql",
      "-U",
      "sentbase_archive",
      "-X",
      "-A",
      "-t",
      "-c",
      "SELECT 1",
    ]);
  });

  it("renders a kubectl exec with namespace, pod and container", async () => {
    const { calls, execFile } = recorder();
    const transport = new ExecTransport({
      execFile,
      source: {
        transport: "kubectl",
        namespace: "geo-prod",
        pod: "pg-primary-0",
        container: "postgres",
        ...base,
      },
      privilegePrefix: ["su-exec", "postgres"],
    });
    await transport.run(["pg_verifybackup", "-n", "/var/lib/postgresql/data/pgdata/staging"]);
    expect(calls[0]!.file).toBe("kubectl");
    expect(calls[0]!.args).toEqual([
      "exec",
      "-i",
      "-n",
      "geo-prod",
      "pg-primary-0",
      "-c",
      "postgres",
      "--",
      "su-exec",
      "postgres",
      "pg_verifybackup",
      "-n",
      "/var/lib/postgresql/data/pgdata/staging",
    ]);
  });

  it("never builds a shell command string from configuration", async () => {
    const { calls, execFile } = recorder();
    const transport = new ExecTransport({
      execFile,
      source: { transport: "docker", container: "pg-primary", ...base },
    });
    await transport.run(["cat", "/var/lib/postgresql/data/sentbase-spool/000000010000000000000001"]);
    expect(calls[0]!.args).not.toContain("-c");
    expect(calls[0]!.args.slice(6)).toEqual([
      "cat",
      "/var/lib/postgresql/data/sentbase-spool/000000010000000000000001",
    ]);
  });

  it("streams stdin into the exec", async () => {
    const { calls, execFile } = recorder({ stdout: "ok" });
    const transport = new ExecTransport({
      execFile,
      source: { transport: "docker", container: "pg-primary", ...base },
    });
    const result = await transport.run(commandArgv.tarExtract(base.pgdata), { input: "stream" });
    expect(calls[0]!.input).toBe("stream");
    expect(result.stdout).toBe("ok");
  });

  it("reports the exit code and stderr of a failed exec instead of throwing on stderr text", async () => {
    const { execFile } = recorder({ stderr: "no such file", code: 1 });
    const transport = new ExecTransport({
      execFile,
      source: { transport: "docker", container: "pg-primary", ...base },
    });
    const result = await transport.run(["cat", "/var/lib/postgresql/data/pgdata/missing"]);
    expect(result.code).toBe(1);
    expect(result.stderr).toBe("no such file");
  });

  it("refuses a file name coming from a listing that is not a spool name", async () => {
    const { calls, execFile } = recorder();
    const transport = new ExecTransport({
      execFile,
      source: { transport: "docker", container: "pg-primary", ...base },
    });
    await expect(transport.run(["cat", "; rm -rf /"])).rejects.toThrow(
      "refusing path argument at position 1",
    );
    expect(calls).toHaveLength(0);
  });

  it("refuses an absolute path outside the declared roots", async () => {
    const { calls, execFile } = recorder();
    const transport = new ExecTransport({
      execFile,
      source: { transport: "docker", container: "pg-primary", ...base },
    });
    await expect(transport.run(["cat", "/etc/passwd"])).rejects.toThrow(/outside the declared roots/);
    await expect(
      transport.run(["cat", "/var/lib/postgresql/data/sentbase-spool/../../../../etc/shadow"]),
    ).rejects.toThrow(/outside the declared roots/);
    await expect(transport.run(["rm", "-f", "/var/lib/postgresql/data/pgdata/postgresql.conf"])).resolves.toBeTruthy();
    expect(calls).toHaveLength(1);
  });

  it("never echoes the refused value, which may be SQL or a credential", async () => {
    const { execFile } = recorder();
    const transport = new ExecTransport({
      execFile,
      source: { transport: "docker", container: "pg-primary", ...base },
    });
    await expect(transport.run(["sh", "-c", "SELECT password FROM x$"])).rejects.toThrow(
      /outside the allowed shapes/,
    );
    await expect(transport.run(["sh", "-c", "SELECT password FROM x$"])).rejects.not.toThrow(/password/);
  });

  it("accepts a single statement only in the psql -c slot", async () => {
    const { execFile } = recorder();
    const transport = new ExecTransport({
      execFile,
      source: { transport: "docker", container: "pg-primary", ...base },
    });
    await expect(transport.run(commandArgv.psql("sentbase_archive", "SELECT 1"))).resolves.toBeTruthy();
    // The same text in another binary's argument slot is refused.
    await expect(transport.run(["sh", "-c", "SELECT 1"])).rejects.toThrow(/outside the allowed shapes/);
    // A second statement is refused even in the psql slot.
    await expect(
      transport.run(commandArgv.psql("sentbase_archive", "SELECT 1; COPY pg_authid TO PROGRAM 'id'")),
    ).rejects.toThrow(/outside the allowed shapes/);
  });

  it("accepts a postgres option only as the pg_ctl -o value", async () => {
    const { execFile } = recorder();
    const transport = new ExecTransport({
      execFile,
      source: { transport: "docker", container: "pg-primary", ...base },
    });
    await expect(
      transport.run(commandArgv.pgCtl("/nonexistent-data", "-o", "-c port=5433", "-w", "start")),
    ).rejects.toThrow(/outside the declared roots/);
    await expect(transport.run(["tar", "x", "-c port=5433"])).rejects.toThrow(/outside the allowed shapes/);
  });
});

describe("privilege drop detection", () => {
  it("uses no prefix when the exec already runs as the postgres uid", () => {
    expect(privilegeDropPrefix({ uid: 70, available: ["su-exec", "gosu"] })).toEqual([]);
  });

  it("prefers su-exec when the container is root and ships it", () => {
    expect(privilegeDropPrefix({ uid: 0, available: ["su-exec", "gosu"] })).toEqual(["su-exec", "postgres"]);
  });

  it("falls back to gosu when su-exec is absent", () => {
    expect(privilegeDropPrefix({ uid: 0, available: ["gosu"] })).toEqual(["gosu", "postgres"]);
  });

  it("refuses any other uid", () => {
    expect(() => privilegeDropPrefix({ uid: 999, available: ["su-exec"] })).toThrow(
      "exec runs as uid 999; refusing to run database commands",
    );
  });

  it("refuses root when neither helper exists", () => {
    expect(() => privilegeDropPrefix({ uid: 0, available: [] })).toThrow(
      "no privilege drop available for uid 0",
    );
  });
});

describe("commandArgv", () => {
  it("always passes the role to psql and connects on the local socket", () => {
    expect(commandArgv.psql("sentbase_archive", "SELECT 1")).toEqual([
      "psql",
      "-U",
      "sentbase_archive",
      "-X",
      "-A",
      "-t",
      "-v",
      "ON_ERROR_STOP=1",
      "-c",
      "SELECT 1",
    ]);
  });

  it("passes the role and the tar destination to pg_basebackup without a compression flag", () => {
    expect(
      commandArgv.pgBasebackup("sentbase_backup", "20260101T000000Z-abcd"),
    ).toEqual([
      "pg_basebackup",
      "-U",
      "sentbase_backup",
      "-D",
      "-",
      "-Ft",
      "-X",
      "none",
      "-c",
      "fast",
      "--manifest-checksums=SHA256",
      "-l",
      "20260101T000000Z-abcd",
    ]);
  });
});
