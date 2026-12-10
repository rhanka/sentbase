import { createHash } from "node:crypto";
import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { beforeAll, describe, expect, it } from "vitest";
import { bindingFor, type BinaryBinding } from "../src/binding.js";
import {
  commandArgv,
  ExecTransport,
  privilegeDropPrefix,
  type ExecFileImpl,
  type ExecFileImplBytes,
} from "../src/transport.js";

/**
 * A real `kubectl`-shaped file, pinned to its own digest: a `kubectl` transport spawns only a binding, so
 * these tests must hand it one. The file is created once per process, before the suites build transports.
 */
let kubectlBindingForTests: BinaryBinding;
beforeAll(() => {
  const dir = mkdtempSync(join(tmpdir(), "sentbase-transport-"));
  const path = join(dir, "kubectl");
  writeFileSync(path, Buffer.from("#!/bin/sh\nexit 0\n", "utf8"), { mode: 0o755 });
  const sha256 = createHash("sha256").update(readFileSync(path)).digest("hex");
  kubectlBindingForTests = bindingFor({ name: "kubectl", path, sha256, platform: "linux/amd64", mode: "lab" });
});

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
      binding: kubectlBindingForTests,
    });
    await transport.run(["pg_verifybackup", "-n", "/var/lib/postgresql/data/pgdata/staging"]);
    expect(calls[0]!.file).toBe(await kubectlBindingForTests.file());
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

  it("reads the postgres uid from the container instead of assuming Alpine", () => {
    expect(privilegeDropPrefix({ uid: 999, postgresUid: 999, available: [] })).toEqual([]);
    expect(privilegeDropPrefix({ uid: 26, postgresUid: 26, available: [] })).toEqual([]);
    // A Debian container where the exec runs as Alpine's 70 is not the postgres user.
    expect(() => privilegeDropPrefix({ uid: 70, postgresUid: 999, available: ["gosu"] })).toThrow(
      "exec runs as uid 70; refusing to run database commands",
    );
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

describe("privilege prefix wiring", () => {
  const docker = { transport: "docker" as const, container: "pg-primary", ...base };
  const kubectl = {
    transport: "kubectl" as const,
    namespace: "geo-prod",
    pod: "pg-primary-0",
    container: "postgres",
    ...base,
  };

  it("refuses to run a kubectl exec before the container user is probed", async () => {
    const { calls, execFile } = recorder();
    const transport = new ExecTransport({ execFile, source: kubectl, binding: kubectlBindingForTests });
    expect(transport.probed).toBe(false);
    await expect(transport.run(["id", "-u"])).rejects.toThrow(/no privilege decision yet/);
    expect(calls).toHaveLength(0);
  });

  it("never stacks a drop helper on a docker exec that already drops privilege", async () => {
    const { calls, execFile } = recorder();
    const transport = new ExecTransport({ execFile, source: docker });
    transport.setPrivilegePrefix({ uid: 0, postgresUid: 999, available: ["su-exec"] });
    await transport.run(["id", "-u"]);
    expect(calls[0]!.args).toEqual(["exec", "-i", "-u", "postgres", "--", "pg-primary", "id", "-u"]);
  });

  it("runs a kubectl exec under the helper once probed", async () => {
    const { calls, execFile } = recorder();
    const transport = new ExecTransport({ execFile, source: kubectl, binding: kubectlBindingForTests });
    transport.setPrivilegePrefix({ uid: 0, postgresUid: 999, available: ["gosu"] });
    await transport.run(["id", "-u"]);
    expect(calls[0]!.args.slice(8)).toEqual(["gosu", "postgres", "id", "-u"]);
  });

  it("refuses to exist without a binding on a transport that spawns kubectl", () => {
    // No transport, so no argv can ever reach `PATH`: the refusal is at construction, before any child.
    expect(() => new ExecTransport({ execFile: recorder().execFile, source: kubectl })).toThrow(
      /refusing a kubectl transport without a binary binding/,
    );
    // The docker runtime is the lab baseline, not an admitted binary: it still needs no binding.
    expect(() => new ExecTransport({ execFile: recorder().execFile, source: docker })).not.toThrow();
  });

  it("refuses a docker transport in image mode with kind integrity, and allows it in lab mode", () => {
    expect(() => new ExecTransport({ execFile: recorder().execFile, source: docker, mode: "image" })).toThrow(
      /docker transport is refused in image mode/,
    );
    try {
      new ExecTransport({ execFile: recorder().execFile, source: docker, mode: "image" });
      throw new Error("expected a refusal");
    } catch (error) {
      expect(error).toMatchObject({ kind: "integrity" });
    }
    expect(() => new ExecTransport({ execFile: recorder().execFile, source: docker, mode: "lab" })).not.toThrow();
    expect(() =>
      new ExecTransport({ execFile: recorder().execFile, source: kubectl, binding: kubectlBindingForTests, mode: "image" }),
    ).not.toThrow();
  });

  it("refuses an unprivileged uid that is not postgres", () => {
    const transport = new ExecTransport({ execFile: recorder().execFile, source: kubectl, binding: kubectlBindingForTests });
    expect(() => transport.setPrivilegePrefix({ uid: 1000, postgresUid: 999, available: ["gosu"] })).toThrow(
      /refusing to run database commands/,
    );
  });
});

describe("commandArgv", () => {
  it("always passes the role and maintenance database to psql and connects on the local socket", () => {
    expect(commandArgv.psql("sentbase_archive", "SELECT 1")).toEqual([
      "psql",
      "-U",
      "sentbase_archive",
      "-d",
      "postgres",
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

  it("renders pgCtl with one builder-owned -o flag carrying validated server options", async () => {
    const argv = commandArgv.pgCtl(base.pgdata, "start", "-w", ["-F", "-c max_connections=100"]);
    expect(argv).toEqual([
      "pg_ctl",
      "-D",
      base.pgdata,
      "start",
      "-w",
      "-o",
      "-F -c max_connections=100",
    ]);
    const { calls, execFile } = recorder();
    const transport = new ExecTransport({
      execFile,
      source: { transport: "docker", container: "pg-restore", ...base },
    });
    await transport.run(argv);
    expect(calls[0]!.args.slice(-2)).toEqual(["-o", "-F -c max_connections=100"]);
    await expect(transport.run(["pg_ctl", "-D", base.pgdata, "start", "-o", "-o -F"])).rejects.toThrow();
  });
});

describe("ExecTransport cat", () => {
  const source = { transport: "docker" as const, container: "pg-primary", ...base };

  function bytesRecorder(result: { stdout?: Buffer; stderr?: string; code?: number }) {
    const calls: { file: string; args: string[]; maxBuffer?: number }[] = [];
    const execFileBytes: ExecFileImplBytes = async (file, args, options) => {
      calls.push({ file, args: [...args], maxBuffer: options?.maxBuffer });
      return { stdout: result.stdout ?? Buffer.alloc(0), stderr: result.stderr ?? "", code: result.code ?? 0 };
    };
    return { calls, execFileBytes };
  }

  it("returns the raw bytes of a spool file and bounds the child by the cap", async () => {
    // A segment carries arbitrary compressed bytes: two 0x80 bytes must survive untouched.
    const raw = Buffer.from([0x80, 0x81, 0x00, 0xff]);
    const { calls, execFileBytes } = bytesRecorder({ stdout: raw });
    const transport = new ExecTransport({
      execFile: async () => ({ stdout: "", stderr: "", code: 0 }),
      execFileBytes,
      source,
    });
    expect(await transport.cat("000000010000000000000001", 1024)).toEqual(raw);
    // The byte channel receives the inner argv: the transport wraps it exactly like run does.
    expect(calls[0]!.file).toBe("docker");
    expect(calls[0]!.args).toEqual([
      "exec",
      "-i",
      "-u",
      "postgres",
      "--",
      "pg-primary",
      "cat",
      `${base.spool}/000000010000000000000001`,
    ]);
    // The cap is the child's `maxBuffer`: the process is stopped while it streams, not after buffering.
    expect(calls[0]!.maxBuffer).toBe(1024);
  });

  it("refuses an oversized read and a non-spool name", async () => {
    const { execFileBytes } = bytesRecorder({ stdout: Buffer.alloc(8) });
    const transport = new ExecTransport({
      execFile: async () => ({ stdout: "", stderr: "", code: 0 }),
      execFileBytes,
      source,
    });
    await expect(transport.cat("000000010000000000000001", 4)).rejects.toThrow(/above the 4 cap/);
    await expect(transport.cat("../etc/passwd", 1024)).rejects.toThrow(/not a spool file name/);
    await expect(transport.cat("000000010000000000000001", 0)).rejects.toThrow(/positive byte cap/);
  });

  it("uses kubectl and enforces the privilege probe when reading spool bytes on a pod", async () => {
    const kube = {
      transport: "kubectl" as const,
      namespace: "geo-prod",
      pod: "pg-primary-0",
      container: "postgres",
      ...base,
    };
    const { calls, execFileBytes } = bytesRecorder({ stdout: Buffer.from([0xde, 0xad]) });
    const transport = new ExecTransport({
      execFile: async () => ({ stdout: "", stderr: "", code: 0 }),
      execFileBytes,
      source: kube,
      binding: kubectlBindingForTests,
    });
    await expect(transport.cat("000000010000000000000001", 1024)).rejects.toThrow(/no privilege decision yet/);
    transport.setPrivilegePrefix({ uid: 0, postgresUid: 999, available: ["su-exec"] });
    const bytes = await transport.cat("000000010000000000000001", 1024);
    expect(bytes).toEqual(Buffer.from([0xde, 0xad]));
    expect(calls[0]!.file).toBe(await kubectlBindingForTests.file());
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
      "cat",
      `${base.spool}/000000010000000000000001`,
    ]);
  });

  it("reads pg_wal/<8-hex>.history through a constrained privileged catHistory", async () => {
    const raw = Buffer.from("1\t0/3000000\tno recovery target specified\n");
    const { calls, execFileBytes } = bytesRecorder({ stdout: raw });
    const transport = new ExecTransport({
      execFile: async () => ({ stdout: "", stderr: "", code: 0 }),
      execFileBytes,
      source,
    });
    expect(await transport.catHistory(2)).toEqual(raw);
    expect(calls[0]!.args).toEqual([
      "exec",
      "-i",
      "-u",
      "postgres",
      "--",
      "pg-primary",
      "cat",
      `${base.pgdata}/pg_wal/00000002.history`,
    ]);
    await expect(transport.catHistory(1)).rejects.toThrow(/invalid timeline/);
    await expect(transport.catHistory(2, 4)).rejects.toThrow(/above the 4 cap/);
  });

  it("passes default and per-call timeoutMs deadlines to child processes", async () => {
    const runTimeouts: (number | undefined)[] = [];
    const catTimeouts: (number | undefined)[] = [];
    const transport = new ExecTransport({
      execFile: async (_file, _args, opts) => {
        runTimeouts.push(opts?.timeoutMs);
        return { stdout: "", stderr: "", code: 0 };
      },
      execFileBytes: async (_file, _args, opts) => {
        catTimeouts.push(opts?.timeoutMs);
        return { stdout: Buffer.from("ok"), stderr: "", code: 0 };
      },
      source,
    });
    await transport.run(["id", "-u"]);
    await transport.run(["id", "-u"], { timeoutMs: 4321 });
    await transport.cat("000000010000000000000001", 1024);
    await transport.cat("000000010000000000000001", 1024, { timeoutMs: 9876 });
    expect(runTimeouts[0]).toBeGreaterThan(0);
    expect(runTimeouts[1]).toBe(4321);
    expect(catTimeouts[0]).toBeGreaterThan(runTimeouts[0]!);
    expect(catTimeouts[1]).toBe(9876);
  });
});
