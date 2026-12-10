import { createHash } from "node:crypto";
import { EventEmitter } from "node:events";
import { PassThrough } from "node:stream";
import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { beforeAll, describe, expect, it } from "vitest";
import { bindingFor, type BinaryBinding } from "../src/binding.js";
import { defaultSpawn, type SpawnImpl, type SpawnedProcess } from "../src/exec.js";
import { acquireAdvisoryLock, AdvisoryLockError } from "../src/lock.js";
import { commandArgv, ExecTransport } from "../src/transport.js";

/** A real `kubectl`-shaped file, pinned to its own digest: a kubectl transport spawns only a binding. */
let kubectl: BinaryBinding;
beforeAll(() => {
  const dir = mkdtempSync(join(tmpdir(), "sentbase-stream-"));
  const path = join(dir, "kubectl");
  writeFileSync(path, Buffer.from("#!/bin/sh\nexit 0\n", "utf8"), { mode: 0o755 });
  const sha256 = createHash("sha256").update(readFileSync(path)).digest("hex");
  kubectl = bindingFor({ name: "kubectl", path, sha256, platform: "linux/amd64", mode: "lab" });
});

const base = {
  pgdata: "/var/lib/postgresql/data/pgdata",
  spool: "/var/lib/postgresql/data/sentbase-spool",
  role: "sentbase_archive",
  replicationRole: "sentbase_backup",
  failureDomain: "poc-ca",
};

function makeFakeProc(): {
  proc: SpawnedProcess;
  stdinChunks: Buffer[];
  stdout: PassThrough;
  stderr: PassThrough;
  finish: (code: number, signal?: NodeJS.Signals | null) => void;
  killed: (NodeJS.Signals | undefined)[];
} {
  const stdin = new PassThrough();
  const stdout = new PassThrough();
  const stderr = new PassThrough();
  const stdinChunks: Buffer[] = [];
  stdin.on("data", (chunk: Buffer) => stdinChunks.push(Buffer.from(chunk)));
  const killed: (NodeJS.Signals | undefined)[] = [];
  let resolveExit!: (res: { code: number; signal: NodeJS.Signals | null }) => void;
  const exit = new Promise<{ code: number; signal: NodeJS.Signals | null }>((resolve) => {
    resolveExit = resolve;
  });
  const finish = (code: number, signal: NodeJS.Signals | null = null) => {
    stdout.end();
    stderr.end();
    resolveExit({ code, signal });
  };
  const proc: SpawnedProcess = {
    stdin,
    stdout,
    stderr,
    exit,
    kill(signal?: NodeJS.Signals) {
      killed.push(signal);
      finish(143, signal ?? "SIGTERM");
    },
  };
  return { proc, stdinChunks, stdout, stderr, finish, killed };
}

describe("ExecTransport streaming channel", () => {
  it("spawns docker exec with validated argv and streams stdout/stdin", async () => {
    const calls: { file: string; args: string[] }[] = [];
    const fake = makeFakeProc();
    const spawnImpl: SpawnImpl = (file, args) => {
      calls.push({ file, args: [...args] });
      return fake.proc;
    };
    const transport = new ExecTransport({
      execFile: async () => ({ stdout: "", stderr: "", code: 0 }),
      spawn: spawnImpl,
      source: { transport: "docker", container: "pg-primary", ...base },
    });

    const child = await transport.spawn(commandArgv.pgBasebackup("sentbase_backup", "20261207T100000Z-abcd"));
    expect(calls).toHaveLength(1);
    expect(calls[0]!.file).toBe("docker");
    expect(calls[0]!.args).toEqual([
      "exec",
      "-i",
      "-u",
      "postgres",
      "--",
      "pg-primary",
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
      "20261207T100000Z-abcd",
    ]);
    const chunks: Buffer[] = [];
    child.stdout.on("data", (c: Buffer) => chunks.push(Buffer.from(c)));
    fake.stdout.write(Buffer.from([0x01, 0x02, 0x03]));
    fake.finish(0);
    const res = await child.exit;
    expect(res.code).toBe(0);
    expect(Buffer.concat(chunks)).toEqual(Buffer.from([0x01, 0x02, 0x03]));
  });

  it("refuses spawn on kubectl before privilege probe and refuses unsafe args", async () => {
    const calls: unknown[] = [];
    const transport = new ExecTransport({
      execFile: async () => ({ stdout: "", stderr: "", code: 0 }),
      spawn: (file, args) => {
        calls.push({ file, args });
        return makeFakeProc().proc;
      },
      source: {
        transport: "kubectl",
        namespace: "prod",
        pod: "pg-0",
        container: "postgres",
        ...base,
      },
      binding: kubectl,
    });
    await expect(transport.spawn(commandArgv.psqlSession("sentbase_archive"))).rejects.toThrow(
      /no privilege decision yet/,
    );
    transport.setPrivilegePrefix({ uid: 0, postgresUid: 70, available: ["gosu"] });
    await expect(transport.spawn(["cat", "/etc/shadow"])).rejects.toThrow(/outside the declared roots/);
    expect(calls).toHaveLength(0);

    const child = await transport.spawn(commandArgv.psqlSession("sentbase_archive"));
    expect(calls).toHaveLength(1);
    child.kill();
  });

  it("allows postgres.log under spool and CREATE TEMP TABLE in psql -c", async () => {
    const calls: string[][] = [];
    const transport = new ExecTransport({
      execFile: async (_file, args) => {
        calls.push([...args]);
        return { stdout: "", stderr: "", code: 0 };
      },
      source: { transport: "docker", container: "pg-restore", ...base },
    });
    await transport.run(
      commandArgv.pgCtl(base.pgdata, "-l", `${base.spool}/postgres.log`, "-w", "start"),
    );
    await transport.run(
      commandArgv.psql("sentbase_archive", "CREATE TEMP TABLE sentbase_recovery_probe (ok int)"),
    );
    expect(calls).toHaveLength(2);
    await expect(
      transport.run(
        commandArgv.psql("sentbase_archive", "CREATE TEMP TABLE x (a int); DROP TABLE users"),
      ),
    ).rejects.toThrow(/outside the allowed shapes/);
  });

  it("writes validated spool files and pgdata control files via constant-script stream", async () => {
    const calls: { file: string; args: string[]; written: Buffer }[] = [];
    const spawnImpl: SpawnImpl = (file, args) => {
      const fake = makeFakeProc();
      fake.proc.stdin.on("finish", () => {
        calls.push({ file, args: [...args], written: Buffer.concat(fake.stdinChunks) });
        fake.finish(0);
      });
      return fake.proc;
    };
    const transport = new ExecTransport({
      execFile: async () => ({ stdout: "", stderr: "", code: 0 }),
      spawn: spawnImpl,
      source: { transport: "docker", container: "pg-restore", ...base },
    });

    const walBytes = Buffer.from([0xde, 0xad, 0xbe, 0xef]);
    await transport.writeSpoolFile("000000010000000000000001", walBytes);
    await transport.writePgdataFile("recovery.signal", "");
    await transport.writePgdataFile("postgresql.auto.conf", "archive_mode = off\n");

    expect(calls).toHaveLength(3);
    expect(calls[0]!.args.slice(-5)).toEqual([
      "sh",
      "-c",
      'cat > "$1"',
      "sh",
      `${base.spool}/000000010000000000000001`,
    ]);
    expect(calls[0]!.written).toEqual(walBytes);
    expect(calls[1]!.args.slice(-1)[0]).toBe(`${base.pgdata}/recovery.signal`);
    expect(calls[2]!.written.toString("utf8")).toBe("archive_mode = off\n");

    await expect(transport.writeSpoolFile("../escape", walBytes)).rejects.toThrow(/not a spool file name/);
    await expect(transport.writePgdataFile("pg_hba.conf" as "recovery.signal", "x")).rejects.toThrow(
      /refusing to write/,
    );
  });

  it("runs defaultSpawn against a real child process", async () => {
    const proc = defaultSpawn(process.execPath, ["-e", "process.stdin.pipe(process.stdout)"]);
    const out: Buffer[] = [];
    proc.stdout.on("data", (c: Buffer) => out.push(Buffer.from(c)));
    proc.stdin.end("hello-stream");
    const res = await proc.exit;
    expect(res.code).toBe(0);
    expect(Buffer.concat(out).toString("utf8")).toBe("hello-stream");
  });
});

describe("advisory lock session", () => {
  it("acquires a long-lived session lock and reports unexpected session drop", async () => {
    const fake = makeFakeProc();
    const transport = new ExecTransport({
      execFile: async () => ({ stdout: "", stderr: "", code: 0 }),
      spawn: () => {
        fake.proc.stdin.on("data", (chunk: Buffer) => {
          const sql = chunk.toString("utf8");
          if (sql.includes("pg_try_advisory_lock")) {
            fake.stdout.write("t\n");
          }
        });
        return fake.proc;
      },
      source: { transport: "docker", container: "pg-primary", ...base },
    });

    const lock = await acquireAdvisoryLock(transport, "sentbase_archive", "7428193051042101");
    expect(lock.alive).toBe(true);
    expect(Buffer.concat(fake.stdinChunks).toString("utf8")).toContain(
      "SELECT pg_try_advisory_lock(7428193051042101);",
    );

    // Simulate the database container dropping the exec stream mid-run.
    fake.finish(1);
    const closed = await lock.closed;
    expect(closed.code).toBe(1);
    expect(lock.alive).toBe(false);
  });

  it("refuses with exitCode 1 when another runner already holds the lock", async () => {
    const transport = new ExecTransport({
      execFile: async () => ({ stdout: "", stderr: "", code: 0 }),
      spawn: () => {
        const fake = makeFakeProc();
        fake.proc.stdin.on("data", () => {
          fake.stdout.write("f\n");
        });
        return fake.proc;
      },
      source: { transport: "docker", container: "pg-primary", ...base },
    });

    await expect(
      acquireAdvisoryLock(transport, "sentbase_archive", "7428193051042101"),
    ).rejects.toThrow(AdvisoryLockError);
    try {
      await acquireAdvisoryLock(transport, "sentbase_archive", "7428193051042101");
    } catch (error) {
      expect(error).toBeInstanceOf(AdvisoryLockError);
      expect((error as AdvisoryLockError).exitCode).toBe(1);
    }
  });

  it("releases cleanly when release() is called", async () => {
    const fake = makeFakeProc();
    const emitter = new EventEmitter();
    const transport = new ExecTransport({
      execFile: async () => ({ stdout: "", stderr: "", code: 0 }),
      spawn: () => {
        fake.proc.stdin.on("data", (chunk: Buffer) => {
          const text = chunk.toString("utf8");
          if (text.includes("pg_try_advisory_lock")) fake.stdout.write("t\n");
          if (text.includes("\\q")) {
            emitter.emit("quit");
            fake.finish(0);
          }
        });
        return fake.proc;
      },
      source: { transport: "docker", container: "pg-primary", ...base },
    });

    const lock = await acquireAdvisoryLock(transport, "sentbase_archive", "7428193051042101");
    let quitSeen = false;
    emitter.on("quit", () => {
      quitSeen = true;
    });
    await lock.release();
    expect(quitSeen).toBe(true);
    expect(lock.alive).toBe(false);
  });
});
