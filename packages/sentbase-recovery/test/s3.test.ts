import { createHash } from "node:crypto";
import { existsSync, mkdtempSync, readFileSync, realpathSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { bindingFor, type BinaryBinding } from "../src/binding.js";
import type { TargetConfig } from "../src/config.js";
import { S3Client, toUrl, type S5Exec } from "../src/s3.js";

type Call = { file: string; args: string[]; input?: string; env: NodeJS.ProcessEnv };

function fake(result: { stdout?: string; code?: number; stderr?: string } = {}) {
  const calls: Call[] = [];
  const execFile: S5Exec = async (file, args, options = {}) => {
    calls.push({ file, args: [...args], input: options.input, env: options.env ?? {} });
    return { stdout: result.stdout ?? "", stderr: result.stderr ?? "", code: result.code ?? 0 };
  };
  return { calls, execFile };
}

const target: TargetConfig = {
  name: "offsite",
  bucket: "geo-recovery",
  endpoint: "https://s3.gra.example.test",
  region: "gra",
  failureDomain: "ovh-gra",
  required: true,
  credentialsEnv: {
    writer: { accessKey: "SENTBASE_RW_AK", secretKey: "SENTBASE_RW_SK" },
    reader: { accessKey: "SENTBASE_RO_AK", secretKey: "SENTBASE_RO_SK" },
    pruner: { accessKey: "SENTBASE_PR_AK", secretKey: "SENTBASE_PR_SK" },
  },
};

const env = {
  SENTBASE_RW_AK: "writer-key",
  SENTBASE_RW_SK: "writer-secret",
  SENTBASE_RO_AK: "reader-key",
  SENTBASE_RO_SK: "reader-secret",
  SENTBASE_PR_AK: "pruner-key",
  SENTBASE_PR_SK: "pruner-secret",
} as NodeJS.ProcessEnv;

/**
 * The binding every client in this file spawns with: a real `s5cmd`-shaped file in a throw-away directory,
 * pinned to its own digest. The runner refuses a client it cannot hash (lot 9), so the fake `execFile`
 * answers this exact path; `stub` is exported below for the tests that assert the spawn target.
 */
let stubDir: string | null = null;
function stubBinding(): BinaryBinding {
  stubDir ??= mkdtempSync(join(tmpdir(), "sentbase-s3-"));
  const path = join(stubDir, "s5cmd");
  if (!existsSync(path)) writeFileSync(path, Buffer.from("#!/bin/sh\nexit 0\n", "utf8"), { mode: 0o755 });
  const sha256 = createHash("sha256").update(readFileSync(path)).digest("hex");
  return bindingFor({ name: "s5cmd", path, sha256, platform: "linux/amd64", mode: "lab" });
}

function client(execFile: S5Exec, role: "writer" | "reader" | "pruner" = "writer") {
  return new S3Client({ target, role, prefix: "geo/v1/", env, execFile, binding: stubBinding() });
}

describe("url rendering", () => {
  it("renders a bucket-relative key as an s3 url", () => {
    expect(toUrl(target, "geo/geo-prod/v1/status/archiver.json")).toBe(
      "s3://geo-recovery/geo/geo-prod/v1/status/archiver.json",
    );
  });

  it("keeps a trailing slash for prefix listing", () => {
    expect(toUrl(target, "geo/geo-prod/v1/fence/")).toBe("s3://geo-recovery/geo/geo-prod/v1/fence/");
  });

  it("refuses a key escaping the bucket", () => {
    expect(() => toUrl(target, "geo/../../etc/passwd")).toThrow(/must not contain/);
    expect(() => toUrl(target, "/leading")).toThrow(/must not start/);
  });

  it("refuses a key carrying a glob character", () => {
    expect(() => toUrl(target, "geo/v1/*")).toThrow(/glob/);
    expect(() => toUrl(target, "geo/v1/a?b")).toThrow(/glob/);
    expect(() => toUrl(target, "geo/v1/a[0]")).toThrow(/glob/);
  });
});

describe("credential roles", () => {
  it("passes only the writer's credentials when writing", async () => {
    const { calls, execFile } = fake();
    await client(execFile, "writer").put("geo/v1/x", Buffer.from("abc"));
    const passed = calls[0]!.env;
    expect(passed.AWS_ACCESS_KEY_ID).toBe("writer-key");
    expect(passed.AWS_SECRET_ACCESS_KEY).toBe("writer-secret");
    expect(JSON.stringify(passed)).not.toContain("reader-secret");
    expect(JSON.stringify(passed)).not.toContain("pruner-secret");
  });

  it("passes only the reader's credentials when reading", async () => {
    const { calls, execFile } = fake();
    await client(execFile, "reader").get("geo/v1/x");
    expect(calls[0]!.env.AWS_ACCESS_KEY_ID).toBe("reader-key");
    expect(JSON.stringify(calls[0]!.env)).not.toContain("writer-secret");
  });

  it("passes an explicitly named sessionToken and ignores the legacy derived suffix", async () => {
    const { calls, execFile } = fake();
    const targetWithToken: TargetConfig = {
      ...target,
      credentialsEnv: {
        ...target.credentialsEnv,
        writer: { ...target.credentialsEnv.writer, sessionToken: "CUSTOM_STS_TOK" },
      },
    };
    const withToken = { ...env, CUSTOM_STS_TOK: "explicit-token" } as NodeJS.ProcessEnv;
    const c = new S3Client({ target: targetWithToken, role: "writer", prefix: "geo/v1/", env: withToken, execFile, binding: stubBinding() });
    await c.put("geo/v1/x", Buffer.from("abc"));
    expect(calls[0]!.env.AWS_SESSION_TOKEN).toBe("explicit-token");

    // Missing configured sessionToken fails closed.
    const missingTok = new S3Client({ target: targetWithToken, role: "writer", prefix: "geo/v1/", env, execFile, binding: stubBinding() });
    await expect(missingTok.put("geo/v1/x", Buffer.from("abc"))).rejects.toThrow(/CUSTOM_STS_TOK/);

    // Legacy <secretKey>_SESSION_TOKEN is NOT implicitly read when sessionToken is not configured.
    const legacyCall = fake();
    const withLegacy = { ...env, SENTBASE_RW_SK_SESSION_TOKEN: "legacy-token" } as NodeJS.ProcessEnv;
    const legacyClient = new S3Client({
      target,
      role: "writer",
      prefix: "geo/v1/",
      env: withLegacy,
      execFile: legacyCall.execFile,
      binding: stubBinding(),
    });
    await legacyClient.put("geo/v1/x", Buffer.from("abc"));
    expect(legacyCall.calls[0]!.env.AWS_SESSION_TOKEN).toBeUndefined();
  });

  it("refuses when the environment lacks the role's variables", async () => {
    const { execFile } = fake();
    const c = new S3Client({ target, role: "writer", prefix: "geo/v1/", env: {} as NodeJS.ProcessEnv, execFile, binding: stubBinding() });
    await expect(c.put("geo/v1/x", Buffer.from("a"))).rejects.toThrow(/SENTBASE_RW_AK/);
  });
});

describe("argv rendering", () => {
  it("streams a put through pipe with the endpoint and region in env", async () => {
    const { calls, execFile } = fake();
    await client(execFile).put("geo/v1/x.zst.sbenc", Buffer.from("ciphertext"));
    expect(calls[0]!.args).toEqual([
      "--endpoint-url",
      "https://s3.gra.example.test",
      "pipe",
      "s3://geo-recovery/geo/v1/x.zst.sbenc",
    ]);
    expect(calls[0]!.env.AWS_REGION).toBe("gra");
    expect(calls[0]!.input).toBe("ciphertext");
  });

  it("lists with --json and parses the objects", async () => {
    const { calls, execFile } = fake({
      stdout: '{"key":"geo/v1/a","size":12,"last_modified":"2026-12-06T10:00:00Z"}\n',
    });
    const entries = await client(execFile, "reader").ls("geo/v1/");
    expect(calls[0]!.args).toContain("--json");
    expect(calls[0]!.args).toContain("ls");
    expect(entries).toEqual([{ key: "geo/v1/a", size: 12, lastModified: "2026-12-06T10:00:00Z" }]);
  });

  it("treats a missing prefix as an empty listing", async () => {
    const { execFile } = fake({ code: 1, stderr: "ERROR NoSuchKey: the specified key does not exist" });
    expect(await client(execFile, "reader").ls("geo/v1/none/")).toEqual([]);
  });

  it("treats the s5cmd empty-listing message as an empty listing", async () => {
    const { execFile } = fake({ code: 1, stderr: "ERROR no object found" });
    expect(await client(execFile, "reader").ls("geo/v1/none/")).toEqual([]);
  });

  it("fails closed when the bucket itself does not exist", async () => {
    const { execFile } = fake({
      code: 1,
      stderr: "ERROR NoSuchBucket: the specified bucket does not exist",
    });
    await expect(client(execFile, "reader").ls("geo/v1/")).rejects.toThrow(/bucket geo-recovery does not exist/);
  });

  it("lists a prefix recursively with a trailing wildcard", async () => {
    const { calls, execFile } = fake();
    await client(execFile, "reader").ls("geo/v1/wal/");
    expect(calls[0]!.args.slice(-2)).toEqual(["ls", "s3://geo-recovery/geo/v1/wal/*"]);
  });

  it("skips directory entries in the listing", async () => {
    const { execFile } = fake({
      stdout: [
        '{"key":"geo/v1/wal/","type":"directory","size":0,"last_modified":""}',
        '{"key":"geo/v1/wal/a","size":12,"last_modified":"2026-12-06T10:00:00Z"}',
      ].join("\n"),
    });
    expect(await client(execFile, "reader").ls("geo/v1/wal/")).toEqual([
      { key: "geo/v1/wal/a", size: 12, lastModified: "2026-12-06T10:00:00Z" },
    ]);
  });

  it("refuses another error during listing", async () => {
    const { execFile } = fake({ code: 1, stderr: "ERROR AccessDenied: denied" });
    await expect(client(execFile, "reader").ls("geo/v1/")).rejects.toThrow(/AccessDenied/);
  });

  it("reads an object through cat in raw mode", async () => {
    const { calls, execFile } = fake({ stdout: "bytes" });
    const out = await client(execFile, "reader").get("geo/v1/b");
    expect(calls[0]!.args).toEqual([
      "--endpoint-url",
      "https://s3.gra.example.test",
      "cat",
      "--raw",
      "s3://geo-recovery/geo/v1/b",
    ]);
    expect(out.length).toBe(5);
  });

  it("passes the client timeout to the child process", async () => {
    const calls: { timeoutMs?: number }[] = [];
    const execFile: S5Exec = async (_file, _args, options = {}) => {
      calls.push({ timeoutMs: options.timeoutMs });
      return { stdout: "", stderr: "", code: 0 };
    };
    const c = new S3Client({ target, role: "reader", prefix: "geo/v1/", env, execFile, timeoutMs: 1234, binding: stubBinding() });
    await c.ls("geo/v1/");
    expect(calls[0]!.timeoutMs).toBe(1234);
  });

  it("keeps the host AWS profile out of the child environment", async () => {
    const { calls, execFile } = fake();
    await client(execFile, "reader").ls("geo/v1/");
    const passed = calls[0]!.env;
    expect(passed.AWS_CONFIG_FILE).toBe("/dev/null");
    expect(passed.AWS_SHARED_CREDENTIALS_FILE).toBe("/dev/null");
    expect(passed.AWS_EC2_METADATA_DISABLED).toBe("true");
  });

  it("deletes through rm in raw mode and never through cat or pipe", async () => {
    const { calls, execFile } = fake();
    await client(execFile, "pruner").remove("geo/v1/c");
    expect(calls[0]!.args.slice(-3)).toEqual(["rm", "--raw", "s3://geo-recovery/geo/v1/c"]);
  });

  it("refuses a write with the pruner role and a delete with the writer role", async () => {
    const { execFile } = fake();
    await expect(client(execFile, "pruner").put("geo/v1/x", Buffer.from("a"))).rejects.toThrow(
      /may not write/,
    );
    await expect(client(execFile, "writer").remove("geo/v1/x")).rejects.toThrow(/may not delete/);
    await expect(client(execFile, "writer").get("geo/v1/x")).rejects.toThrow(/may not read/);
    await expect(client(execFile, "reader").put("geo/v1/x", Buffer.from("a"))).rejects.toThrow(
      /may not write/,
    );
  });

  it("queries a single object via head without a trailing wildcard", async () => {
    const { calls, execFile } = fake({
      stdout: '{"key":"geo/v1/wal/a","size":42,"last_modified":"2026-12-06T10:00:00Z"}\n',
    });
    const found = await client(execFile, "reader").head("geo/v1/wal/a");
    expect(calls[0]!.args.slice(-3)).toEqual(["--json", "ls", "s3://geo-recovery/geo/v1/wal/a"]);
    expect(found).toEqual({ key: "geo/v1/wal/a", size: 42, lastModified: "2026-12-06T10:00:00Z" });
  });

  // Without `--raw`, `ls` on an exact key is a prefix listing: siblings sharing that prefix come back too.
  it("filters a prefix listing down to the exact key in head", async () => {
    const { execFile } = fake({
      stdout: [
        '{"key":"geo/v1/wal/a.zst.sbenc","size":1,"last_modified":"2026-12-06T10:00:00Z"}',
        '{"key":"geo/v1/wal/ab","size":42,"last_modified":"2026-12-06T10:00:01Z"}',
        '{"key":"geo/v1/wal/aa","size":7,"last_modified":"2026-12-06T10:00:02Z"}',
      ].join("\n"),
    });
    const found = await client(execFile, "reader").head("geo/v1/wal/ab");
    expect(found).toEqual({
      key: "geo/v1/wal/ab",
      size: 42,
      lastModified: "2026-12-06T10:00:01Z",
    });
  });

  it("returns null from head when the prefix listing holds only siblings", async () => {
    const { execFile } = fake({
      stdout: '{"key":"geo/v1/wal/000000010000000000000003.zst.sbenc","size":42,"last_modified":""}\n',
    });
    expect(await client(execFile, "reader").head("geo/v1/wal/000000010000000000000003")).toBeNull();
  });

  it("refuses a glob-bearing key before spawning s5cmd", async () => {
    const { calls, execFile } = fake();
    const c = client(execFile, "reader");
    await expect(c.head("geo/v1/wal/0000000*")).rejects.toThrow(/glob/);
    await expect(c.ls("geo/v1/wal/0000[0-9]/")).rejects.toThrow(/glob/);
    await expect(c.get("geo/v1/wal/a?.zst.sbenc")).rejects.toThrow(/glob/);
    expect(calls).toHaveLength(0);
  });

  it("requires a tenant prefix and enforces prefix confinement", async () => {
    const { execFile } = fake();
    expect(
      () => new S3Client({ target, role: "writer", prefix: "" as string, env, execFile, binding: stubBinding() }),
    ).toThrow(/prefix/);
    const scoped = new S3Client({ target, role: "writer", prefix: "geo/geo-prod/v1/", env, execFile, binding: stubBinding() });
    await expect(scoped.put("other/prod/v1/x", Buffer.from("a"))).rejects.toThrow(/outside the configured prefix/);
    await expect(scoped.ls("other/prod/v1/")).rejects.toThrow(/outside the configured prefix/);
    await expect(scoped.put("geo/geo-prod/v1/x", Buffer.from("a"))).resolves.toBeUndefined();
  });
});

/**
 * The client cannot be constructed without a binding, so there is no code path left that spawns the name
 * `s5cmd` on `PATH`: the executable is the pinned file, and the pin is re-checked before every spawn.
 */
describe("mandatory binding", () => {
  it("spawns the bound path, never the bare name", async () => {
    const { calls, execFile } = fake();
    const binding = stubBinding();
    const bound = realpathSync(await binding.file());
    const c = new S3Client({ target, role: "reader", prefix: "geo/v1/", env, execFile, binding });
    await c.ls("geo/v1/");
    expect(calls).toHaveLength(1);
    expect(calls[0]!.file).toBe(bound);
    expect(calls[0]!.file).not.toBe("s5cmd");
  });

  it("refuses, before the spawn, when the bound file changed since it was pinned", async () => {
    const { calls, execFile } = fake();
    const binding = stubBinding();
    const path = await binding.file();
    // Same pathname, different bytes: the next call re-hashes and refuses instead of executing the swap.
    writeFileSync(path, "#!/bin/sh\necho swapped\n", { mode: 0o755 });
    const swapped = new S3Client({ target, role: "reader", prefix: "geo/v1/", env, execFile, binding });
    await expect(swapped.ls("geo/v1/")).rejects.toThrow(/does not match the pin/);
    expect(calls).toHaveLength(0);
  });
});
