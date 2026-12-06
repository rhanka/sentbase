import { describe, expect, it } from "vitest";
import type { TargetConfig } from "../src/config.js";
import { S3Client, toUrl, type S5Exec } from "../src/s3.js";

type Call = { args: string[]; input?: string; env: NodeJS.ProcessEnv };

function fake(result: { stdout?: string; code?: number; stderr?: string } = {}) {
  const calls: Call[] = [];
  const execFile: S5Exec = async (_file, args, options = {}) => {
    calls.push({ args: [...args], input: options.input, env: options.env ?? {} });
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

function client(execFile: S5Exec, role: "writer" | "reader" | "pruner" = "writer") {
  return new S3Client({ target, role, env, execFile, binary: "s5cmd" });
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

  it("passes a session token when the environment holds one", async () => {
    const { calls, execFile } = fake();
    const withToken = { ...env, SENTBASE_RW_SK_SESSION_TOKEN: "token-value" } as NodeJS.ProcessEnv;
    const c = new S3Client({ target, role: "writer", env: withToken, execFile });
    await c.put("geo/v1/x", Buffer.from("abc"));
    expect(calls[0]!.env.AWS_SESSION_TOKEN).toBe("token-value");
  });

  it("refuses when the environment lacks the role's variables", async () => {
    const { execFile } = fake();
    const c = new S3Client({ target, role: "writer", env: {} as NodeJS.ProcessEnv, execFile });
    await expect(c.put("geo/v1/x", Buffer.from("a"))).rejects.toThrow(/SENTBASE_RW_AK/);
  });
});

describe("argv rendering", () => {
  it("streams a put through pipe with the endpoint and region", async () => {
    const { calls, execFile } = fake();
    await client(execFile).put("geo/v1/x.zst.sbenc", Buffer.from("ciphertext"));
    expect(calls[0]!.args).toEqual([
      "--endpoint-url",
      "https://s3.gra.example.test",
      "--region",
      "gra",
      "pipe",
      "s3://geo-recovery/geo/v1/x.zst.sbenc",
    ]);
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

  it("refuses another error during listing", async () => {
    const { execFile } = fake({ code: 1, stderr: "ERROR AccessDenied: denied" });
    await expect(client(execFile, "reader").ls("geo/v1/")).rejects.toThrow(/AccessDenied/);
  });

  it("reads an object through cat", async () => {
    const { calls, execFile } = fake({ stdout: "bytes" });
    const out = await client(execFile, "reader").get("geo/v1/b");
    expect(calls[0]!.args).toEqual([
      "--endpoint-url",
      "https://s3.gra.example.test",
      "--region",
      "gra",
      "cat",
      "s3://geo-recovery/geo/v1/b",
    ]);
    expect(out.length).toBe(5);
  });

  it("deletes through rm and never through cat or pipe", async () => {
    const { calls, execFile } = fake();
    await client(execFile, "pruner").remove("geo/v1/c");
    expect(calls[0]!.args.slice(-2)).toEqual(["rm", "s3://geo-recovery/geo/v1/c"]);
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
});
