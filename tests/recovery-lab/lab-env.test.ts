import { describe, expect, it } from "vitest";
import { chmod, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { delimiter, join } from "node:path";
import { binDir, dir, labExecFile, labExecFileBytes, labSpawn } from "../../tools/recovery-lab/common.js";
import type { TargetConfig } from "../../packages/sentbase-recovery/src/config.js";
import { S3Client } from "../../packages/sentbase-recovery/src/s3.js";

const PRINTER =
  "const e=process.env; console.log(JSON.stringify({ak:e.AWS_ACCESS_KEY_ID??null,secret:e.AWS_SECRET_ACCESS_KEY??null,region:e.AWS_REGION??null,path:e.PATH??null,dh:e.DOCKER_HOST??null,dc:e.DOCKER_CONTEXT??null,kc:e.KUBECONFIG??null}));";

function callerEnv(): NodeJS.ProcessEnv {
  return {
    PATH: `${binDir}${delimiter}${process.env.PATH ?? "/usr/bin:/bin"}`,
    HOME: dir,
    AWS_ACCESS_KEY_ID: "test-ak-id",
    AWS_SECRET_ACCESS_KEY: "test-secret",
    AWS_REGION: "us-east-1",
    AWS_DEFAULT_REGION: "us-east-1",
    DOCKER_HOST: "tcp://remote:2376",
    DOCKER_CONTEXT: "remote-context",
    KUBECONFIG: "/tmp/fake-kubeconfig",
  };
}

describe("P1-1 lab env forwarding", () => {
  it("carries the caller env through labExecFile and strips only docker and kube vars", async () => {
    const result = await labExecFile(process.execPath, ["-e", PRINTER], {
      env: callerEnv(),
      timeoutMs: 10_000,
    });
    expect(result.code).toBe(0);
    const seen = JSON.parse(result.stdout) as Record<string, string | null>;
    expect(seen.ak).toBe("test-ak-id");
    expect(seen.secret).toBe("test-secret");
    expect(seen.region).toBe("us-east-1");
    expect(seen.path).toContain(binDir);
    expect(seen.dh).toBeNull();
    expect(seen.dc).toBeNull();
    expect(seen.kc).toBeNull();
  });

  it("keeps the same forwarding on the bytes channel", async () => {
    const result = await labExecFileBytes(process.execPath, ["-e", PRINTER], {
      env: callerEnv(),
      timeoutMs: 10_000,
    });
    expect(result.code).toBe(0);
    const seen = JSON.parse(result.stdout.toString("utf8")) as Record<string, string | null>;
    expect(seen.ak).toBe("test-ak-id");
    expect(seen.path).toContain(binDir);
    expect(seen.dh).toBeNull();
    expect(seen.dc).toBeNull();
    expect(seen.kc).toBeNull();
  });

  it("keeps the same forwarding on the spawn channel", async () => {
    const proc = labSpawn(process.execPath, ["-e", PRINTER], { env: callerEnv() });
    const chunks: Buffer[] = [];
    proc.stdout.on("data", (chunk: Buffer) => chunks.push(Buffer.from(chunk as Buffer)));
    const exit = await proc.exit;
    expect(exit.code).toBe(0);
    const seen = JSON.parse(Buffer.concat(chunks).toString("utf8")) as Record<string, string | null>;
    expect(seen.ak).toBe("test-ak-id");
    expect(seen.path).toContain(binDir);
    expect(seen.dh).toBeNull();
    expect(seen.dc).toBeNull();
    expect(seen.kc).toBeNull();
  });

  it("carries S3 credentials and the binDir PATH through an S3 execFile call", async () => {
    const work = await mkdtemp(join(tmpdir(), "lab-s5cmd-"));
    try {
      const fake = join(work, "s5cmd");
      await writeFile(
        fake,
        [
          "#!/bin/sh",
          "printf 'AWS_ACCESS_KEY_ID=%s\\n' \"$AWS_ACCESS_KEY_ID\"",
          "printf 'PATH=%s\\n' \"$PATH\"",
          "printf 'DOCKER_HOST=%s\\n' \"$DOCKER_HOST\"",
          "printf 'DOCKER_CONTEXT=%s\\n' \"$DOCKER_CONTEXT\"",
          "printf 'KUBECONFIG=%s\\n' \"$KUBECONFIG\"",
          "",
        ].join("\n"),
      );
      await chmod(fake, 0o755);
      const target: TargetConfig = {
        name: "offsite",
        bucket: "lab-offsite",
        endpoint: "http://127.0.0.1:19100",
        region: "us-east-1",
        failureDomain: "lab-offsite",
        required: true,
        credentialsEnv: {
          writer: { accessKey: "OFFSITE_W_AK", secretKey: "OFFSITE_W_SK" },
          reader: { accessKey: "OFFSITE_R_AK", secretKey: "OFFSITE_R_SK" },
          pruner: { accessKey: "OFFSITE_P_AK", secretKey: "OFFSITE_P_SK" },
        },
      };
      const constructionEnv: NodeJS.ProcessEnv = {
        PATH: `${binDir}${delimiter}${process.env.PATH ?? "/usr/bin:/bin"}`,
        HOME: dir,
        OFFSITE_W_AK: "s3-writer-key",
        OFFSITE_W_SK: "s3-writer-secret",
        OFFSITE_R_AK: "s3-reader-key",
        OFFSITE_R_SK: "s3-reader-secret",
        OFFSITE_P_AK: "s3-pruner-key",
        OFFSITE_P_SK: "s3-pruner-secret",
        DOCKER_HOST: "tcp://remote:2376",
        DOCKER_CONTEXT: "remote",
        KUBECONFIG: "/tmp/fake-kubeconfig",
      };
      const client = new S3Client({
        target,
        role: "reader",
        prefix: "lab/v1/",
        env: constructionEnv,
        execFile: labExecFile,
        binary: fake,
      });
      const text = (await client.get("lab/v1/status/archiver.json")).toString("utf8");
      const byKey = new Map(
        text
          .split("\n")
          .filter((line) => line.includes("="))
          .map((line) => {
            const eq = line.indexOf("=");
            return [line.slice(0, eq), line.slice(eq + 1)] as const;
          }),
      );
      expect(byKey.get("AWS_ACCESS_KEY_ID")).toBe("s3-reader-key");
      expect(byKey.get("PATH")).toContain(binDir);
      expect(byKey.get("DOCKER_HOST")).toBe("");
      expect(byKey.get("DOCKER_CONTEXT")).toBe("");
      expect(byKey.get("KUBECONFIG")).toBe("");
    } finally {
      await rm(work, { recursive: true, force: true });
    }
  });
});
