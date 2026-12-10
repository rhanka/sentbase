import { describe, expect, it } from "vitest";
import {
  validateRecoveryPins,
  type RecoveryPins,
  PINS_FILE,
  receiptsDir,
  scenarioIds,
  runScenarios,
  type ScenarioContext,
} from "../../tools/recovery-lab/common.js";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../../", import.meta.url));

describe("recovery lab pins", () => {
  it("records s5cmd as a release asset with a real sha256", () => {
    const pins = JSON.parse(readFileSync(join(root, PINS_FILE), "utf8")) as RecoveryPins;
    expect(pins.s5cmd.version).toMatch(/^v\d+\.\d+\.\d+$/);
    expect(pins.s5cmd.url).toMatch(/^https:\/\/github\.com\/peak\/s5cmd\/releases\/download\//);
    expect(pins.s5cmd.sha256).toMatch(/^[0-9a-f]{64}$/);
    expect(pins.s5cmd.license).toBe("MIT");
    expect(pins.s5cmd.admission).toBe("pending-lot-0.2-closure");
  });

  // The archive the lab downloads and the executable inside it have different digests. The runner hashes the
  // file it spawns, so the executable digest must come from the admission register, derived at run time,
  // and this file must not carry a second copy that could drift from it (ChatGPT review round 2, P1).
  it("carries no second copy of the s5cmd executable digest", () => {
    const pins = JSON.parse(readFileSync(join(root, PINS_FILE), "utf8")) as RecoveryPins;
    expect(pins.s5cmd).not.toHaveProperty("executableSha256");
    const registry = JSON.parse(readFileSync(join(root, "tools/admission/binaries.json"), "utf8")) as {
      binaries: { id: string; url: string; sha256: string; executableSha256?: string }[];
    };
    const admitted = registry.binaries.find((entry) => entry.id === "s5cmd")!;
    expect(admitted.executableSha256).toMatch(/^[0-9a-f]{64}$/);
    expect(admitted.executableSha256).not.toBe(admitted.sha256);
    // The lab downloads the very archive the register pins, so the derived digest describes its file.
    expect(pins.s5cmd.url).toBe(admitted.url);
    expect(pins.s5cmd.sha256).toBe(admitted.sha256);
  });

  it("accepts the recorded pins without an executable digest field", () => {
    const recorded = JSON.parse(readFileSync(join(root, PINS_FILE), "utf8")) as RecoveryPins;
    expect(() => validateRecoveryPins(recorded)).not.toThrow();
  });

  it("does not duplicate the image digests it reads from the CNPG lab", () => {
    const pins = JSON.parse(readFileSync(join(root, PINS_FILE), "utf8")) as RecoveryPins;
    expect(pins.imagesFrom).toBe("tools/cnpg-lab/versions.json");
    expect(pins).not.toHaveProperty("images");
  });

  it("refuses an asset without an allowed licence or a full digest", () => {
    const bad = {
      ...JSON.parse(readFileSync(join(root, PINS_FILE), "utf8")),
      s5cmd: { version: "v2.2.2", url: "https://example.invalid/x", sha256: "abc", license: "GPL-3.0", admission: "lab-only" },
    } as RecoveryPins;
    expect(() => validateRecoveryPins(bad)).toThrow();
  });
});

describe("scenario suite", () => {
  it("lists the scenarios of the design, including the optional-target one", () => {
    const ids = scenarioIds();
    for (const id of ["S1", "S2", "S3", "S4", "S5", "S6", "S7", "S8", "S9", "S11", "S12", "S13", "S14", "S15"]) {
      expect(ids).toContain(id);
    }
    expect(ids).not.toContain("S10");
  });

  it("writes one receipt per scenario and stops after a failure", async () => {
    const written: string[] = [];
    const context: ScenarioContext = {
      async run(id) {
        if (id === "S3") throw new Error("freshness did not degrade");
        return { pass: true, detail: {} };
      },
      async receipt(id) {
        written.push(id);
      },
    };
    const result = await runScenarios(context);
    expect(result.passed).toEqual(["S1", "S2"]);
    expect(result.failed).toEqual([{ id: "S3", reason: "freshness did not degrade" }]);
    expect(written).toEqual(["S1", "S2"]);
    expect(result.exitCode).toBe(1);
  });

  it("puts receipts in tmp/recovery-lab so they stay out of the repo", () => {
    expect(receiptsDir()).toMatch(/^tmp\/recovery-lab\/receipts$/);
  });
});

describe("lab entry point", () => {
  it("does not dispatch, report usage or set an exit code when imported", async () => {
    const before = process.exitCode;
    const lab = await import("../../tools/recovery-lab/lab.js");
    expect(typeof lab.downloadS5cmd).toBe("function");
    expect(process.exitCode).toBe(before);
  });

  it("guards against KUBECONFIG and non-docker transport before touching docker", async () => {
    const { guardEnvironment } = await import("../../tools/recovery-lab/common.js");
    expect(() => guardEnvironment({ KUBECONFIG: "/some/kubeconfig" })).toThrow(/KUBECONFIG/);
    expect(() => guardEnvironment({ SENTBASE_RECOVERY_TRANSPORT: "kubectl" })).toThrow(/not docker/);
    expect(() => guardEnvironment({ SENTBASE_RECOVERY_TRANSPORT: "docker" })).not.toThrow();
  });

  // P2-4: the lab's own docker calls use a clean environment, but the scenarios' transports inherited the
  // operator's process env, so a remote DOCKER_HOST/DOCKER_CONTEXT could send containers and `docker exec`
  // to different daemons.
  it("guards against a docker context or host override before touching docker", async () => {
    const { guardEnvironment } = await import("../../tools/recovery-lab/common.js");
    expect(() => guardEnvironment({ DOCKER_HOST: "tcp://remote:2376" })).toThrow(/DOCKER_HOST/);
    expect(() => guardEnvironment({ DOCKER_CONTEXT: "remote" })).toThrow(/DOCKER_CONTEXT/);
    expect(() => guardEnvironment({ PATH: "/usr/bin" })).not.toThrow();
  });

  it("gives the scenario children the same environment as the lab's own docker calls", async () => {
    const { labEnv } = await import("../../tools/recovery-lab/common.js");
    expect(labEnv).toEqual({ PATH: process.env.PATH, HOME: expect.stringContaining("tmp/recovery-lab") });
    expect(labEnv).not.toHaveProperty("DOCKER_HOST");
    expect(labEnv).not.toHaveProperty("DOCKER_CONTEXT");
  });

  // P2-9: a host Node older than 22.15 reaches the zstd imports and fails deep inside a scenario instead of
  // at startup, which is indistinguishable from a lab defect.
  it("refuses a Node runtime older than 22.15 before any scenario runs", async () => {
    const { assertRuntime } = await import("../../tools/recovery-lab/common.js");
    const zstd = { zstdCompressSync: () => Buffer.alloc(0), zstdDecompressSync: () => Buffer.alloc(0) };
    expect(() => assertRuntime("22.15.0", zstd)).not.toThrow();
    expect(() => assertRuntime("24.1.0", zstd)).not.toThrow();
    expect(() => assertRuntime("22.14.0", zstd)).toThrow(/22\.15/);
    expect(() => assertRuntime("20.11.1", zstd)).toThrow(/22\.15/);
    expect(() => assertRuntime("22.11", zstd)).toThrow(/22\.15/);
  });

  it("refuses a Node runtime without zstd support", async () => {
    const { assertRuntime } = await import("../../tools/recovery-lab/common.js");
    expect(() => assertRuntime("24.1.0", {})).toThrow(/zstd/);
  });

  it("renders least-privilege writer/reader/pruner bucket policy for VersityGW", async () => {
    const { buildRecoveryBucketPolicy, signS3Request } = await import("../../tools/recovery-lab/s3-admin.js");
    const policy = buildRecoveryBucketPolicy("lab-offsite", {
      writer: { accessKeyId: "w-ak", secretAccessKey: "w-sk" },
      reader: { accessKeyId: "r-ak", secretAccessKey: "r-sk" },
      pruner: { accessKeyId: "p-ak", secretAccessKey: "p-sk" },
    });
    const writerObj = policy.Statement.find((s) => s.Principal.AWS === "w-ak" && s.Resource.endsWith("/*"));
    const readerObj = policy.Statement.find((s) => s.Principal.AWS === "r-ak" && s.Resource.endsWith("/*"));
    const prunerObj = policy.Statement.find((s) => s.Principal.AWS === "p-ak" && s.Resource.endsWith("/*"));
    expect(writerObj?.Action).toContain("s3:PutObject");
    expect(writerObj?.Action).not.toContain("s3:GetObject");
    expect(writerObj?.Action).not.toContain("s3:DeleteObject");
    expect(readerObj?.Action).toEqual(["s3:GetObject"]);
    expect(prunerObj?.Action).toEqual(["s3:DeleteObject"]);

    const signed = signS3Request({
      method: "GET",
      host: "127.0.0.1:19100",
      path: "/lab-offsite?list-type=2",
      credentials: { accessKeyId: "r-ak", secretAccessKey: "r-sk" },
      now: new Date("2026-12-07T12:00:00Z"),
    });
    expect(signed.headers.authorization).toMatch(/^AWS4-HMAC-SHA256 Credential=r-ak\/20261207\/us-east-1\/s3\/aws4_request/);
  });
});
