import { describe, expect, it } from "vitest";
import { parseConfig, type RecoveryConfig } from "../src/config.js";
import { generateKeyPair } from "../src/sbenc.js";

const { publicKey: VALID_PUBLIC_KEY } = generateKeyPair();

export function minimalConfig(overrides: Record<string, unknown> = {}): unknown {
  const base: Record<string, unknown> = {
    tenant: "geo",
    cluster: "geo-prod",
    profile: "standard",
    source: {
      transport: "docker",
      container: "pg-primary",
      pgdata: "/var/lib/postgresql/data/pgdata",
      spool: "/var/lib/postgresql/data/sentbase-spool",
      role: "sentbase_archive",
      replicationRole: "sentbase_backup",
      failureDomain: "poc-ca",
    },
    targets: [
      {
        name: "offsite",
        bucket: "geo-recovery",
        endpoint: "https://s3.example.test",
        region: "gra",
        failureDomain: "ovh-gra",
        required: true,
        credentialsEnv: {
          writer: { accessKey: "SENTBASE_RW_AK", secretKey: "SENTBASE_RW_SK" },
          reader: { accessKey: "SENTBASE_RO_AK", secretKey: "SENTBASE_RO_SK" },
          pruner: { accessKey: "SENTBASE_PR_AK", secretKey: "SENTBASE_PR_SK" },
        },
      },
    ],
    encryption: { mode: "sbenc1", publicKey: VALID_PUBLIC_KEY },
    schedule: { pollSeconds: 30, heartbeatSeconds: 60, baseBackup: "daily" },
    retention: { baseBackups: 7 },
    checks: [{ name: "tenants", sql: "SELECT count(*) FROM tenants" }],
  };
  return { ...base, ...overrides };
}

function errorsOf(input: unknown): string[] {
  try {
    parseConfig(input);
  } catch (error) {
    const messages = (error as { messages?: string[] }).messages;
    if (messages) return messages;
    return [(error as Error).message];
  }
  return [];
}

describe("config validation", () => {
  it("accepts the minimal configuration and keeps declared values", () => {
    const config: RecoveryConfig = parseConfig(minimalConfig());
    expect(config.tenant).toBe("geo");
    expect(config.source.spool).toBe("/var/lib/postgresql/data/sentbase-spool");
    expect(config.targets).toHaveLength(1);
    expect(config.targets[0]!.required).toBe(true);
  });

  it("accepts a digest-pinned runnerImage and refuses a tag, a placeholder and a malformed digest", () => {
    // Review round 3, P1: `runnerImage` is the render input the tenant pod runs. Absent is accepted at parse
    // (a lab checkout needs none; the render refuses instead), present must name the image by digest.
    const image = `ghcr.io/sentropic/sentbase-recovery-runner@sha256:${"a".repeat(64)}`;
    expect(parseConfig(minimalConfig({ runnerImage: image })).runnerImage).toBe(image);
    expect(parseConfig(minimalConfig()).runnerImage).toBeUndefined();
    for (const bad of [
      "ghcr.io/sentropic/sentbase-recovery-runner:latest",
      "<tenant runner image: Node >= 22.15.0 with s5cmd and kubectl>",
      `ghcr.io/sentropic/sentbase-recovery-runner@sha256:${"a".repeat(63)}`,
      `ghcr.io/sentropic/sentbase-recovery-runner@sha256:${"A".repeat(64)}`,
      42,
    ]) {
      expect(errorsOf(minimalConfig({ runnerImage: bad })).join(" ")).toMatch(/runnerImage must name the sentbase recovery runner image by digest/);
    }
  });

  it("refuses a spool equal to pgdata", () => {
    expect(errorsOf(minimalConfig({
      source: {
        transport: "docker",
        container: "pg-primary",
        pgdata: "/var/lib/postgresql/data",
        spool: "/var/lib/postgresql/data",
        role: "r",
        replicationRole: "b",
        failureDomain: "poc-ca",
      },
    }))).toContain("source.spool must be outside source.pgdata");
  });

  it("refuses a spool nested inside pgdata", () => {
    expect(errorsOf(minimalConfig({
      source: {
        transport: "docker",
        container: "pg-primary",
        pgdata: "/var/lib/postgresql/data",
        spool: "/var/lib/postgresql/data/sentbase-spool",
        role: "r",
        replicationRole: "b",
        failureDomain: "poc-ca",
      },
    }))).toContain("source.spool must be outside source.pgdata");
  });

  it("accepts a spool that is a sibling prefix without being nested", () => {
    expect(errorsOf(minimalConfig({
      source: {
        transport: "docker",
        container: "pg-primary",
        pgdata: "/var/lib/postgresql/data/pgdata",
        spool: "/var/lib/postgresql/data/pgdata-spool",
        role: "r",
        replicationRole: "b",
        failureDomain: "poc-ca",
      },
    }))).toHaveLength(0);
  });

  it("refuses a target with the source's failure domain when it is required", () => {
    const config = minimalConfig();
    const withSameDomain = {
      ...(config as Record<string, unknown>),
      targets: [{
        name: "offsite",
        bucket: "b",
        endpoint: "https://s3.example.test",
        region: "gra",
        failureDomain: "poc-ca",
        required: true,
        credentialsEnv: {
          writer: { accessKey: "A", secretKey: "B" },
          reader: { accessKey: "C", secretKey: "D" },
          pruner: { accessKey: "E", secretKey: "F" },
        },
      }],
    };
    expect(errorsOf(withSameDomain)).toContain(
      "targets: no required target leaves the source failure domain poc-ca",
    );
  });

  it("accepts an optional target in the source failure domain", () => {
    const config = minimalConfig() as Record<string, unknown>;
    const targets = [
      { ...(config.targets as Record<string, unknown>[])[0]!, failureDomain: "poc-ca", required: false },
      { ...(config.targets as Record<string, unknown>[])[0]!, name: "second", failureDomain: "ovh-gra" },
    ];
    expect(errorsOf({ ...config, targets })).toHaveLength(0);
  });

  it("refuses credentials that carry a secret value instead of a variable name", () => {
    const config = minimalConfig() as Record<string, unknown>;
    const targets = [{
      name: "offsite",
      bucket: "b",
      endpoint: "https://s3.example.test",
      region: "gra",
      failureDomain: "ovh-gra",
      required: true,
      credentialsEnv: {
        writer: { accessKey: "SENTBASE_RW_AK", secretKey: "super-secret-value" },
        reader: { accessKey: "SENTBASE_RO_AK", secretKey: "SENTBASE_RO_SK" },
        pruner: { accessKey: "SENTBASE_PR_AK", secretKey: "SENTBASE_PR_SK" },
      },
    }];
    expect(errorsOf({ ...config, targets })).toContain(
      "targets[0].credentialsEnv.writer.secretKey must be an environment variable name",
    );
  });

  it("refuses an unknown profile, an unknown transport and a missing tenant", () => {
    expect(errorsOf(minimalConfig({ profile: "turbo", tenant: "", cluster: "geo" }))).toEqual(
      expect.arrayContaining(["profile must be standard or geo", "config.tenant is required"]),
    );
    expect(errorsOf(minimalConfig({ source: { ...(minimalConfig() as any).source, transport: "ssh" } }))).toContain(
      "source.transport must be kubectl or docker",
    );
  });

  it("refuses sbenc1 without a public key and refuses none with one", () => {
    expect(errorsOf(minimalConfig({ encryption: { mode: "sbenc1" } }))).toContain(
      "encryption.publicKey is required when encryption.mode is sbenc1",
    );
    expect(errorsOf(minimalConfig({ encryption: { mode: "none", publicKey: "x" } }))).toContain(
      "encryption.publicKey must be absent when encryption.mode is none",
    );
  });

  it("reports every violation at once instead of the first", () => {
    const errors = errorsOf(minimalConfig({ tenant: "", cluster: "", profile: "x" }));
    expect(errors.length).toBeGreaterThanOrEqual(3);
  });

  it("refuses a path that would break out of archive_command or pg_ctl", () => {
    const source = (pgdata: string, spool: string) => ({
      transport: "docker",
      container: "pg-primary",
      pgdata,
      spool,
      role: "r",
      replicationRole: "b",
      failureDomain: "poc-ca",
    });
    // Every one of these reaches `/bin/sh -c` through `archive_command = '…'` or a single-quoted auto.conf.
    for (const value of [
      "/var/lib/pg spool",
      "/var/lib/pg'data",
      "/var/lib/%f",
      "/var/lib/$(id)",
      "/var/lib/../etc",
    ]) {
      expect(errorsOf(minimalConfig({ source: source("/var/lib/pgdata", value) }))).toContain(
        "source.spool must be a plain absolute path",
      );
    }
    expect(errorsOf(minimalConfig({ source: source("/var/lib/pgdata", "relative/spool") }))).toContain(
      "source.spool must be an absolute path",
    );
    expect(errorsOf(minimalConfig({ source: source("/var/lib/pg'data", "/var/lib/spool") }))).toContain(
      "source.pgdata must be a plain absolute path",
    );
  });

  it("refuses container, role and region names that a command would read as a flag", () => {
    const config = minimalConfig() as Record<string, unknown>;
    const source = { ...(config.source as Record<string, unknown>), container: "--privileged" };
    expect(errorsOf({ ...config, source })).toContain("source.container is invalid");
    const role = { ...(config.source as Record<string, unknown>), role: "-U" };
    expect(errorsOf({ ...config, source: role })).toContain("source.role is invalid");
    const targets = [{ ...(config.targets as Record<string, unknown>[])[0]!, region: "--endpoint-url" }];
    expect(errorsOf({ ...config, targets })).toContain("targets[0].region is invalid");
    const namespace = {
      ...(config.source as Record<string, unknown>),
      transport: "kubectl",
      namespace: "-n",
      pod: "pg-0",
    };
    expect(errorsOf({ ...config, source: namespace })).toContain("source.namespace is invalid");
  });

  it("refuses an endpoint that is not an http(s) URL or that carries credentials", () => {
    const config = minimalConfig() as Record<string, unknown>;
    const target = (endpoint: string) => [{ ...(config.targets as Record<string, unknown>[])[0]!, endpoint }];
    expect(errorsOf({ ...config, targets: target("s3.example.test") })).toContain(
      "targets[0].endpoint must be an http(s) URL",
    );
    expect(errorsOf({ ...config, targets: target("ftp://s3.example.test") })).toContain(
      "targets[0].endpoint must be an http(s) URL",
    );
    expect(errorsOf({ ...config, targets: target("https://key:secret@s3.example.test") })).toContain(
      "targets[0].endpoint must not carry credentials",
    );
  });

  it("refuses a public key that names no kid", () => {
    const errors = errorsOf(minimalConfig({ encryption: { mode: "sbenc1", publicKey: "PUBLIC_KEY_PLACEHOLDER" } }));
    expect(errors.some((error) => error.startsWith("encryption.publicKey is not a valid sbenc1 public key"))).toBe(
      true,
    );
  });

  it("accepts an explicit optional sessionToken env var name and refuses invalid values", () => {
    const base = minimalConfig() as Record<string, unknown>;
    const first = (base.targets as Record<string, unknown>[])[0]!;
    const creds = first.credentialsEnv as Record<string, Record<string, unknown>>;
    const withValid = {
      ...base,
      targets: [
        {
          ...first,
          credentialsEnv: {
            ...creds,
            writer: { ...creds.writer, sessionToken: "CUSTOM_STS_TOKEN" },
          },
        },
      ],
    };
    const parsed = parseConfig(withValid);
    expect(parsed.targets[0]!.credentialsEnv.writer.sessionToken).toBe("CUSTOM_STS_TOKEN");

    const withInvalid = {
      ...base,
      targets: [
        {
          ...first,
          credentialsEnv: {
            ...creds,
            writer: { ...creds.writer, sessionToken: "not-an-env-var" },
          },
        },
      ],
    };
    expect(errorsOf(withInvalid)).toContain(
      "targets[0].credentialsEnv.writer.sessionToken must be an environment variable name",
    );
  });
});

describe("binaries configuration", () => {
  it("accepts an absent block and an empty one", () => {
    expect(parseConfig(minimalConfig()).binaries).toEqual({});
    expect(parseConfig(minimalConfig({ binaries: {} })).binaries).toEqual({});
  });

  it("reads the path, the explicit digest and the platform of one binary", () => {
    const digest = "a".repeat(64);
    const config = parseConfig(
      minimalConfig({
        binaries: {
          s5cmd: { path: "/opt/sentbase/bin/s5cmd", sha256: digest, platform: "linux/arm64" },
        },
      }),
    );
    expect(config.binaries.s5cmd).toEqual({ path: "/opt/sentbase/bin/s5cmd", sha256: digest, platform: "linux/arm64" });
  });

  it("refuses a relative path, a digest that is not hex and an unknown field", () => {
    const errors = errorsOf(
      minimalConfig({
        binaries: {
          s5cmd: { path: "bin/s5cmd", sha256: "not-a-digest", platform: "linux/amd64", url: "https://x.test" },
        },
      }),
    );
    expect(errors).toContain("binaries.s5cmd.path must be an absolute path");
    expect(errors).toContain("binaries.s5cmd.sha256 must be 64 lowercase hex digits");
    expect(errors).toContain("binaries.s5cmd.url is not a recognised field");
  });

  it("refuses a binary name that is not an executable name", () => {
    expect(errorsOf(minimalConfig({ binaries: { "../s5cmd": { sha256: "b".repeat(64) } } }))).toContain(
      "binaries: ../s5cmd is not a valid binary name",
    );
  });
});
