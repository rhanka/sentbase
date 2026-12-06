import { describe, expect, it } from "vitest";
import { parseConfig, type RecoveryConfig } from "../src/config.js";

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
    encryption: { mode: "sbenc1", publicKey: "PUBLIC_KEY_PLACEHOLDER" },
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
});
