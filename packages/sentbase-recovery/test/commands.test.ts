import { describe, expect, it } from "vitest";
import { readFileSync } from "node:fs";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { runCommand } from "../src/commands.js";
import { RECEIPT_SCHEMA } from "../src/receipt.js";

function workspace(files: Record<string, unknown>): string {
  const dir = mkdtempSync(join(tmpdir(), "sentbase-recovery-"));
  for (const [name, content] of Object.entries(files)) {
    writeFileSync(join(dir, name), JSON.stringify(content, null, 2));
  }
  return dir;
}

const config = {
  tenant: "acme",
  cluster: "prod",
  profile: "standard",
  source: {
    transport: "docker",
    container: "pg-primary",
    pgdata: "/var/lib/postgresql/data/pgdata",
    spool: "/var/lib/postgresql/data/sentbase-spool",
    role: "sentbase",
    replicationRole: "sentbase",
    failureDomain: "eu-west",
  },
  targets: [
    {
      name: "offsite",
      bucket: "acme-offsite",
      endpoint: "https://s3.example.invalid",
      region: "eu-west-1",
      failureDomain: "eu-north",
      required: true,
      credentialsEnv: {
        writer: { accessKey: "W_KEY", secretKey: "W_SECRET" },
        reader: { accessKey: "R_KEY", secretKey: "R_SECRET" },
        pruner: { accessKey: "P_KEY", secretKey: "P_SECRET" },
      },
    },
  ],
  encryption: { mode: "none" },
  schedule: { pollSeconds: 30, heartbeatSeconds: 60, baseBackup: "daily" },
  retention: { baseBackups: 7 },
};

describe("command dispatch", () => {
  it("refuses a command without its --config", async () => {
    await expect(runCommand({ command: ["verify"], options: {} })).rejects.toThrow(/--config/);
  });

  it("refuses a configuration that fails validation, listing every violation", async () => {
    const dir = workspace({
      "config.json": { ...config, source: { ...config.source, spool: config.source.pgdata } },
    });
    await expect(
      runCommand({ command: ["doctor"], options: { config: join(dir, "config.json") } }),
    ).rejects.toThrow(/spool must be outside/);
  });

  it("renders the configuration as text without touching the source", async () => {
    const dir = workspace({ "config.json": config });
    const result = await runCommand({
      command: ["config", "render"],
      options: { config: join(dir, "config.json") },
    });
    expect(result.exitCode).toBe(0);
    expect(result.stdout).toContain("archive_timeout = 300");
  });

  it("writes a key pair and prints the public key and kid", async () => {
    const dir = workspace({});
    const out = join(dir, "key.txt");
    const result = await runCommand({ command: ["keygen"], options: { out } });
    const parsed = JSON.parse(result.stdout) as { publicKey: string; kid: string; registerLine: string };
    expect(parsed.publicKey).toHaveLength(43);
    expect(parsed.kid).toMatch(/^[0-9a-f]{16}$/);
    expect(parsed.registerLine).toContain(`kid=${parsed.kid}`);
    expect(readFileSync(out, "utf8").trim()).toHaveLength(43);
  });

  it("checks a receipt and fails one that does not meet the RTO", async () => {
    const receipt = {
      schema: RECEIPT_SCHEMA,
      tenant: "acme",
      cluster: "prod",
      profile: "standard",
      toolGitSha: "abcdef0",
      imageDigests: {},
      postgresVersion: "16.9",
      databaseBytes: 1,
      base: { backupId: "20261205T100000Z-1a2b", ageMinutes: 60, bytes: 1 },
      wal: { segments: 1, bytes: 1 },
      targetTime: "2026-12-05T10:00:00Z",
      targetReached: "instant",
      kid: "none",
      bucket: "acme-offsite",
      failureDomain: "eu-north",
      timings: { resolve: 1000, baseDownload: 60_000, extract: 1, walFetch: 1, replay: 1, promote: 1, checks: 1 },
      rates: { resolve: 0, baseDownload: 0, extract: 0, walFetch: 0, replay: 0, promote: 0, checks: 0 },
      totals: { phaseMs: 1, bytes: 2, plaintextBytes: 0, ciphertextBytes: 0 },
      thresholds: { rpoMinutes: 15, rtoMinutes: 120 },
      verdict: "pass",
      synthetic: true,
      findings: [],
    };
    const dir = workspace({ "receipt.json": receipt });
    const pass = await runCommand({ command: ["receipt", "check"], options: { file: join(dir, "receipt.json") } });
    expect(pass.exitCode).toBe(0);
    const slow = { ...receipt, totals: { ...receipt.totals, phaseMs: 3 * 60 * 60_000 } };
    writeFileSync(join(dir, "slow.json"), JSON.stringify(slow));
    const fail = await runCommand({ command: ["receipt", "check"], options: { file: join(dir, "slow.json") } });
    expect(fail.exitCode).toBe(3);
    expect(fail.stdout).toMatch(/RTO/);
  });
});
