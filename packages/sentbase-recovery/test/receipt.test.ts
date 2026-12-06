import { describe, expect, it } from "vitest";
import {
  RECEIPT_SCHEMA,
  buildReceipt,
  checkReceipt,
  emptyTimings,
  rateMiB,
  RECEIPT_FIELDS,
  type ReceiptInput,
} from "../src/receipt.js";

function input(overrides: Partial<ReceiptInput> = {}): ReceiptInput {
  return {
    tenant: "acme",
    cluster: "prod",
    profile: "standard",
    toolGitSha: "abcdef0",
    imageDigests: { postgres: "sha256:9d9e" },
    postgresVersion: "16.9",
    databaseBytes: 10 * 1024 ** 3,
    base: { backupId: "20261205T100000Z-1a2b", ageMinutes: 240, bytes: 10 * 1024 ** 3 },
    wal: { segments: 120, bytes: 120 * 16 * 1024 ** 2 },
    targetTime: "2026-12-05T10:00:00Z",
    targetReached: "instant",
    kid: "0000000000000000",
    bucket: "acme-offsite",
    failureDomain: "eu-west",
    timings: {
      ...emptyTimings(),
      resolve: 1000,
      baseDownload: 60_000,
      extract: 30_000,
      replay: 20_000,
      promote: 2_000,
      checks: 500,
    },
    verdict: "pass",
    ...overrides,
  };
}

describe("receipt", () => {
  it("stamps the schema version and computes byte and rate totals", () => {
    const receipt = buildReceipt(input());
    expect(receipt.schema).toBe(RECEIPT_SCHEMA);
    expect(receipt.totals.phaseMs).toBe(113_500);
    expect(receipt.totals.bytes).toBe(receipt.base.bytes + receipt.wal.bytes);
  });

  it("carries every documented field", () => {
    const receipt = buildReceipt(input());
    for (const field of RECEIPT_FIELDS) expect(receipt).toHaveProperty(field);
  });

  it("computes MiB/s from bytes and milliseconds", () => {
    expect(rateMiB(1024 ** 2, 1000)).toBeCloseTo(1, 5);
    expect(rateMiB(0, 1000)).toBe(0);
    expect(rateMiB(1024 ** 2, 0)).toBe(0);
  });

  it("passes a receipt that meets the standard profile", () => {
    const result = checkReceipt(buildReceipt(input()), { rtoMinutes: 120 });
    expect(result.pass).toBe(true);
    expect(result.findings).toEqual([]);
  });

  it("fails when the RTO threshold is exceeded", () => {
    const receipt = buildReceipt(
      input({ timings: { ...emptyTimings(), resolve: 3 * 60 * 60_000, checks: 1 } }),
    );
    const result = checkReceipt(receipt, { rtoMinutes: 120 });
    expect(result.pass).toBe(false);
    expect(result.findings.join(" ")).toMatch(/RTO/);
  });

  it("fails when the receipt does not record a reached target", () => {
    const receipt = buildReceipt(input({ targetReached: "end-of-wal" }));
    expect(checkReceipt(receipt, { rtoMinutes: 120, requireInstant: true }).pass).toBe(false);
  });

  it("refuses a receipt whose verdict is not a pass", () => {
    const receipt = buildReceipt(input({ verdict: "fail" }));
    const result = checkReceipt(receipt, { rtoMinutes: 120 });
    expect(result.pass).toBe(false);
    expect(result.findings.join(" ")).toMatch(/verdict/);
  });

  it("accepts a synthetic drill receipt through the same thresholds", () => {
    const receipt = buildReceipt(input({ synthetic: true }));
    expect(checkReceipt(receipt, { rtoMinutes: 120 }).pass).toBe(true);
    expect(receipt.synthetic).toBe(true);
  });
});
