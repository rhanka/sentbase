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

  it("fails when end-of-wal lacks archive-extent evidence and passes when S11 evidence proves coverage", () => {
    // Unsupported end-of-wal fails.
    const unsupported = buildReceipt(input({ targetReached: "end-of-wal" }));
    expect(checkReceipt(unsupported, { rtoMinutes: 120 }).pass).toBe(false);

    // S11 idle-period restore with heartbeat at/after target, 0 unarchived bytes, 0 spool depth, matching timeline passes.
    const s11Heartbeat = buildReceipt(
      input({
        targetTime: "2026-12-05T10:00:00Z",
        targetReached: "end-of-wal",
        endOfWalEvidence: {
          baseTimeline: 1,
          heartbeat: {
            checkedAt: "2026-12-05T10:05:00Z",
            timeline: 1,
            unarchivedBytes: 0,
            spoolDepth: 0,
          },
        },
      }),
    );
    expect(checkReceipt(s11Heartbeat, { rtoMinutes: 120 })).toEqual({ pass: true, findings: [] });

    // S11 with newestSegmentAt >= targetTime also passes.
    const s11Segment = buildReceipt(
      input({
        targetTime: "2026-12-05T10:00:00Z",
        targetReached: "end-of-wal",
        endOfWalEvidence: {
          baseTimeline: 1,
          newestSegmentAt: "2026-12-05T10:01:00Z",
        },
      }),
    );
    expect(checkReceipt(s11Segment, { rtoMinutes: 120 })).toEqual({ pass: true, findings: [] });

    // Wrong timeline or nonzero spoolDepth fails.
    const wrongTli = buildReceipt(
      input({
        targetTime: "2026-12-05T10:00:00Z",
        targetReached: "end-of-wal",
        endOfWalEvidence: {
          baseTimeline: 1,
          heartbeat: { checkedAt: "2026-12-05T10:05:00Z", timeline: 2, unarchivedBytes: 0, spoolDepth: 0 },
        },
      }),
    );
    expect(checkReceipt(wrongTli, { rtoMinutes: 120 }).pass).toBe(false);
  });

  it("refuses targetTime/targetReached mismatches such as latest with instant", () => {
    const latestInstant = buildReceipt(input({ targetTime: "latest", targetReached: "instant" }));
    expect(checkReceipt(latestInstant, { rtoMinutes: 120 }).pass).toBe(false);

    const instantLatest = buildReceipt(input({ targetTime: "2026-12-05T10:00:00Z", targetReached: "latest" }));
    expect(checkReceipt(instantLatest, { rtoMinutes: 120 }).pass).toBe(false);
  });

  it("accepts earlier only with allowEarlier and a well-formed gap segment, for instant and latest targets", () => {
    const instantEarlier = buildReceipt(
      input({
        targetTime: "2026-12-05T10:00:00Z",
        targetReached: "earlier",
        allowEarlier: true,
        gapSegment: "000000010000000000000003",
      }),
    );
    expect(checkReceipt(instantEarlier, { rtoMinutes: 120 })).toEqual({ pass: true, findings: [] });

    const latestEarlier = buildReceipt(
      input({
        targetTime: "latest",
        targetReached: "earlier",
        allowEarlier: true,
        gapSegment: "000000010000000000000003",
      }),
    );
    expect(checkReceipt(latestEarlier, { rtoMinutes: 120 })).toEqual({ pass: true, findings: [] });

    // Missing or malformed gap fields fail.
    expect(checkReceipt(buildReceipt(input({ targetReached: "earlier" })), { rtoMinutes: 120 }).pass).toBe(false);
    expect(
      checkReceipt(
        buildReceipt(input({ targetReached: "earlier", allowEarlier: true, gapSegment: "not-a-segment" })),
        { rtoMinutes: 120 },
      ).pass,
    ).toBe(false);
    expect(
      checkReceipt(
        buildReceipt(input({ targetReached: "earlier", gapSegment: "000000010000000000000003" })),
        { rtoMinutes: 120 },
      ).pass,
    ).toBe(false);

    // Gap-truncation fields on any other outcome fail: an earlier restore never borrows another outcome.
    expect(
      checkReceipt(
        buildReceipt(input({ targetReached: "instant", allowEarlier: true, gapSegment: "000000010000000000000003" })),
        { rtoMinutes: 120 },
      ).pass,
    ).toBe(false);
    expect(
      checkReceipt(
        buildReceipt(input({ targetTime: "latest", targetReached: "latest", gapSegment: "000000010000000000000003" })),
        { rtoMinutes: 120 },
      ).pass,
    ).toBe(false);
  });

  it("measures per-phase rates where the bytes move: ciphertext for downloads, plaintext tar for extract, zero elsewhere", () => {
    const receipt = buildReceipt(
      input({
        base: { backupId: "20261205T100000Z-1a2b", ageMinutes: 240, bytes: 1024 ** 3 },
        wal: { segments: 4, bytes: 4 * 16 * 1024 ** 2 },
        timings: {
          ...emptyTimings(),
          baseDownload: 60_000,
          extract: 30_000,
          walFetch: 10_000,
          replay: 20_000,
          promote: 2_000,
          checks: 500,
        },
        baseCiphertextBytes: 39_602_281,
        extractBytes: 1024 ** 3,
        walCiphertextBytes: 2_000_000,
      }),
    );
    expect(receipt.rates.baseDownload).toBeCloseTo(rateMiB(39_602_281, 60_000), 5);
    expect(receipt.rates.baseDownload).toBeLessThan(receipt.rates.extract);
    expect(receipt.rates.extract).toBeCloseTo(rateMiB(1024 ** 3, 30_000), 5);
    expect(receipt.rates.walFetch).toBeCloseTo(rateMiB(2_000_000, 10_000), 5);
    expect(receipt.rates.resolve).toBe(0);
    expect(receipt.rates.replay).toBe(0);
    expect(receipt.rates.promote).toBe(0);
    expect(receipt.rates.checks).toBe(0);
    expect(checkReceipt(receipt, { rtoMinutes: 120 }).pass).toBe(true);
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
