import { describe, expect, it } from "vitest";
import { planDrill, drillReceipt } from "../../tools/recovery-lab/drill.js";
import { scenarios, makeContext } from "../../tools/recovery-lab/prove.js";

describe("drill plan", () => {
  it("converts a size in GB to rows and bytes", () => {
    const plan = planDrill(2);
    expect(plan.bytes).toBe(2 * 1024 ** 3);
    expect(plan.rows).toBe(Math.ceil((2 * 1024 ** 3) / 1024));
  });

  it("refuses a size it cannot stage", () => {
    expect(() => planDrill(0)).toThrow(/between/);
    expect(() => planDrill(65)).toThrow(/between/);
  });

  it("reports the minimum link rate from ciphertext bytes, not planned size", () => {
    const plan = planDrill(1);
    const receipt = drillReceipt({
      plan,
      receipt: {
        timings: { baseDownload: 60_000, extract: 30_000, replay: 10_000, promote: 1_000, checks: 1_000 },
        rates: { baseDownload: 17.07, extract: 34.14, walFetch: 0, resolve: 0, replay: 0, promote: 0, checks: 0 },
        totals: { plaintextBytes: plan.bytes, ciphertextBytes: plan.bytes },
      },
      at: "2026-12-05T10:00:00Z",
    });
    expect(receipt.synthetic).toBe(true);
    expect(receipt.scenario).toBe("S10");
    // 1 GiB of ciphertext inside a 2 h budget at 70 % usable throughput is a few Mb/s, not zero.
    expect(Number(receipt.minimumLinkMbps)).toBeGreaterThan(0);
    expect(receipt.minimumLinkMbps).toBe(1.8);
  });

  it("passes the receipt rates through instead of recomputing them from the plan size", () => {
    const plan = planDrill(1);
    const rates = {
      resolve: 0,
      baseDownload: 34.13,
      extract: 35.58,
      walFetch: 12.5,
      replay: 0,
      promote: 0,
      checks: 0,
    };
    const receipt = drillReceipt({
      plan,
      receipt: {
        timings: { baseDownload: 1000, extract: 1000, walFetch: 1000, replay: 1000, promote: 1000, checks: 1000 },
        rates,
        totals: { plaintextBytes: plan.bytes, ciphertextBytes: 39_602_281 },
      },
      at: "2026-12-05T10:00:00Z",
    });
    // No resolveMiBPerSecond/promoteMiBPerSecond fiction: phases that move no bytes report 0.
    expect(receipt.rates).toEqual(rates);
    expect(receipt.plaintextBytes).toBe(plan.bytes);
    expect(receipt.ciphertextBytes).toBe(39_602_281);
  });

  it("reports a zero link rate when no ciphertext moved", () => {
    const plan = planDrill(1);
    const receipt = drillReceipt({
      plan,
      receipt: {
        timings: { baseDownload: 0, extract: 1 },
        rates: { baseDownload: 0, extract: 0, walFetch: 0, resolve: 0, replay: 0, promote: 0, checks: 0 },
        totals: { plaintextBytes: 0, ciphertextBytes: 0 },
      },
      at: "2026-12-05T10:00:00Z",
    });
    expect(receipt.minimumLinkMbps).toBe(0);
  });
});

describe("scenario suite wiring", () => {
  it("declares every scenario of design §10 and refuses the ones without an implementation", async () => {
    const list = scenarios();
    expect(list).toHaveLength(14);
    const context = makeContext(list);
    await expect(context.run("S1")).rejects.toThrow(/not implemented/);
  });

  it("runs an implemented scenario and records its receipt", async () => {
    const written: unknown[] = [];
    const list = scenarios({ S1: async () => ({ pass: true, detail: { replayTimestamp: "x" } }) });
    const context = makeContext(list, async (_name, value) => {
      written.push(value);
      return "receipt.json";
    });
    const outcome = await context.run("S1");
    expect(outcome.pass).toBe(true);
    await context.receipt("S1");
    expect(written[0]).toMatchObject({ scenario: "S1", pass: true });
  });
});
