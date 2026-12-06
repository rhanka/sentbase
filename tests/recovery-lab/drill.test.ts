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

  it("reports the minimum link rate that would meet the RTO at this size", () => {
    const plan = planDrill(1);
    const receipt = drillReceipt({
      plan,
      timings: { baseDownload: 60_000, extract: 30_000, replay: 10_000, promote: 1_000, checks: 1_000 },
      plaintextBytes: plan.bytes,
      ciphertextBytes: plan.bytes,
      at: "2026-12-05T10:00:00Z",
    });
    expect(receipt.synthetic).toBe(true);
    expect(receipt.scenario).toBe("S10");
    // 1 GiB inside a 2 h budget at 70 % usable throughput is a few Mb/s, not zero.
    expect(Number(receipt.minimumLinkMbps)).toBeGreaterThan(0);
    expect(receipt.rates).toMatchObject({ baseDownloadMiBPerSecond: 17.07 });
  });

  it("never reports an infinite rate for a phase that moved no byte", () => {
    const plan = planDrill(1);
    const receipt = drillReceipt({
      plan,
      timings: { baseDownload: 0, extract: 1 },
      plaintextBytes: 0,
      ciphertextBytes: 0,
      at: "2026-12-05T10:00:00Z",
    });
    expect(receipt.rates).toEqual({ baseDownloadMiBPerSecond: 0, extractMiBPerSecond: 1024000 });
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
