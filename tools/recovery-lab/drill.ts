import { writeReceipt } from "./common.js";

/**
 * `lab-recovery-drill` (scenario S10): a timed restore of a synthetic database of the requested size, on the
 * disposable lab only. It reports the numbers the receipt needs and refuses a size it cannot stage.
 */

export interface DrillPlan {
  sizeGb: number;
  rows: number;
  /** Bytes the lab must be able to hold: the source volume, the bucket and the restore volume. */
  bytes: number;
}

const ROW_BYTES = 1024;

export function planDrill(sizeGb: number): DrillPlan {
  if (!Number.isFinite(sizeGb) || sizeGb <= 0 || sizeGb > 64) {
    throw new Error(`drill size must be between 0 and 64 GB, got ${sizeGb}`);
  }
  const bytes = Math.round(sizeGb * 1024 ** 3);
  return { sizeGb, rows: Math.ceil(bytes / ROW_BYTES), bytes };
}

export function drillReceipt(input: {
  plan: DrillPlan;
  timings: Record<string, number>;
  plaintextBytes: number;
  ciphertextBytes: number;
  at: string;
}): Record<string, unknown> {
  const { plan } = input;
  const suffix: Record<string, number> = {};
  for (const [phase, ms] of Object.entries(input.timings)) {
    const bytes = phase === "walFetch" ? 0 : plan.bytes;
    suffix[`${phase}MiBPerSecond`] = ms > 0 ? Number((bytes / 1024 ** 2 / (ms / 1000)).toFixed(2)) : 0;
  }
  const rtoSeconds = 2 * 60 * 60;
  return {
    scenario: "S10",
    synthetic: true,
    at: input.at,
    sizeGb: plan.sizeGb,
    rows: plan.rows,
    timings: input.timings,
    rates: suffix,
    plaintextBytes: input.plaintextBytes,
    ciphertextBytes: input.ciphertextBytes,
    // The link rate that would move the base inside the RTO budget, at 70 % usable throughput.
    minimumLinkMbps:
      Math.ceil(((plan.bytes * 8) / (rtoSeconds * 0.7) / 1_000_000) * 10) / 10,
  };
}

if (process.argv[1] && process.argv[1].endsWith("drill.ts")) {
  const index = process.argv.indexOf("--size-gb");
  const sizeGb = index === -1 ? 1 : Number(process.argv[index + 1]);
  const plan = planDrill(sizeGb);
  // A drill needs the lab up; it refuses rather than reporting a timing it did not measure.
  const receipt = {
    scenario: "S10",
    synthetic: true,
    at: new Date().toISOString(),
    plan,
    measured: false,
    reason: "lab-recovery-drill requires the lab and the full restore path; not measured in this build",
  };
  console.log(JSON.stringify(receipt, null, 2));
  await writeReceipt("S10-unmeasured", receipt);
  process.exitCode = 1;
}
