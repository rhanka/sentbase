/**
 * Kill matrix runner (§8, §10 acceptance 1): runs the full conformance suite (C1–C10 + R) on the
 * clean model baseline first, then against each of the 28 mutants.
 *
 * Pass rule:
 * - Clean baseline has zero failures across all 10 cases and all 5 route probes.
 * - Each mutant fails its declared `target`.
 * - Nothing fails outside the target's own case and its declared `coupled` list.
 * - `coupled` names only checks of C8, C10 or R.
 */

import { describe, expect, it } from "vitest";
import { readFileSync } from "node:fs";
import { modelFixture, type ModelFixture } from "./host.js";
import { matrixProblems, mutants, type Mutant } from "./mutants.js";
import { runOAuthStoreConformanceV1 } from "../src/conformance/index.js";
import type { ReceiptV1 } from "../src/receipt/index.js";

const PG_URL = process.env.L03_PG_URL ?? "postgres://l03:l03@127.0.0.1:55432/l03";
const vectors = JSON.parse(readFileSync(new URL("../fixtures/v1/vectors.json", import.meta.url), "utf8")) as {
  epoch: string;
};

/** Every non-passing check id across all 10 cases and route probes (unqualified check id, e.g. `c1.race`, `r1.offline-gate`). */
function failingChecks(receipt: ReceiptV1): string[] {
  const out: string[] = [];
  for (const entry of receipt.cases) {
    for (const check of entry.checks) {
      if (check.result !== "pass") out.push(check.id);
    }
  }
  if (receipt.routeProbes.status === "covered") {
    for (const check of receipt.routeProbes.checks) {
      if (check.result !== "pass") out.push(check.id);
    }
  }
  return out;
}

/** Case bucket of a check id: `c1.race` -> `C1`, `c10.sql` -> `C10`, `r1.code-uniform` -> `R`. */
function stepOf(checkId: string): string {
  const match = /^(c\d+|r\d+)\./i.exec(checkId);
  if (!match) return checkId;
  return match[1]!.toLowerCase().startsWith("r") ? "R" : match[1]!.toUpperCase();
}

async function runMutant(mutant: Mutant | null): Promise<string[]> {
  const fixture: ModelFixture = await modelFixture({
    connectionString: PG_URL,
    lockfilePath: new URL("../../../package-lock.json", import.meta.url).pathname,
    suiteVersion: "0.1.0-pre.1",
    epoch: vectors.epoch,
    policy: { refreshTtlSeconds: 604800, authCodeTtlSeconds: 60, jwksPropagationSeconds: 30 },
    ...(mutant?.apply ? { mutate: mutant.apply } : {}),
    ...(mutant?.mutateFixture ? { mutateFixture: mutant.mutateFixture } : {}),
  });
  let receipt: ReceiptV1 | null = null;
  try {
    receipt = await runOAuthStoreConformanceV1(fixture);
    return failingChecks(receipt);
  } finally {
    // Drop schemas left behind by intentional mutant failures so 28 mutants do not pile up schemas.
    if (receipt) {
      for (const schema of receipt.schema.names) {
        await fixture.schemas.drop(schema).catch(() => undefined);
      }
    }
    await fixture.dispose();
  }
}

describe("kill matrix (§8)", () => {
  it("declares all 28 mutants with distinct targets and coupled checks only in C8, C10 and R", () => {
    const list = mutants();
    expect(list.length).toBe(28);
    expect(matrixProblems(list)).toEqual([]);
  });

  it("kills every mutant at its declared target with zero undeclared collateral failures", async () => {
    const clean = await runMutant(null);
    expect(clean).toEqual([]);

    const survivors: string[] = [];
    const collateral: string[] = [];
    for (const mutant of mutants()) {
      const failing = await runMutant(mutant);
      if (!failing.includes(mutant.target)) {
        survivors.push(`${mutant.id} survived (expected ${mutant.target}; got [${failing.join(", ")}])`);
        continue;
      }
      const targetStep = stepOf(mutant.target);
      const outside = failing.filter(
        (check) => check !== mutant.target && !mutant.coupled.includes(check) && stepOf(check) !== targetStep,
      );
      if (outside.length > 0) {
        collateral.push(`${mutant.id} failed outside (${targetStep} + [${mutant.coupled.join(",")}]): [${outside.join(", ")}]`);
      }
    }
    expect({ survivors, collateral }).toEqual({ survivors: [], collateral: [] });
  }, 1_800_000);
});
