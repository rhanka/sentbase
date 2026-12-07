/**
 * Full L0-3 conformance run on the model subject and model token function (§8, §10 Lot C exit proof).
 *
 * Exercises all ten cases (C1–C10) and all five route probes (R) in a single unpartitioned call
 * to `runOAuthStoreConformanceV1`, verifies the sealed receipt with `verifyReceiptV1`, confirms
 * zero `sbcanary-` secret leakage in the receipt text, and confirms an in-repo receipt is
 * `admissible: false` with explicit reasons.
 */

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { readFileSync } from "node:fs";
import { modelFixture, type ModelFixture } from "./host.js";
import { runOAuthStoreConformanceV1 } from "../src/conformance/index.js";
import { verifyReceiptV1, type CaseReceiptV1 } from "../src/receipt/index.js";

const PG_URL = process.env.L03_PG_URL ?? "postgres://l03:l03@127.0.0.1:55432/l03";
const vectors = JSON.parse(readFileSync(new URL("../fixtures/v1/vectors.json", import.meta.url), "utf8")) as {
  epoch: string;
};

let fixture: ModelFixture;

beforeAll(async () => {
  fixture = await modelFixture({
    connectionString: PG_URL,
    lockfilePath: new URL("../../../package-lock.json", import.meta.url).pathname,
    suiteVersion: "0.1.0-pre.1",
    epoch: vectors.epoch,
    policy: { refreshTtlSeconds: 604800, authCodeTtlSeconds: 60, jwksPropagationSeconds: 30 },
  });
}, 180_000);

afterAll(async () => {
  if (fixture) await fixture.dispose();
});

function notPassing(cases: CaseReceiptV1[]): string[] {
  return cases.flatMap((entry) =>
    entry.checks
      .filter((check) => check.result !== "pass")
      .map(
        (check) =>
          `${entry.id}.${check.id}:${check.result}${check.code ? "/" + check.code : ""}${check.ref ? " " + check.ref : ""}`,
      ),
  );
}

describe("full L0-3 conformance run on the model", () => {
  it("passes all ten cases (C1-C10) and all five route probes (R)", async () => {
    const diagnostics: string[] = [];
    const receipt = await runOAuthStoreConformanceV1(fixture, {
      onDiagnostic: (line) => diagnostics.push(line),
    });

    const failingCases = notPassing(receipt.cases);
    const failingProbes =
      receipt.routeProbes.status === "covered"
        ? receipt.routeProbes.checks
            .filter((check) => check.result !== "pass")
            .map((check) => `R.${check.id}:${check.result}${check.code ? "/" + check.code : ""}${check.ref ? " " + check.ref : ""}`)
        : ["R:N-A"];

    expect({ failingCases, failingProbes, diagnostics }).toEqual({
      failingCases: [],
      failingProbes: [],
      diagnostics: [],
    });
    expect(receipt.cases.map((entry) => entry.id)).toEqual([
      "C1",
      "C2",
      "C3",
      "C4",
      "C5",
      "C6",
      "C7",
      "C8",
      "C9",
      "C10",
    ]);
    expect(receipt.cases.every((entry) => entry.result === "pass")).toBe(true);
    expect(receipt.routeProbes.status).toBe("covered");
    if (receipt.routeProbes.status === "covered") {
      expect(receipt.routeProbes.checks.every((check) => check.result === "pass")).toBe(true);
    }
    expect(verifyReceiptV1(receipt)).toEqual({ ok: true, issues: [] });
    expect(JSON.stringify(receipt)).not.toContain("sbcanary-");
    // §10 acceptance (3): an in-repo receipt is always inadmissible and names why.
    expect(receipt.admissible).toBe(false);
    expect(receipt.inadmissibleReasons).toEqual(
      expect.arrayContaining(["workspace-link", "prerelease-suite"]),
    );
  }, 600_000);
});
