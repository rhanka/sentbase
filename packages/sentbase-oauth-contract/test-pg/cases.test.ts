/**
 * The suite against the model (§8): C1, C2, C7 and C8, the four cases Lot B authored.
 *
 * This is the RED/GREEN loop the design names: a check that fails here is either a case bug or a
 * model bug, and the receipt says which check by id. The run is partial (`opts.only`), so the
 * receipt is inadmissible on purpose; what matters is the per-check result.
 */

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { readFileSync } from "node:fs";
import { randomUUID } from "node:crypto";
import { modelFixture, type ModelFixture } from "./host.js";
import { runOAuthStoreConformanceV1, type StepId } from "../src/conformance/index.js";
import type { CaseReceiptV1 } from "../src/receipt/index.js";

const PG_URL = process.env.L03_PG_URL ?? "postgres://l03:l03@127.0.0.1:55432/l03";
const RUN = randomUUID().replace(/-/g, "").slice(0, 12);

const vectors = JSON.parse(readFileSync(new URL("../fixtures/v1/vectors.json", import.meta.url), "utf8")) as {
  epoch: string;
};
const policy = JSON.parse(readFileSync(new URL("../fixtures/v1/policy.json", import.meta.url), "utf8")) as {
  maxAccessTokenTtlSeconds: number;
};

const LOTS: StepId[] = ["C1", "C2", "C7", "C8"];

let fixture: ModelFixture;
const schemas = {
  main: `l03cases_${RUN}`,
  c9a: `l03cases_${RUN}_c9a`,
  c9b: `l03cases_${RUN}_c9b`,
  c9c: `l03cases_${RUN}_c9c`,
};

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
  if (!fixture) return;
  await fixture.dispose();
});

/** Every check that did not pass, as `CASE.check:result/code/ref`, so a failure names itself. */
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

describe("conformance run · C1 C2 C7 C8 on the model", () => {
  it("passes every check of the four cases", async () => {
    const diagnostics: string[] = [];
    const receipt = await runOAuthStoreConformanceV1(fixture, {
      only: LOTS,
      onDiagnostic: (line) => diagnostics.push(line),
    });
    const cases = receipt.cases as CaseReceiptV1[];
    const mine = cases.filter((entry) => LOTS.includes(entry.id as StepId));
    expect(mine.map((entry) => entry.id)).toEqual(LOTS);
    // A failure names its own reason: the run keeps the diagnostic lines out of the receipt.
    expect({ failing: notPassing(mine), diagnostics }).toEqual({ failing: [], diagnostics: [] });
    for (const entry of mine) expect(entry.result).toBe("pass");
  }, 600_000);

  it("makes an in-repo partial run inadmissible and says why", async () => {
    const receipt = await runOAuthStoreConformanceV1(fixture, { only: LOTS });
    // §10 acceptance 3: a receipt produced in this repository is refused, and the reasons name
    // each cause. The suite is resolved through the workspace link, the tree carries the branch's
    // own edits, the suite is a prerelease before G2, and the run covered four steps of eleven.
    expect(receipt.admissible).toBe(false);
    expect(receipt.inadmissibleReasons).toEqual(
      expect.arrayContaining(["workspace-link", "suite-mismatch", "dirty-tree", "partial-run", "not-covered-check"]),
    );
  }, 600_000);
});
