/**
 * Lot C work-in-progress driver: the cases this lot authors, against the model.
 */
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { modelFixture, type ModelFixture } from "./host.js";
import { runOAuthStoreConformanceV1, type StepId } from "../src/conformance/index.js";
import type { CaseReceiptV1 } from "../src/receipt/index.js";

const PG_URL = process.env.L03_PG_URL ?? "postgres://l03:l03@127.0.0.1:55432/l03";
const RUN = randomUUID().replace(/-/g, "").slice(0, 12);
const vectors = JSON.parse(readFileSync(new URL("../fixtures/v1/vectors.json", import.meta.url), "utf8")) as { epoch: string };
const LOTS = (process.env.L03_LOTC_ONLY ?? "C3,C4").split(",") as StepId[];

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
afterAll(async () => { if (fixture) await fixture.dispose(); });

describe("lot C", () => {
  it("runs the selected steps on the model", async () => {
    const diagnostics: string[] = [];
    const receipt = await runOAuthStoreConformanceV1(fixture, { only: LOTS, onDiagnostic: (line) => diagnostics.push(line) });
    const mine = (receipt.cases as CaseReceiptV1[]).filter((entry) => LOTS.includes(entry.id as StepId));
    const failing = mine.flatMap((entry) => entry.checks.filter((c) => c.result !== "pass").map((c) => `${entry.id}.${c.id}:${c.result}/${c.code ?? ""} ${c.ref ?? ""}`));
    expect({ failing, diagnostics }).toEqual({ failing: [], diagnostics: [] });
  }, 600_000);
});
