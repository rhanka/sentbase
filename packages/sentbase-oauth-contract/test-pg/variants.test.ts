/**
 * Model-variant regression tests for PR #53 review findings (P0-1, P1-2, P1-3, P1-4, P1-7, P1-8).
 */

import { describe, expect, it } from "vitest";
import { readFileSync } from "node:fs";
import { modelFixture, type ModelFixtureOptions } from "./host.js";
import { runOAuthStoreConformanceV1, type StepId } from "../src/conformance/index.js";
import type { ReceiptV1 } from "../src/receipt/index.js";

const PG_URL = process.env.L03_PG_URL ?? "postgres://l03:l03@127.0.0.1:55432/l03";
const vectors = JSON.parse(readFileSync(new URL("../fixtures/v1/vectors.json", import.meta.url), "utf8")) as {
  epoch: string;
};

async function runVariant(
  only: StepId[],
  overrides: Partial<ModelFixtureOptions> = {},
): Promise<ReceiptV1> {
  const fixture = await modelFixture({
    connectionString: PG_URL,
    lockfilePath: new URL("../../../package-lock.json", import.meta.url).pathname,
    suiteVersion: "0.1.0-pre.1",
    epoch: vectors.epoch,
    policy: { refreshTtlSeconds: 604800, authCodeTtlSeconds: 60, jwksPropagationSeconds: 30 },
    ...overrides,
  });
  let receipt: ReceiptV1 | null = null;
  try {
    receipt = await runOAuthStoreConformanceV1(fixture, { only });
    return receipt;
  } finally {
    if (receipt) {
      for (const schema of receipt.schema.names) {
        await fixture.schemas.drop(schema).catch(() => undefined);
      }
    }
    await fixture.dispose();
  }
}

describe("model variants for review findings", () => {
  it("P0-1: fails c5.activate when listPublic publishes a mismatched alg for a P-256 key", async () => {
    const receipt = await runVariant(["C5"], {
      mutate: (subject) => ({
        ...subject,
        jwks: {
          ...subject.jwks,
          async listPublic() {
            const list = await subject.jwks.listPublic();
            return list.map((entry) => ({ ...entry, alg: "ES384" }));
          },
        },
      }),
    });
    const c5 = receipt.cases.find((c) => c.id === "C5")!;
    expect(c5.checks.find((c) => c.id === "c5.activate")?.result).toBe("fail");
  }, 180_000);
});
