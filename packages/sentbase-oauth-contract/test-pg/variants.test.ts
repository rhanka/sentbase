/**
 * Model-variant regression tests for PR #53 review findings (P0-1, P1-2, P1-3, P1-4, P1-7, P1-8).
 */

import { describe, expect, it } from "vitest";
import { createPrivateKey } from "node:crypto";
import { readFileSync } from "node:fs";
import { modelFixture, type ModelFixtureOptions } from "./host.js";
import { runOAuthStoreConformanceV1, type StepId } from "../src/conformance/index.js";
import { runWithFixtures } from "../src/conformance/run.js";
import { loadFixtures } from "../src/conformance/support/fixtures.js";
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

  it("P1-2: fails c5.at-rest with secret-found when listPublic exposes private member d", async () => {
    const receipt = await runVariant(["C5"], {
      mutateFixture: (fixture) => {
        const origBoot = fixture.boot;
        const origRecover = fixture.recover;
        fixture.boot = async (opts) => {
          const res = await origBoot(opts);
          if (!res.ok) return res;
          const inner = res.value;
          return {
            ok: true,
            value: {
              ...inner,
              jwks: {
                ...inner.jwks,
                async listPublic() {
                  const list = await inner.jwks.listPublic();
                  const rec = await origRecover({ schema: opts.schema });
                  if (!rec.ok) return list;
                  return list.map((entry) => {
                    const match = rec.value.find((k) => k.kid === entry.kid);
                    if (!match) return entry;
                    const priv = createPrivateKey({
                      key: Buffer.from(match.privateKeyPkcs8),
                      format: "der",
                      type: "pkcs8",
                    }).export({ format: "jwk" }) as Record<string, string>;
                    return { ...entry, jwk: { ...entry.jwk, d: priv.d! } };
                  });
                },
              },
            },
          };
        };
      },
    });
    const c5 = receipt.cases.find((c) => c.id === "C5")!;
    const atRest = c5.checks.find((c) => c.id === "c5.at-rest");
    expect(atRest?.result).toBe("fail");
    expect(atRest?.code).toBe("secret-found");
  }, 180_000);

  it("P1-3: passes c2.race cleanly when fixture policy copy is refuse-only", async () => {
    const baseFixtures = loadFixtures();
    const refuseOnlyFixtures = {
      ...baseFixtures,
      policy: { ...baseFixtures.policy, c2RaceLoserPolicy: "refuse-only" as const },
    };
    const fixture = await modelFixture({
      connectionString: PG_URL,
      lockfilePath: new URL("../../../package-lock.json", import.meta.url).pathname,
      suiteVersion: "0.1.0-pre.1",
      epoch: vectors.epoch,
      policy: { refreshTtlSeconds: 604800, authCodeTtlSeconds: 60, jwksPropagationSeconds: 30 },
      c2RaceLoserPolicy: "refuse-only",
    });
    let receipt: ReceiptV1 | null = null;
    try {
      receipt = await runWithFixtures(fixture, refuseOnlyFixtures, { only: ["C2"] });
      const c2 = receipt.cases.find((c) => c.id === "C2")!;
      expect(c2.checks.filter((c) => c.result !== "pass")).toEqual([]);
      expect(c2.result).toBe("pass");
    } finally {
      if (receipt) {
        for (const schema of receipt.schema.names) {
          await fixture.schemas.drop(schema).catch(() => undefined);
        }
      }
      await fixture.dispose();
    }
  }, 180_000);
});
