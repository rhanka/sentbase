/**
 * Model-variant regression tests for PR #53 review findings (P0-1, P1-2, P1-3, P1-4, P1-7, P1-8).
 */

import { describe, expect, it } from "vitest";
import { createPrivateKey } from "node:crypto";
import { readFileSync } from "node:fs";
import { modelFixture, type ModelFixtureOptions } from "./host.js";
import { runOAuthStoreConformanceV1, type StepId } from "../src/conformance/index.js";
import { runWithFixtures } from "../src/conformance/run.js";
import { catalogDigest } from "../src/conformance/support/catalog.js";
import { loadFixtures } from "../src/conformance/support/fixtures.js";
import { rowValues } from "../src/conformance/support/rows.js";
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
      expect(c2.checks.find((c) => c.id === "c2.race")).toEqual({ id: "c2.race", result: "pass" });
      expect(c2.checks.find((c) => c.id === "c2.rotate")?.result).toBe("pass");
      expect(c2.checks.find((c) => c.id === "c2.client-binding")?.result).toBe("pass");
      expect(c2.checks.find((c) => c.id === "c2.expiry")?.result).toBe("pass");
    } finally {
      if (receipt) {
        for (const schema of receipt.schema.names) {
          await fixture.schemas.drop(schema).catch(() => undefined);
        }
      }
      await fixture.dispose();
    }
  }, 180_000);

  it("P1-4: catalogDigest reflects function body changes and sequence setting changes, and rowValues pages past 5000 rows", async () => {
    const fixture = await modelFixture({
      connectionString: PG_URL,
      lockfilePath: new URL("../../../package-lock.json", import.meta.url).pathname,
      suiteVersion: "0.1.0-pre.1",
      epoch: vectors.epoch,
      policy: { refreshTtlSeconds: 604800, authCodeTtlSeconds: 60, jwksPropagationSeconds: 30 },
    });
    const schema = "l03p14_" + Math.random().toString(16).slice(2, 10);
    try {
      await fixture.schemas.create(schema);
      await fixture.adminSql.query(
        `CREATE FUNCTION "${schema}".l03_fn(x integer) RETURNS integer LANGUAGE sql AS $$ SELECT x + 1 $$`,
      );
      await fixture.adminSql.query(`CREATE SEQUENCE "${schema}".l03_seq START WITH 1 INCREMENT BY 1`);
      const before = await catalogDigest(fixture.adminSql, schema);

      await fixture.adminSql.query(
        `CREATE OR REPLACE FUNCTION "${schema}".l03_fn(x integer) RETURNS integer LANGUAGE sql AS $$ SELECT x + 2 $$`,
      );
      const afterFn = await catalogDigest(fixture.adminSql, schema);
      expect(afterFn).not.toBe(before);

      await fixture.adminSql.query(`ALTER SEQUENCE "${schema}".l03_seq INCREMENT BY 5`);
      const afterSeq = await catalogDigest(fixture.adminSql, schema);
      expect(afterSeq).not.toBe(afterFn);

      await fixture.adminSql.query(`CREATE TABLE "${schema}".l03_big (id integer PRIMARY KEY)`);
      await fixture.adminSql.query(`INSERT INTO "${schema}".l03_big (id) SELECT generate_series(1, 5005)`);
      const rows = await rowValues(fixture.adminSql, {
        schema,
        tables: ["l03_big"],
        versionMarker: { table: "l03_big", column: "id" },
        signingKeys: { table: "l03_big", kidColumn: "id", envelopeColumns: [], kekRefColumns: ["id"] },
        refreshTokens: { table: "l03_big" },
      });
      expect(rows.length).toBe(5005);
    } finally {
      await fixture.schemas.drop(schema).catch(() => undefined);
      await fixture.dispose();
    }
  }, 180_000);

  it("P1-7: c8.revoke-then-refresh stays green when revokeFamily is delayed by an extra round trip", async () => {
    const receipt = await runVariant(["C8"], {
      mutate: (subject) => ({
        ...subject,
        refresh: {
          ...subject.refresh,
          async revokeFamily(tx, familyId) {
            await subject.session.clientOf(tx).query("SELECT pg_sleep(0.15)");
            return subject.refresh.revokeFamily(tx, familyId);
          },
        },
      }),
    });
    const c8 = receipt.cases.find((c) => c.id === "C8")!;
    expect(c8.checks.find((c) => c.id === "c8.revoke-then-refresh")).toEqual({
      id: "c8.revoke-then-refresh",
      result: "pass",
    });
  }, 180_000);

  it("P1-8: fails c10.errors with secret-found when a host boot refusal carries a registered canary in ref", async () => {
    const receipt = await runVariant(["C6", "C10"], {
      mutateFixture: (fixture) => {
        const origBoot = fixture.boot;
        fixture.boot = async (opts) => {
          const res = await origBoot(opts);
          if (!res.ok && opts.kek === "empty") {
            const leaked = Buffer.from(fixture.kek.testMaterial()[0]!).toString("hex");
            return { ok: false, error: { v: 1, code: res.error.code, ref: "boot-ref:" + leaked } };
          }
          return res;
        };
      },
    });
    const c10 = receipt.cases.find((c) => c.id === "C10")!;
    const errCheck = c10.checks.find((c) => c.id === "c10.errors");
    expect(errCheck?.result).toBe("fail");
    expect(errCheck?.code).toBe("secret-found");
  }, 180_000);
});
