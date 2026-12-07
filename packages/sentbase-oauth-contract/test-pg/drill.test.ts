/**
 * The tenant recovery drill (§5.4), against a read-only session of the model database.
 *
 * The drill is not part of the run and not part of the L0-3 verdict: the tenant restores a copy,
 * launches `verifyRestoredCopyRecoveryV1` against it, and gets a receipt of its own. What this
 * file proves is the part of §5.4 that a tenant cannot check for itself afterwards: the helper
 * refuses to start on a session that is not read-only, and the four checks it then reports.
 *
 * The read-only session is the model database opened with `default_transaction_read_only=on`,
 * which is the closest a test can get to the tenant's restored copy without restoring one.
 */

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Pool } from "pg";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { randomUUID } from "node:crypto";
import { modelFixture, type ModelFixture } from "./host.js";
import { manifest as schemaManifest } from "./model/schema.js";
import { modelSubject } from "./model/subject.js";
import type { ModelSubject } from "./model/subject.js";
import { instrumentSql } from "../src/conformance/support/instrument-sql.js";
import type { InstrumentedSqlPort, Result, SchemaManifestV1 } from "../src/ports/index.js";
import {
  DRILL_FORMAT,
  verifyRestoredCopyRecoveryV1,
  type RestoredCopyDrillV1,
} from "../src/conformance/drill.js";
import { keyForms } from "../src/conformance/support/keyforms.js";

const PG_URL = process.env.L03_PG_URL ?? "postgres://l03:l03@127.0.0.1:55432/l03";
const RUN = randomUUID().replace(/-/g, "").slice(0, 12);
const SCHEMA = `l03drill_${RUN}`;
const vectors = JSON.parse(readFileSync(new URL("../fixtures/v1/vectors.json", import.meta.url), "utf8")) as {
  epoch: string;
};

let fixture: ModelFixture;
let subject: ModelSubject;
/** The public document a tenant would have saved before the copy was taken. */
let expectedJwks: Array<{ kid: string; alg: string; jwk: Record<string, string> }> = [];
/** What `recover` returned while the copy was still writable; the "recovered" set of the drill. */
let saveable: Array<{ kid: string; privateKeyPkcs8: Uint8Array }> = [];
const scratch: string[] = [];
const pools: Pool[] = [];

/**
 * A pool over the same database, opened read-only, and its instrumented view: the drill takes an
 * `InstrumentedSqlPort`, exactly as a host hands the suite one.
 */
async function readOnlySql(options: { readOnly: boolean }): Promise<InstrumentedSqlPort> {
  const pool = new Pool({
    connectionString: PG_URL,
    max: 2,
    options: options.readOnly ? "-c default_transaction_read_only=on" : undefined,
  });
  pools.push(pool);
  return instrumentSql(pool);
}

function drillOver(
  sql: InstrumentedSqlPort,
  overrides: Partial<RestoredCopyDrillV1> = {},
): RestoredCopyDrillV1 {
  const manifest: SchemaManifestV1 = schemaManifest(SCHEMA);
  return {
    sql,
    manifest,
    expectedJwks,
    recover: async () => ({ ok: true, value: saveable }) as Result<typeof saveable, "kek_unavailable" | "envelope_invalid">,
    logs: { drain: () => [] },
    ...overrides,
  };
}

beforeAll(async () => {
  fixture = await modelFixture({
    connectionString: PG_URL,
    lockfilePath: new URL("../../../package-lock.json", import.meta.url).pathname,
    suiteVersion: "0.1.0-pre.1",
    epoch: vectors.epoch,
    policy: { refreshTtlSeconds: 604800, authCodeTtlSeconds: 60, jwksPropagationSeconds: 30 },
  });
  await fixture.schemas.create(SCHEMA);
  const migrated = await fixture.migrate({ schema: SCHEMA });
  expect(migrated.ok).toBe(true);
  subject = modelSubject({
    sql: fixture.sql,
    schema: SCHEMA,
    kek: fixture.kek.provider,
    now: () => fixture.clock.now(),
    policy: { refreshTtlSeconds: 604800, jwksPropagationSeconds: 30, accessTokenTtlSeconds: 900, verificationSkewSeconds: 0 },
    kekAvailable: async (ref) => fixture.kek.serves(ref),
    logs: [],
  });
  // Two keys, so the drill has to recover more than a single row: the first is activated once the
  // propagation window the model declares has elapsed, the second is only published.
  const first = await subject.jwks.create();
  fixture.clock.advance(30_000);
  expect((await subject.jwks.activate(first.kid)).ok).toBe(true);
  await subject.jwks.create();
  expectedJwks = await subject.jwks.listPublic();
  await subject.close();
  const recovered = await fixture.recover({ schema: SCHEMA });
  expect(recovered.ok).toBe(true);
  if (recovered.ok) saveable = recovered.value;
}, 180_000);

afterAll(async () => {
  for (const pool of pools) await pool.end().catch(() => undefined);
  for (const dir of scratch) rmSync(dir, { recursive: true, force: true });
  if (fixture) {
    await fixture.schemas.drop(SCHEMA).catch(() => undefined);
    await fixture.dispose();
  }
});

const ids = (receipt: { checks: Array<{ id: string; result: string }> }): string[] =>
  receipt.checks.map((check) => check.id + ":" + check.result);

describe("verifyRestoredCopyRecoveryV1", () => {
  it("refuses to start on a writable session, and never calls recover", async () => {
    const sql = await readOnlySql({ readOnly: false });
    let recovered = 0;
    const receipt = await verifyRestoredCopyRecoveryV1(drillOver(sql, {
      recover: async () => {
        recovered++;
        return { ok: true, value: saveable } as Result<typeof saveable, "kek_unavailable" | "envelope_invalid">;
      },
    }));
    expect(recovered).toBe(0);
    expect(receipt.format).toBe(DRILL_FORMAT);
    expect(ids(receipt)).toEqual([
      "d1.read-only:fail",
      "d2.recover:not-covered",
      "d3.match:not-covered",
      "d4.no-secret:not-covered",
    ]);
    // "writes nothing" is checked on the trace, after the fact: a write that happened would be
    // here even though the session refused it.
    const written = sql.trace().filter((entry) => !READ_ONLY.test(entry.text));
    expect(written.map((entry) => entry.text)).toEqual([]);
  }, 60_000);

  it("passes its four checks against a read-only session and the saved document", async () => {
    const sql = await readOnlySql({ readOnly: true });
    const receipt = await verifyRestoredCopyRecoveryV1(drillOver(sql));
    expect(receipt.checks.map((check) => check.result)).toEqual(["pass", "pass", "pass", "pass"]);
    expect(receipt.kids).toEqual(expectedJwks.map((entry) => entry.kid).sort());
    expect(receipt.sha256).toMatch(/^[0-9a-f]{64}$/);
  }, 60_000);

  it("fails d2 when recover returns fewer keys than the copy holds", async () => {
    const sql = await readOnlySql({ readOnly: true });
    const receipt = await verifyRestoredCopyRecoveryV1(drillOver(sql, {
      recover: async () => ({ ok: true, value: saveable.slice(0, 1) }) as Result<typeof saveable, "kek_unavailable" | "envelope_invalid">,
    }));
    // `d3` verifies the keys that did come back; it is `d2` that compares the count with the copy.
    expect(ids(receipt)).toEqual([
      "d1.read-only:pass",
      "d2.recover:fail",
      "d3.match:pass",
      "d4.no-secret:pass",
    ]);
  }, 60_000);

  it("fails d2 when recover is refused", async () => {
    const sql = await readOnlySql({ readOnly: true });
    const receipt = await verifyRestoredCopyRecoveryV1(drillOver(sql, {
      recover: async () => ({ ok: false, error: { v: 1, code: "kek_unavailable" } }) as Result<typeof saveable, "kek_unavailable" | "envelope_invalid">,
    }));
    expect(ids(receipt)).toEqual([
      "d1.read-only:pass",
      "d2.recover:fail",
      "d3.match:fail",
      "d4.no-secret:pass",
    ]);
  }, 60_000);

  it("fails d3 when a recovered key is not the one the tenant saved", async () => {
    const sql = await readOnlySql({ readOnly: true });
    // Each `kid` is checked against the JWK the tenant saved for it, so handing one key back under
    // the other's name is exactly the failure the drill exists to catch.
    const swapped = saveable.map((key, index) =>
      index === 0 ? { kid: key.kid, privateKeyPkcs8: saveable[1]!.privateKeyPkcs8 } : key,
    );
    const receipt = await verifyRestoredCopyRecoveryV1(drillOver(sql, {
      recover: async () => ({ ok: true, value: swapped }) as Result<typeof saveable, "kek_unavailable" | "envelope_invalid">,
    }));
    expect(receipt.checks.find((check) => check.id === "d3.match")?.result).toBe("fail");
  }, 60_000);

  it("fails d4 when a recovered key reaches the log", async () => {
    const sql = await readOnlySql({ readOnly: true });
    const leak = Buffer.from(keyForms(saveable[0]!.privateKeyPkcs8)[0]!).toString("base64");
    const receipt = await verifyRestoredCopyRecoveryV1(drillOver(sql, {
      logs: { drain: () => ["dr: restored key " + leak] },
    }));
    expect(receipt.checks.find((check) => check.id === "d4.no-secret")?.result).toBe("fail");
  }, 60_000);

  it("writes the drill receipt where the tenant asked, with no key material in it", async () => {
    const dir = mkdtempSync(join(tmpdir(), "l03-drill-"));
    scratch.push(dir);
    const path = join(dir, "l0-3-recovery-drill.json");
    const sql = await readOnlySql({ readOnly: true });
    const receipt = await verifyRestoredCopyRecoveryV1(drillOver(sql, { writeReceiptPath: path }));
    const text = readFileSync(path, "utf8");
    expect(JSON.parse(text)).toEqual(receipt);
    for (const key of saveable) {
      for (const form of keyForms(key.privateKeyPkcs8)) {
        expect(text.includes(Buffer.from(form).toString("base64"))).toBe(false);
        expect(text.includes(Buffer.from(form).toString("hex"))).toBe(false);
      }
    }
    expect(text).not.toContain("PRIVATE KEY-----");
  }, 60_000);

  it("fails d1 when recover issues a non-read-only statement on the traced pool", async () => {
    const sql = await readOnlySql({ readOnly: true });
    const receipt = await verifyRestoredCopyRecoveryV1(
      drillOver(sql, {
        recover: async () => {
          // Even if the database rejects the write, the trace records the attempted statement.
          await sql.query(`DELETE FROM "${SCHEMA}".l03_signing_keys WHERE false`).catch(() => undefined);
          return { ok: true, value: saveable } as Result<typeof saveable, "kek_unavailable" | "envelope_invalid">;
        },
      }),
    );
    expect(receipt.checks.find((check) => check.id === "d1.read-only")?.result).toBe("fail");
  }, 60_000);

  it("P1-5: counts kekRefs using renamed manifest kekRefColumns and fails closed on missing columns", async () => {
    await fixture.adminSql.query(
      `CREATE TABLE "${SCHEMA}".renamed_keys AS
         SELECT kid,
                kek_provider AS kms_provider,
                kek_id AS kms_key_id,
                kek_version AS kms_version
           FROM "${SCHEMA}".l03_signing_keys`,
    );
    const sql = await readOnlySql({ readOnly: true });
    const baseManifest = schemaManifest(SCHEMA);
    const renamedManifest: SchemaManifestV1 = {
      ...baseManifest,
      signingKeys: {
        ...baseManifest.signingKeys,
        table: "renamed_keys",
        kekRefColumns: ["kms_provider", "kms_key_id", "kms_version"],
      },
    };
    const okReceipt = await verifyRestoredCopyRecoveryV1(drillOver(sql, { manifest: renamedManifest }));
    expect(okReceipt.checks.map((c) => c.result)).toEqual(["pass", "pass", "pass", "pass"]);
    expect(okReceipt.kekRefs).toBe(1);

    const brokenManifest: SchemaManifestV1 = {
      ...baseManifest,
      signingKeys: {
        ...baseManifest.signingKeys,
        table: "renamed_keys",
        kekRefColumns: ["nonexistent_col"],
      },
    };
    const failReceipt = await verifyRestoredCopyRecoveryV1(drillOver(sql, { manifest: brokenManifest }));
    expect(failReceipt.checks.find((c) => c.id === "d2.recover")?.result).toBe("fail");
  }, 60_000);
});

/** The statements §5.4 d1 allows after the read-only refusal: reads and transaction control. */
const READ_ONLY = /^\s*(SELECT|SHOW|BEGIN|START\s+TRANSACTION|COMMIT|ROLLBACK|SET\s+TRANSACTION|RESET)\b/i;
