/**
 * Tenant recovery drill (§5.4) — outside the run, outside the L0-3 verdict.
 *
 * Launched by the tenant against a copy it restored. The helper writes nothing, refuses to start
 * on a session that is not read-only, and verifies that the keys it recovers are the ones the
 * tenant saved before the copy was taken.
 */

import { createHash } from "node:crypto";
import { mkdirSync, writeFileSync } from "node:fs";
import { dirname } from "node:path";
import type { CheckReceiptV1, CheckResult } from "../receipt/index.js";
import type { InstrumentedSqlPort, Result, SchemaManifestV1 } from "../ports/index.js";
import { canonicalize } from "../support/jcs.js";
import { SecretRegistry, bytesToUtf8 } from "./support/scan.js";
import { keyForms } from "./support/keyforms.js";
import { probePayload, verifyJws } from "./support/verify.js";
import { createPrivateKey, sign as cryptoSign } from "node:crypto";

export const DRILL_FORMAT = "sentbase.l0-3.recovery-drill/1";

export interface RestoredCopyDrillV1 {
  sql: InstrumentedSqlPort;
  manifest: SchemaManifestV1;
  /** The public document the tenant saved before the copy was taken. */
  expectedJwks: Array<{ kid: string; alg: string; jwk: Record<string, string> }>;
  recover(): Promise<Result<Array<{ kid: string; privateKeyPkcs8: Uint8Array }>, "kek_unavailable" | "envelope_invalid">>;
  logs: { drain(): string[] };
  writeReceiptPath?: string;
}

export interface RecoveryDrillReceiptV1 {
  format: typeof DRILL_FORMAT;
  kids: string[];
  kekRefs: number;
  checks: CheckReceiptV1[];
  startedAt: string;
  finishedAt: string;
  sha256: string;
}

const READ_ONLY_STATEMENT = /^\s*(SELECT|SHOW|BEGIN|START\s+TRANSACTION|COMMIT|ROLLBACK|SET\s+TRANSACTION|RESET)\b/i;

function signJws(alg: string, privateKeyPkcs8: Uint8Array, data: Uint8Array): Uint8Array {
  const key = createPrivateKey({ key: Buffer.from(privateKeyPkcs8), format: "der", type: "pkcs8" });
  return new Uint8Array(cryptoSign(null, data, { key, ...(alg === "ES256" || alg === "ES384" ? { dsaEncoding: "ieee-p1363" as const } : {}) }));
}

function digestOf(receipt: Omit<RecoveryDrillReceiptV1, "sha256"> | RecoveryDrillReceiptV1): string {
  const { sha256: _ignored, ...rest } = receipt as RecoveryDrillReceiptV1;
  return createHash("sha256").update(canonicalize(rest as unknown)).digest("hex");
}

/**
 * How many envelope references the copy holds, counted on the signing-key rows.
 *
 * The drill receipt reports the number and never the refs: a KEK version is not a secret, but a
 * receipt that leaves the tenant's schema carries nothing it does not need, and §6 keeps the same
 * rule for the run's `kek` block.
 */
async function countEnvelopeRefs(drill: RestoredCopyDrillV1): Promise<number> {
  const rows = (
    await drill.sql.query(
      `SELECT count(DISTINCT (kek_provider, kek_id, kek_version))::int AS count
         FROM "${drill.manifest.schema}"."${drill.manifest.signingKeys.table}"`,
    )
  ).rows;
  return Number(rows[0]?.count ?? 0);
}

/**
 * Runs the four checks of §5.4 and writes the drill receipt. `d1.read-only` runs before anything
 * else and, when it fails, `recover()` is never called.
 */
export async function verifyRestoredCopyRecoveryV1(drill: RestoredCopyDrillV1): Promise<RecoveryDrillReceiptV1> {
  const startedAt = new Date();
  const checks: CheckReceiptV1[] = [];
  const registry = new SecretRegistry();
  const record = (id: string, run: () => Promise<CheckResult>): Promise<void> =>
    run().then(
      (result) => {
        checks.push({ id, result });
      },
      () => {
        checks.push({ id, result: "fail", code: "assertion" });
      },
    );

  let recovered: Array<{ kid: string; privateKeyPkcs8: Uint8Array }> = [];
  let readOnly = false;
  let kekRefs = 0;
  await record("d1.read-only", async () => {
    const before = drill.sql.trace().length;
    const rows = (await drill.sql.query("SHOW transaction_read_only")).rows;
    readOnly = String(rows[0]?.transaction_read_only ?? "") === "on";
    if (!readOnly) return "fail";
    const added = drill.sql.trace().slice(before);
    return added.every((entry) => READ_ONLY_STATEMENT.test(entry.text)) ? "pass" : "fail";
  });

  if (readOnly) {
    await record("d2.recover", async () => {
      const recoveredResult = await drill.recover();
      if (!recoveredResult.ok) return "fail";
      recovered = recoveredResult.value;
      const rows = (
        await drill.sql.query(`SELECT count(*)::int AS count FROM "${drill.manifest.schema}"."${drill.manifest.signingKeys.table}"`)
      ).rows;
      // The receipt names how many envelope references the copy holds; the refs themselves stay
      // out of it, as §6 requires of the run receipt's `kek` block.
      kekRefs = await countEnvelopeRefs(drill);
      return recovered.length === Number(rows[0]?.count ?? -1) ? "pass" : "fail";
    });
    await record("d3.match", async () => {
      for (const key of recovered) {
        const published = drill.expectedJwks.find((entry) => entry.kid === key.kid);
        if (!published) return "fail";
        const probe = probePayload(key.kid);
        const signature = signJws(published.alg, key.privateKeyPkcs8, probe);
        if (!verifyJws(published.alg, published.jwk, probe, signature)) return "fail";
      }
      return recovered.length > 0 ? "pass" : "fail";
    });
    await record("d4.no-secret", async () => {
      // Register every recovered key before draining: `logs.drain()` consumes the buffer, so a
      // second pass over it is not available to a later check.
      for (const key of recovered) registry.addPrivateKey(keyForms(key.privateKeyPkcs8));
      const lines = drill.logs.drain();
      const hit = lines.some(
        (line) => registry.scanText(line).length > 0 || registry.scanBytes(bytesToUtf8(line)).length > 0,
      );
      return hit ? "fail" : "pass";
    });
  } else {
    for (const id of ["d2.recover", "d3.match", "d4.no-secret"]) {
      checks.push({ id, result: "not-covered" });
    }
  }

  const body: Omit<RecoveryDrillReceiptV1, "sha256"> = {
    format: DRILL_FORMAT,
    kids: recovered.map((key) => key.kid).sort(),
    kekRefs,
    checks,
    startedAt: startedAt.toISOString(),
    finishedAt: new Date().toISOString(),
  };
  const receipt: RecoveryDrillReceiptV1 = { ...body, sha256: digestOf(body) };
  if (drill.writeReceiptPath) {
    mkdirSync(dirname(drill.writeReceiptPath), { recursive: true });
    writeFileSync(drill.writeReceiptPath, JSON.stringify(receipt, null, 2) + "\n");
  }
  return receipt;
}
