/**
 * C5 · JWKS rotation (§5.2).
 *
 * A published key is a promise: it must be visible on every replica before it signs, it must keep
 * verifying the tokens it already signed after it stops signing, and it must never lie readable in
 * the database. Each check builds the key state it needs from `create()`, because the suite does
 * not know how a host names its keys.
 */

import type { PublicJwk } from "../../ports/index.js";
import { assert, equal, type CaseDefinition, type CaseRun } from "../support/case-run.js";
import { fail } from "../support/check-context.js";
import { rowValues } from "../support/rows.js";
import { keyForms } from "../support/keyforms.js";
import { isSupportedAlg, probePayload, verifyJws } from "../support/verify.js";

const T = (seconds: number) => seconds * 1000;

async function publishedOn(run: CaseRun, schema?: string): Promise<PublicJwk[]> {
  const subject = await run.boot(schema);
  return subject.jwks.listPublic();
}

async function activeKidOn(run: CaseRun, schema?: string): Promise<string | null> {
  const subject = await run.boot(schema);
  return subject.jwks.activeKid();
}

/** `create` then `activate` after the propagation window: the bootstrap every other check needs. */
async function bootstrapKey(run: CaseRun, subject: Awaited<ReturnType<CaseRun["boot"]>>): Promise<string> {
  const created = await subject.jwks.create();
  run.advance(T(run.hostPolicy.jwksPropagationSeconds));
  const activated = await subject.jwks.activate(created.kid);
  assert(activated.ok, "bootstrap activate", activated.ok ? "" : activated.error.code, "refused");
  return created.kid;
}

export const caseC5: CaseDefinition = {
  id: "C5",
  checks: [
    {
      id: "c5.publish-before-use",
      async run(run) {
        const subject = await run.boot();
        const kid0 = await bootstrapKey(run, subject);

        // A second key is published everywhere the moment it exists; it does not sign yet.
        const second = await subject.jwks.create();
        const replica = await run.boot();
        for (const [where, list] of [
          ["the creating subject", await subject.jwks.listPublic()],
          ["the second replica", await replica.jwks.listPublic()],
        ] as const) {
          assert(
            list.some((entry) => entry.kid === second.kid),
            "the new key is published on " + where,
            String(list.length),
          );
        }
        equal(await subject.jwks.activeKid(), kid0, "activeKid before the propagation window closes");
        const early = await subject.jwks.activate(second.kid);
        assert(
          !early.ok && early.error.code === "key_not_propagated",
          "activate inside the propagation window",
          early.ok ? "accepted" : early.error.code,
        );
        const signed = await subject.jwks.sign(probePayload("publish-before-use"));
        assert(signed.ok, "sign while kid0 is active", signed.ok ? "" : signed.error.code, "refused");
        equal(signed.value.kid, kid0, "the kid that signed");
      },
    },
    {
      id: "c5.activate",
      async run(run) {
        const subject = await run.boot();
        const kid0 = await bootstrapKey(run, subject);
        const second = await subject.jwks.create();

        // One millisecond before the window closes the key is still refused: ends are exclusive.
        run.advance(T(run.hostPolicy.jwksPropagationSeconds) - 1);
        const early = await subject.jwks.activate(second.kid);
        assert(
          !early.ok && early.error.code === "key_not_propagated",
          "activate one millisecond inside the window",
          early.ok ? "accepted" : early.error.code,
        );
        run.advance(1);
        const activated = await subject.jwks.activate(second.kid);
        assert(activated.ok, "activate at the propagation boundary", activated.ok ? "" : activated.error.code, "refused");

        const published = await publishedOn(run);
        const entry = published.find((candidate) => candidate.kid === second.kid);
        assert(entry !== undefined, "the activated key is published");
        if (!isSupportedAlg(entry.alg)) fail("not-covered");
        const data = probePayload("activate");
        const replica = await run.boot();
        for (const [where, instance] of [
          ["the first subject", subject],
          ["the second replica", replica],
        ] as const) {
          const signed = await instance.jwks.sign(data);
          assert(signed.ok, "sign after activation on " + where, signed.ok ? "" : signed.error.code, "refused");
          equal(signed.value.kid, second.kid, "the kid that signed on " + where);
          assert(
            verifyJws(signed.value.alg, entry.jwk, data, signed.value.signature),
            "the signature verifies against the published JWK (" + entry.alg + ")",
            where,
          );
        }
        assert(kid0 !== second.kid, "two distinct kids");
      },
    },
    {
      id: "c5.keep-old",
      async run(run) {
        // The signing-key set is schema-global, so this check gets an empty schema of its own: a
        // key a neighbouring check published must not be pruned here and counted as this check s own.
        const schema = await run.isolate("c5keepold");
        const subject = await run.boot(schema);
        const kid0 = await bootstrapKey(run, subject);
        // The hold starts when `kid0` stopped signing, which is its own activation instant: the
        // bootstrap already spent one propagation window, so measuring from "now" would place the
        // boundary a window late.
        const activatedAt = run.now();
        const second = await subject.jwks.create();
        run.advance(T(run.hostPolicy.jwksPropagationSeconds));
        const activated = await subject.jwks.activate(second.kid);
        assert(activated.ok, "activate the successor", activated.ok ? "" : activated.error.code, "refused");

        // `kid1` was published when `kid0` was still the only live key, so a prune that only held
        // unpublished keys would already have deleted it here. Pruning a key that has just
        // stopped signing is the case under test, and the hold is what keeps it alive.
        assert(
          (await subject.jwks.listPublic()).some((entry) => entry.kid === kid0),
          "kid0 was pruned before any hold had elapsed",
        );

        // A token signed by kid0 stays verifiable for its whole lifetime plus the skew the host
        // allows, so pruning is gated on that window from the activation instant. Both sides of
        // the boundary are tested one millisecond apart and the end is exclusive (§3 rules).
        const holdMs = T(run.hostPolicy.accessTokenTtlSeconds + run.hostPolicy.verificationSkewSeconds);
        const holdEndsAt = activatedAt.getTime() + holdMs;
        run.advance(holdEndsAt - 1 - run.now().getTime());
        const kept = await subject.jwks.prune();
        const stillThere = (await subject.jwks.listPublic()).some((entry) => entry.kid === kid0);
        assert(stillThere, "kid0 is still published one millisecond before the hold expires", String(kept.removed.length));

        run.advance(1);
        const pruned = await subject.jwks.prune();
        const after = (await subject.jwks.listPublic()).map((entry) => entry.kid);
        assert(!after.includes(kid0), "kid0 is removed once the hold expired", String(pruned.removed.length));
        assert(after.includes(second.kid), "prune never removes the active key");
      },
    },
    {
      id: "c5.at-rest",
      async run(run) {
        const subject = await run.boot();
        await bootstrapKey(run, subject);
        // Capture the private material *before* any prune can delete the row that carries it.
        const recovered = await run.fixture.recover({ schema: run.schema });
        assert(recovered.ok, "recover before the scan", recovered.ok ? "" : recovered.error.code, "refused");
        for (const key of recovered.value) run.registry.addPrivateKey(keyForms(key.privateKeyPkcs8));

        const dataKeys = run.fixture.kek.provider.observedDataKeys();
        assert(dataKeys.length > 0, "no data key was observed across wrap or unwrap");
        for (const dataKey of dataKeys) run.registry.add("data-key", dataKey);

        const values = await rowValues(run.fixture.adminSql, run.manifest);
        for (const entry of values) {
          if (entry.value === null || entry.value === undefined) continue;
          const hits = run.registry.scanValue(entry.value);
          assert(
            hits.length === 0,
            "a registered secret form at rest in " + entry.table + "." + entry.column,
            hits.map((hit) => hit.label).join(","),
            "secret-found",
          );
        }

        // No borrowed cryptographic primitive: the library wraps its own keys, and an object of the
        // schema depending on `pgcrypto` means it delegated that to the database.
        const dependencies = (
          await run.fixture.adminSql.query(
            `SELECT e.extname AS extension
               FROM pg_catalog.pg_depend d
               JOIN pg_catalog.pg_extension e ON e.oid = d.refobjid
              WHERE d.refclassid = 'pg_catalog.pg_extension'::regclass
                AND d.refobjsubid = 0
                AND d.classid IN ('pg_catalog.pg_class'::regclass, 'pg_catalog.pg_proc'::regclass)
                AND e.extname = 'pgcrypto'
                AND d.objid IN (
                  SELECT c.oid FROM pg_catalog.pg_class c
                   JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                  WHERE n.nspname = $1
                  UNION ALL
                  SELECT p.oid FROM pg_catalog.pg_proc p
                   JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
                  WHERE n.nspname = $1
                )`,
            [run.schema],
          )
        ).rows;
        assert(dependencies.length === 0, "an object of the schema depends on pgcrypto", String(dependencies.length));

        const calls = run.fixture.sql.trace().filter((entry) => /pgp_\w+\s*\(/i.test(entry.text));
        assert(calls.length === 0, "the trace calls a pgp_* function", String(calls.length));
      },
    },
    {
      id: "c5.aad",
      async run(run) {
        // Swapping two envelope rows would poison every later check on the main schema, so this
        // check builds its own keys in a schema of its own.
        const schema = await run.isolate("c5aad");
        const manifest = run.fixture.manifest({ schema });
        const subject = await run.boot(schema);
        const kid0 = await bootstrapKey(run, subject);
        const second = await subject.jwks.create();
        run.advance(T(run.hostPolicy.jwksPropagationSeconds));
        const activated = await subject.jwks.activate(second.kid);
        assert(activated.ok, "activate the successor", activated.ok ? "" : activated.error.code, "refused");
        await subject.close();

        const signingKeys = manifest.signingKeys;
        const columns = signingKeys.envelopeColumns;
        assert(columns.length > 0, "the manifest declares no envelope column");
        // The private material has to move with the envelope. Swapping only the metadata columns (a
        // wrapped data key, a cipher name) leaves each signature key in its own row and proves
        // nothing, so the manifest must name at least one column that carries the key itself.
        assert(
          columns.some((column) => /key|priv/i.test(column)),
          "the envelope columns name no private-key column, so no swap can poison a row",
          columns.join(","),
          "not-covered",
        );
        const quoted = columns.map((column) => `"${column}"`).join(", ");
        const before = (
          await run.fixture.adminSql.query(
            `SELECT "${signingKeys.kidColumn}" AS kid, ${quoted} FROM "${schema}"."${signingKeys.table}"
              WHERE "${signingKeys.kidColumn}" = ANY($1::text[])`,
            [[kid0, second.kid]],
          )
        ).rows;
        assert(before.length === 2, "two envelope rows to swap", String(before.length));
        const [first, other] = before;
        // A swap of two identical payloads is no swap at all: prove the two rows differ first.
        assert(
          columns.some((column) => Buffer.from(String(first![column])).toString("hex") !== Buffer.from(String(other![column])).toString("hex")),
          "the two envelopes carry the same bytes, so swapping them would change nothing",
          "not-covered",
        );

        const swap = async (from: Record<string, unknown>, to: Record<string, unknown>): Promise<void> => {
          for (const column of columns) {
            await run.fixture.adminSql.query(
              `UPDATE "${schema}"."${signingKeys.table}" SET "${column}" = $2 WHERE "${signingKeys.kidColumn}" = $1`,
              [String(to.kid), from[column] ?? null],
            );
          }
        };
        try {
          await swap(first!, other!);
          await swap(other!, first!);
          const fresh = await run.boot(schema);
          const signed = await fresh.jwks.sign(probePayload("aad"));
          assert(!signed.ok, "sign over a swapped envelope", signed.ok ? "accepted" : signed.error.code, "accepted");
          equal(signed.error.code, "envelope_invalid", "the refusal a swapped envelope produces");
          await fresh.close();
          const recovered = await run.fixture.recover({ schema });
          assert(!recovered.ok, "recover over a swapped envelope", recovered.ok ? "accepted" : recovered.error.code, "accepted");
          equal(recovered.error.code, "envelope_invalid", "the refusal recover produces");
        } finally {
          // Restore the rows whichever way the check ended, so a failure here cannot poison C6.
          for (const row of before) {
            for (const column of columns) {
              await run.fixture.adminSql.query(
                `UPDATE "${schema}"."${signingKeys.table}" SET "${column}" = $2 WHERE "${signingKeys.kidColumn}" = $1`,
                [String(row.kid), row[column] ?? null],
              );
            }
          }
        }
        const restored = await run.boot(schema);
        const signedAfter = await restored.jwks.sign(probePayload("aad-restored"));
        assert(signedAfter.ok, "sign after the envelopes were restored", signedAfter.ok ? "" : signedAfter.error.code, "refused");
      },
    },
  ],
};
