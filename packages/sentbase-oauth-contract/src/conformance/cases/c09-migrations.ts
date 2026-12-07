/**
 * C9 · migrations (§5.2).
 *
 * Operates on the three empty, unmigrated scratch schemas (`_c9a`, `_c9b`, `_c9c`) allocated at
 * preflight. Proves ordered migration ids, idempotent replay with unchanged catalogue digest,
 * concurrent migration convergence, non-interference with host schemas/extensions/roles/sentinel,
 * refusal on a schema version ahead of the library, and complete schema isolation.
 */

import type { Tx } from "../../ports/index.js";
import { assert, equal, type CaseDefinition, type CaseRun } from "../support/case-run.js";
import { catalogDigest, extensionList, roleList, schemaList, tableNames } from "../support/catalog.js";

interface C9Baseline {
  hostDigests: Map<string, string>;
  extensions: string[];
  roles: string[];
  schemas: string[];
  sentinelSchemaDigest: string;
}

const baselines = new WeakMap<CaseRun, C9Baseline>();

async function readMarker(run: CaseRun, schema: string): Promise<number> {
  const manifest = run.fixture.manifest({ schema });
  const rows = (
    await run.fixture.adminSql.query(
      `SELECT "${manifest.versionMarker.column}" AS value FROM "${schema}"."${manifest.versionMarker.table}" LIMIT 1`,
    )
  ).rows;
  return Number(rows[0]?.value ?? 0);
}

export const caseC9: CaseDefinition = {
  id: "C9",
  setup: async (run) => {
    const { c9b } = run.scratchSchemas;
    // Before migrating `_c9b`, snapshot global state and create the `host_sentinel` table + row (§5.2 c9.own-schema).
    await run.fixture.adminSql.query(`CREATE TABLE "${c9b}".host_sentinel (id integer PRIMARY KEY, label text NOT NULL)`);
    await run.fixture.adminSql.query(`INSERT INTO "${c9b}".host_sentinel (id, label) VALUES (1, 'keep')`);

    const hostDigests = new Map<string, string>();
    for (const hostSchema of run.fixture.hostSchemas) {
      hostDigests.set(hostSchema, await catalogDigest(run.fixture.adminSql, hostSchema, hostSchema));
    }
    baselines.set(run, {
      hostDigests,
      extensions: await extensionList(run.fixture.adminSql),
      roles: await roleList(run.fixture.adminSql),
      schemas: await schemaList(run.fixture.adminSql),
      sentinelSchemaDigest: await catalogDigest(run.fixture.adminSql, c9b, c9b),
    });
  },
  checks: [
    {
      id: "c9.ordered",
      async run(run) {
        const { c9a, c9b } = run.scratchSchemas;
        const first = await run.fixture.migrate({ schema: c9a });
        assert(first.ok, "migrate _c9a", first.ok ? "" : first.error.code, "refused");
        const second = await run.fixture.migrate({ schema: c9b });
        assert(second.ok, "migrate _c9b", second.ok ? "" : second.error.code, "refused");

        const idsA = first.value.applied;
        const idsB = second.value.applied;
        assert(idsA.length > 0, "applied ids non-empty");
        for (let i = 1; i < idsA.length; i++) {
          assert(idsA[i - 1]! < idsA[i]!, "applied ids strictly increasing", `${idsA[i - 1]} >= ${idsA[i]}`);
        }
        equal(idsB, idsA, "applied ids identical across _c9a and _c9b");
      },
    },
    {
      id: "c9.replay-noop",
      async run(run) {
        const { c9a } = run.scratchSchemas;
        const before = await catalogDigest(run.fixture.adminSql, c9a, "schema");
        const replayed = await run.fixture.migrate({ schema: c9a });
        assert(replayed.ok, "second migrate on _c9a", replayed.ok ? "" : replayed.error.code, "refused");
        equal(replayed.value.applied, [], "second migrate applied nothing");
        const after = await catalogDigest(run.fixture.adminSql, c9a, "schema");
        equal(after, before, "catalogue digest unchanged on replay");
      },
    },
    {
      id: "c9.concurrent",
      async run(run) {
        const { c9a, c9c } = run.scratchSchemas;
        const [left, right] = await Promise.all([
          run.fixture.migrate({ schema: c9c }),
          run.fixture.migrate({ schema: c9c }),
        ]);
        assert(left.ok, "first concurrent migrate on _c9c", left.ok ? "" : left.error.code, "refused");
        assert(right.ok, "second concurrent migrate on _c9c", right.ok ? "" : right.error.code, "refused");
        const digestA = await catalogDigest(run.fixture.adminSql, c9a, "schema");
        const digestC = await catalogDigest(run.fixture.adminSql, c9c, "schema");
        equal(digestC, digestA, "concurrently migrated _c9c matches _c9a");
      },
    },
    {
      id: "c9.own-schema",
      async run(run) {
        const { c9b } = run.scratchSchemas;
        const baseline = baselines.get(run);
        assert(baseline !== undefined, "c9 setup baseline");

        // Sentinel structure and row unchanged.
        const sentinelRows = (
          await run.fixture.adminSql.query(`SELECT id, label FROM "${c9b}".host_sentinel ORDER BY id`)
        ).rows;
        equal(sentinelRows, [{ id: 1, label: "keep" }], "host_sentinel row unchanged");

        const sentinelCols = (
          await run.fixture.adminSql.query(
            `SELECT column_name, data_type, is_nullable
               FROM information_schema.columns
              WHERE table_schema = $1 AND table_name = 'host_sentinel'
              ORDER BY ordinal_position`,
            [c9b],
          )
        ).rows;
        equal(
          sentinelCols,
          [
            { column_name: "id", data_type: "integer", is_nullable: "NO" },
            { column_name: "label", data_type: "text", is_nullable: "NO" },
          ],
          "host_sentinel structure unchanged",
        );

        // Host schemas, extensions, roles and schema list unchanged.
        for (const [hostSchema, beforeDigest] of baseline.hostDigests.entries()) {
          const afterDigest = await catalogDigest(run.fixture.adminSql, hostSchema, hostSchema);
          equal(afterDigest, beforeDigest, "host schema " + hostSchema + " altered by migration");
        }
        equal(await extensionList(run.fixture.adminSql), baseline.extensions, "extension list altered");
        equal(await roleList(run.fixture.adminSql), baseline.roles, "role list altered");
        equal(await schemaList(run.fixture.adminSql), baseline.schemas, "schema list altered");

        // Every table of `_c9b` other than `host_sentinel` is listed in `manifest().tables`.
        const manifestTables = new Set(run.fixture.manifest({ schema: c9b }).tables);
        const actualTables = (await tableNames(run.fixture.adminSql, c9b)).filter((name) => name !== "host_sentinel");
        for (const table of actualTables) {
          assert(manifestTables.has(table), "unlisted table created in _c9b", table);
        }
      },
    },
    {
      id: "c9.downgrade",
      async run(run) {
        const { c9a } = run.scratchSchemas;
        const manifest = run.fixture.manifest({ schema: c9a });
        const head = await readMarker(run, c9a);
        const before = await catalogDigest(run.fixture.adminSql, c9a, "schema");
        await run.fixture.adminSql.query(
          `UPDATE "${c9a}"."${manifest.versionMarker.table}" SET "${manifest.versionMarker.column}" = $1`,
          [head + 1],
        );
        try {
          const mig = await run.fixture.migrate({ schema: c9a });
          assert(!mig.ok, "migrate on ahead schema must refuse", "accepted", "accepted");
          equal(mig.error.code, "schema_ahead", "migrate schema_ahead code");

          const booted = await run.fixture.boot({ schema: c9a, kek: "active" });
          if (booted.ok) await booted.value.close().catch(() => undefined);
          assert(!booted.ok, "boot on ahead schema must refuse", "accepted", "accepted");
          equal(booted.error.code, "schema_ahead", "boot schema_ahead code");

          const after = await catalogDigest(run.fixture.adminSql, c9a, "schema");
          equal(after, before, "catalogue digest unchanged on schema_ahead");
        } finally {
          await run.fixture.adminSql.query(
            `UPDATE "${c9a}"."${manifest.versionMarker.table}" SET "${manifest.versionMarker.column}" = $1`,
            [head],
          );
        }
      },
    },
    {
      id: "c9.two-schemas",
      async run(run) {
        const { c9a, c9b } = run.scratchSchemas;
        const subjectA = await run.boot(c9a);
        const subjectB = await run.boot(c9b);

        for (const [label, subject] of [
          ["c9a", subjectA],
          ["c9b", subjectB],
        ] as const) {
          const pkce = run.pkce();
          const code = run.secret("authorization-code");
          const payload = run.code({ codeChallenge: pkce.challenge });
          await subject.withTransaction(async (tx: Tx) => subject.codes.save(tx, code, payload));
          const redeemed = await subject.withTransaction(async (tx: Tx) =>
            subject.codes.redeem(tx, {
              code,
              clientId: payload.clientId,
              redirectUri: payload.redirectUri,
              codeVerifier: pkce.verifier,
            }),
          );
          assert(redeemed.ok, "redeem on " + label, redeemed.ok ? "" : redeemed.error.code, "refused");
          equal(redeemed.value, payload, "redeemed payload on " + label);
        }

        // A code saved in `_c9a` is unknown in `_c9b`.
        const pkce = run.pkce();
        const isolatedCode = run.secret("authorization-code");
        const isolatedPayload = run.code({ codeChallenge: pkce.challenge });
        await subjectA.withTransaction(async (tx: Tx) => subjectA.codes.save(tx, isolatedCode, isolatedPayload));
        const cross = await subjectB.withTransaction(async (tx: Tx) =>
          subjectB.codes.redeem(tx, {
            code: isolatedCode,
            clientId: isolatedPayload.clientId,
            redirectUri: isolatedPayload.redirectUri,
            codeVerifier: pkce.verifier,
          }),
        );
        assert(!cross.ok && cross.error.code === "invalid_grant", "code from _c9a unknown in _c9b", "accepted", "accepted");

        await run.close(subjectA);
        await run.close(subjectB);
      },
    },
  ],
};
