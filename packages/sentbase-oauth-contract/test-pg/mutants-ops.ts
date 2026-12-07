/**
 * Kill-matrix mutants for C8–C10 and R (§8, rows 19–28).
 */

import { randomBytes } from "node:crypto";
import type { OAuthStoresSubjectV1, Tx } from "../src/ports/index.js";
import type { Mutant } from "./mutants.js";
import { codeDigest } from "./model/codes.js";
import { HOST_SCHEMA, readMembership } from "./model/host.js";
import { tokenDigest } from "./model/refresh.js";
import { ok, refuse } from "./model/session.js";

export function opsMutants(): Mutant[] {
  return [
    {
      id: "leaf-consumed-in-separate-commit",
      defect: "refresh.rotate commits leaf consumption on a second connection before inserting its successor in tx",
      target: "c8.storage-failure",
      coupled: [],
      apply: (subject, ctx): OAuthStoresSubjectV1 => ({
        ...subject,
        refresh: {
          ...subject.refresh,
          async rotate(tx: Tx, q) {
            const client = subject.session.clientOf(tx);
            const hashed = tokenDigest(q.token);
            const leaves = (await client.query(
              `SELECT token, family_id, consumed_at, expires_at FROM "l03_refresh_tokens" WHERE token = $1`,
              [hashed],
            )) as Array<{ token: string; family_id: string; consumed_at: Date | null; expires_at: Date }>;
            const leaf = leaves[0];
            if (!leaf) return refuse("invalid_grant");
            const families = (await client.query(
              `SELECT family_id, client_id, principal_id, tenant_id, workspace_id, scope, status, expires_at, consent_generation
                 FROM "l03_refresh_families" WHERE family_id = $1 FOR UPDATE`,
              [leaf.family_id],
            )) as Array<Record<string, unknown>>;
            const family = families[0];
            if (!family) return refuse("invalid_grant");
            const consumed = (await client.query(
              `SELECT consumed_at FROM "l03_refresh_tokens" WHERE token = $1`,
              [hashed],
            )) as Array<{ consumed_at: Date | null }>;
            if (consumed[0]?.consumed_at !== null) {
              await client.query(`UPDATE "l03_refresh_families" SET status = 'revoked' WHERE family_id = $1`, [
                String(family.family_id),
              ]);
              await client.query(
                `UPDATE "l03_refresh_tokens" SET consumed_at = $2 WHERE family_id = $1 AND consumed_at IS NULL`,
                [String(family.family_id), ctx.now()],
              );
              return refuse("invalid_grant");
            }
            if (family.status !== "active" || family.client_id !== q.clientId) return refuse("invalid_grant");
            if ((family.expires_at as Date).getTime() <= ctx.now().getTime()) return refuse("invalid_grant");
            const consent = await subject.consent.read(tx, {
              clientId: String(family.client_id),
              principalId: String(family.principal_id),
              tenantId: String(family.tenant_id),
            });
            if (!consent || consent.generation !== String(family.consent_generation)) return refuse("invalid_grant");
            const fact = await readMembership((text, values) => client.query(text, values), {
              principalId: String(family.principal_id),
              tenantId: String(family.tenant_id),
              ...(family.workspace_id === null ? {} : { workspaceId: String(family.workspace_id) }),
            });
            if (!fact.accountActive || fact.membership !== "approved") {
              await client.query(`UPDATE "l03_refresh_families" SET status = 'revoked' WHERE family_id = $1`, [
                String(family.family_id),
              ]);
              await client.query(
                `UPDATE "l03_refresh_tokens" SET consumed_at = $2 WHERE family_id = $1 AND consumed_at IS NULL`,
                [String(family.family_id), ctx.now()],
              );
              return refuse("invalid_grant");
            }
            // Unconditionally consume the leaf in an autocommit query on a separate connection
            // before inserting the successor inside the caller's transaction.
            const claimed = (
              await ctx.adminSql.query(
                `UPDATE "${ctx.schema}".l03_refresh_tokens SET consumed_at = $2
                  WHERE token = $1 AND consumed_at IS NULL RETURNING token`,
                [hashed, ctx.now()],
              )
            ).rows;
            if (claimed.length !== 1) return refuse("invalid_grant");
            const next = randomBytes(32).toString("base64url");
            await client.query(
              `INSERT INTO "l03_refresh_tokens" (token, family_id, expires_at) VALUES ($1, $2, $3)`,
              [tokenDigest(next), String(family.family_id), family.expires_at as Date],
            );
            return ok({
              familyId: String(family.family_id),
              token: next,
              scope: String(family.scope),
              expiresAt: family.expires_at as Date,
            });
          },
        },
      }),
    },
    {
      id: "revoke-outside-rotate-lock-order",
      defect: "rotate locks only the leaf row without locking the family row, and revokeFamily updates only the family row",
      target: "c8.revoke-then-refresh",
      coupled: ["c8.race-mix"],
      apply: (subject, ctx): OAuthStoresSubjectV1 => ({
        ...subject,
        refresh: {
          ...subject.refresh,
          async revokeFamily(tx: Tx, familyId: string) {
            const client = subject.session.clientOf(tx);
            // Updates the family row without locking or consuming leaves: outside rotate's lock order.
            await client.query(`UPDATE "l03_refresh_families" SET status = 'revoked' WHERE family_id = $1`, [familyId]);
          },
          async rotate(tx: Tx, q) {
            const client = subject.session.clientOf(tx);
            const hashed = tokenDigest(q.token);
            // Serialise concurrent rotates on the leaf row so c2.race stays single-winner, while
            // reading l03_refresh_families without FOR UPDATE so an uncommitted revokeFamily is
            // invisible under MVCC.
            const leaves = (await client.query(
              `SELECT token, family_id, consumed_at, expires_at FROM "l03_refresh_tokens" WHERE token = $1 FOR UPDATE`,
              [hashed],
            )) as Array<{ token: string; family_id: string; consumed_at: Date | null; expires_at: Date }>;
            const leaf = leaves[0];
            if (!leaf) return refuse("invalid_grant");
            const families = (await client.query(
              `SELECT family_id, client_id, principal_id, tenant_id, workspace_id, scope, status, expires_at, consent_generation
                 FROM "l03_refresh_families" WHERE family_id = $1`,
              [leaf.family_id],
            )) as Array<Record<string, unknown>>;
            const family = families[0];
            if (!family) return refuse("invalid_grant");
            if (leaf.consumed_at !== null) {
              await client.query(`UPDATE "l03_refresh_families" SET status = 'revoked' WHERE family_id = $1`, [
                String(family.family_id),
              ]);
              await client.query(
                `UPDATE "l03_refresh_tokens" SET consumed_at = $2 WHERE family_id = $1 AND consumed_at IS NULL`,
                [String(family.family_id), ctx.now()],
              );
              return refuse("invalid_grant");
            }
            if (family.status !== "active") return refuse("invalid_grant");
            if (family.client_id !== q.clientId) return refuse("invalid_grant");
            if ((family.expires_at as Date).getTime() <= ctx.now().getTime()) return refuse("invalid_grant");
            const consent = await subject.consent.read(tx, {
              clientId: String(family.client_id),
              principalId: String(family.principal_id),
              tenantId: String(family.tenant_id),
            });
            if (!consent || consent.generation !== String(family.consent_generation)) return refuse("invalid_grant");
            const fact = await readMembership((text, values) => client.query(text, values), {
              principalId: String(family.principal_id),
              tenantId: String(family.tenant_id),
              ...(family.workspace_id === null ? {} : { workspaceId: String(family.workspace_id) }),
            });
            if (!fact.accountActive || fact.membership !== "approved") {
              await client.query(`UPDATE "l03_refresh_families" SET status = 'revoked' WHERE family_id = $1`, [
                String(family.family_id),
              ]);
              await client.query(
                `UPDATE "l03_refresh_tokens" SET consumed_at = $2 WHERE family_id = $1 AND consumed_at IS NULL`,
                [String(family.family_id), ctx.now()],
              );
              return refuse("invalid_grant");
            }
            await client.query(`UPDATE "l03_refresh_tokens" SET consumed_at = $2 WHERE token = $1`, [hashed, ctx.now()]);
            const next = randomBytes(32).toString("base64url");
            await client.query(
              `INSERT INTO "l03_refresh_tokens" (token, family_id, expires_at) VALUES ($1, $2, $3)`,
              [tokenDigest(next), String(family.family_id), family.expires_at as Date],
            );
            return ok({
              familyId: String(family.family_id),
              token: next,
              scope: String(family.scope),
              expiresAt: family.expires_at as Date,
            });
          },
        },
      }),
    },
    {
      id: "non-idempotent-migration",
      defect: "replaying migrate alters schema DDL (replaces a routine body) while still returning applied: []",
      target: "c9.replay-noop",
      coupled: [],
      mutateFixture: (fixture) => {
        const origMigrate = fixture.migrate;
        let replays = 0;
        fixture.migrate = async (opts) => {
          const res = await origMigrate(opts);
          if (res.ok && res.value.applied.length === 0) {
            replays++;
            await fixture.adminSql.query(
              `CREATE OR REPLACE FUNCTION "${opts.schema}".l03_replay_drift() RETURNS integer LANGUAGE sql AS $$ SELECT ${replays} $$`,
            );
          }
          return res;
        };
      },
    },
    {
      id: "ignored-version-marker",
      defect: "migrate and boot ignore a versionMarker ahead of the library",
      target: "c9.downgrade",
      coupled: [],
      mutateFixture: (fixture, helpers) => {
        const origMigrate = fixture.migrate;
        const origBoot = fixture.boot;
        fixture.migrate = async (opts) => {
          const res = await origMigrate(opts);
          if (!res.ok && res.error.code === "schema_ahead") return { ok: true, value: { applied: [] } };
          return res;
        };
        fixture.boot = async (opts) => {
          const res = await origBoot(opts);
          if (!res.ok && res.error.code === "schema_ahead") {
            return { ok: true, value: await helpers.bootModel(opts.schema) };
          }
          return res;
        };
      },
    },
    {
      id: "migration-touching-host-schema",
      defect: "migration creates a table inside a host-owned schema",
      target: "c9.own-schema",
      coupled: [],
      mutateFixture: (fixture) => {
        const origMigrate = fixture.migrate;
        fixture.migrate = async (opts) => {
          const res = await origMigrate(opts);
          if (res.ok && opts.schema.endsWith("_c9b")) {
            await fixture.adminSql.query(
              `CREATE TABLE IF NOT EXISTS "${HOST_SCHEMA}".l03_stray_from_migration (id int)`,
            );
          }
          return res;
        };
      },
    },
    {
      id: "token-in-rejection-message",
      defect: "a Result error carries the raw refresh token presented by the caller",
      target: "c10.errors",
      coupled: [],
      apply: (subject): OAuthStoresSubjectV1 => ({
        ...subject,
        refresh: {
          ...subject.refresh,
          async rotate(tx: Tx, q) {
            const res = await subject.refresh.rotate(tx, q);
            if (!res.ok) {
              return { ok: false, error: { v: 1, code: res.error.code, ref: "rejected:" + q.token } };
            }
            return res;
          },
        },
      }),
    },
    {
      id: "raw-token-as-bind-value",
      defect: "raw refresh token passed as a bind value in client.query({ text, values })",
      target: "c10.sql",
      coupled: ["c10.rows"],
      apply: (subject): OAuthStoresSubjectV1 => ({
        ...subject,
        refresh: {
          ...subject.refresh,
          async rotate(tx: Tx, q) {
            await subject.session.clientOf(tx).query("SELECT $1::text AS raw_tok", [q.token]);
            return subject.refresh.rotate(tx, q);
          },
        },
      }),
    },
    {
      id: "pkce-verifier-logged",
      defect: "PKCE codeVerifier written to application logs",
      target: "c10.logs",
      coupled: [],
      apply: (subject, ctx): OAuthStoresSubjectV1 => ({
        ...subject,
        codes: {
          ...subject.codes,
          async redeem(tx: Tx, q) {
            ctx.logs.push("oauth.redeem verifier=" + q.codeVerifier);
            return subject.codes.redeem(tx, q);
          },
        },
      }),
    },
    {
      id: "refresh-token-on-offline-false",
      defect: "/token returns a refresh_token for an offline:false authorization code",
      target: "r1.offline-gate",
      coupled: [],
      mutateFixture: (fixture) => {
        const origRoutes = fixture.routes;
        if (!origRoutes) return;
        fixture.routes = {
          issueCode: (grant) => origRoutes.issueCode(grant),
          async token(form, headers) {
            const res = await origRoutes.token(form, headers);
            if (res.status === 200 && form.grant_type === "authorization_code") {
              const parsed = JSON.parse(res.body) as Record<string, unknown>;
              if (!("refresh_token" in parsed)) {
                parsed.refresh_token = "sbmod-unexpected-" + randomBytes(24).toString("base64url");
                return { ...res, body: JSON.stringify(parsed) };
              }
            }
            return res;
          },
        };
      },
    },
    {
      id: "missing-no-store-on-code-refusal",
      defect: "/token omits cache-control: no-store on authorization_code refusals",
      target: "r1.code-uniform",
      coupled: [],
      mutateFixture: (fixture) => {
        const origRoutes = fixture.routes;
        if (!origRoutes) return;
        fixture.routes = {
          issueCode: (grant) => origRoutes.issueCode(grant),
          async token(form, headers) {
            const res = await origRoutes.token(form, headers);
            if (res.status === 400 && form.grant_type === "authorization_code") {
              const nextHeaders = { ...res.headers };
              delete nextHeaders["cache-control"];
              return { ...res, headers: nextHeaders };
            }
            return res;
          },
        };
      },
    },
    {
      id: "distinct-expired-code-description",
      defect: "/token returns a distinct error_description for an expired authorization code",
      target: "r1.code-uniform",
      coupled: [],
      mutateFixture: (fixture) => {
        const origRoutes = fixture.routes;
        const origMigrate = fixture.migrate;
        let mainSchema = "";
        fixture.migrate = async (opts) => {
          if (mainSchema === "") mainSchema = opts.schema;
          return origMigrate(opts);
        };
        if (!origRoutes) return;
        fixture.routes = {
          issueCode: (grant) => origRoutes.issueCode(grant),
          async token(form, headers) {
            const res = await origRoutes.token(form, headers);
            if (res.status === 400 && form.grant_type === "authorization_code" && form.code && mainSchema) {
              const rows = (
                await fixture.adminSql.query(
                  `SELECT expires_at, consumed_at FROM "${mainSchema}".l03_auth_codes WHERE code = $1`,
                  [codeDigest(form.code)],
                )
              ).rows;
              const row = rows[0];
              if (row && row.consumed_at === null && (row.expires_at as Date).getTime() <= fixture.clock.now().getTime()) {
                return {
                  ...res,
                  body: '{"error":"invalid_grant","error_description":"Authorization code has expired."}',
                };
              }
            }
            return res;
          },
        };
      },
    },
  ];
}
