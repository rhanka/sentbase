/**
 * Kill-matrix mutants for C8–C10 and R (§8, rows 19–28).
 */

import { randomBytes } from "node:crypto";
import type { OAuthStoresSubjectV1, Tx } from "../src/ports/index.js";
import type { Mutant } from "./mutants.js";
import { HOST_SCHEMA } from "./model/host.js";
import { tokenDigest } from "./model/refresh.js";
import { ok, refuse } from "./model/session.js";

export function opsMutants(): Mutant[] {
  return [
    {
      id: "leaf-consumed-in-separate-commit",
      defect: "refresh.rotate commits leaf consumption separately from inserting its successor",
      target: "c8.storage-failure",
      coupled: [],
      apply: (subject, ctx): OAuthStoresSubjectV1 => ({
        ...subject,
        refresh: {
          ...subject.refresh,
          async rotate(tx: Tx, q) {
            const hashed = tokenDigest(q.token);
            const check = (await ctx.adminSql.query(
              `SELECT f.family_id, f.client_id, f.status, f.expires_at, t.consumed_at
                 FROM "${ctx.schema}".l03_refresh_tokens t
                 JOIN "${ctx.schema}".l03_refresh_families f ON f.family_id = t.family_id
                WHERE t.token = $1`,
              [hashed],
            )).rows[0];
            if (
              check &&
              check.consumed_at === null &&
              check.status === "active" &&
              check.client_id === q.clientId &&
              (check.expires_at as Date).getTime() > ctx.now().getTime()
            ) {
              // Consume the leaf out-of-band before the insert trigger can fail the transaction.
              const triggerExists = (await ctx.adminSql.query(
                `SELECT 1 FROM pg_trigger t
                   JOIN pg_class c ON c.oid = t.tgrelid
                   JOIN pg_namespace n ON n.oid = c.relnamespace
                  WHERE n.nspname = $1 AND c.relname = 'l03_refresh_tokens' AND NOT t.tgisinternal`,
                [ctx.schema],
              )).rows.length > 0;
              if (triggerExists) {
                await ctx.adminSql.query(
                  `UPDATE "${ctx.schema}".l03_refresh_tokens SET consumed_at = $2 WHERE token = $1`,
                  [hashed, ctx.now()],
                );
              }
            }
            return subject.refresh.rotate(tx, q);
          },
        },
      }),
    },
    {
      id: "revoke-outside-rotate-lock-order",
      defect: "rotate skips locking the family row, racing past an uncommitted revokeFamily",
      target: "c8.revoke-then-refresh",
      coupled: ["c8.race-mix"],
      apply: (subject, ctx): OAuthStoresSubjectV1 => ({
        ...subject,
        refresh: {
          ...subject.refresh,
          async rotate(tx: Tx, q) {
            const client = subject.session.clientOf(tx);
            const hashed = tokenDigest(q.token);
            // Read without `FOR UPDATE` on `l03_refresh_families`: sees committed `active` even
            // while T1 holds a row lock from `revokeFamily`, and commits a new live leaf.
            const leaves = (await client.query(
              `SELECT t.token, t.family_id, t.consumed_at, f.client_id, f.scope, f.status, f.expires_at
                 FROM "l03_refresh_tokens" t
                 JOIN "l03_refresh_families" f ON f.family_id = t.family_id
                WHERE t.token = $1`,
              [hashed],
            )) as Array<Record<string, unknown>>;
            const row = leaves[0];
            if (!row || row.consumed_at !== null || row.status !== "active" || row.client_id !== q.clientId) {
              return subject.refresh.rotate(tx, q);
            }
            if ((row.expires_at as Date).getTime() <= ctx.now().getTime()) return refuse("invalid_grant");
            // Only bypass the family lock when another backend already holds a lock on this family row.
            const locked = (await ctx.adminSql.query(
              `SELECT 1 FROM pg_locks l
                 JOIN pg_class c ON c.oid = l.relation
                 JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = $1 AND c.relname = 'l03_refresh_families' AND l.mode = 'RowExclusiveLock'`,
              [ctx.schema],
            )).rows.length > 0;
            if (!locked) return subject.refresh.rotate(tx, q);
            // Insert the successor leaf without taking the family lock or waiting on the old leaf's
            // row lock: T1 commits `revoked` while T2 commits a new live leaf (MVCC anomaly).
            const next = randomBytes(32).toString("base64url");
            await client.query(
              `INSERT INTO "l03_refresh_tokens" (token, family_id, expires_at) VALUES ($1, $2, $3)`,
              [tokenDigest(next), String(row.family_id), row.expires_at as Date],
            );
            return ok({
              familyId: String(row.family_id),
              token: next,
              scope: String(row.scope),
              expiresAt: row.expires_at as Date,
            });
          },
        },
      }),
    },
    {
      id: "non-idempotent-migration",
      defect: "replaying migrate reports migrations applied again",
      target: "c9.replay-noop",
      coupled: [],
      mutateFixture: (fixture) => {
        const origMigrate = fixture.migrate;
        fixture.migrate = async (opts) => {
          const res = await origMigrate(opts);
          if (res.ok && res.value.applied.length === 0) {
            return { ok: true, value: { applied: ["0005_refresh_token_family_idx"] } };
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
      id: "non-uniform-code-route-and-missing-no-store",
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
  ];
}
