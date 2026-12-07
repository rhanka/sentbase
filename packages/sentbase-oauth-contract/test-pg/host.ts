/**
 * The model's host fixture (§3.5, §8).
 *
 * A fixture is one run's worth of world: four schemas, one KEK, one clock, one world, one
 * membership harness. `boot()` hands the suite a subject; `recover()` unwraps the keys with every
 * subject closed; `logs` holds the lines `c10` scans. It is a double, not a candidate: it exists so
 * the suite has something to run against before a library is published, and it is never packed.
 */

import { execFileSync } from "node:child_process";
import {
  createPrivateKey,
} from "node:crypto";
import { Pool } from "pg";
import type {
  GrantV1,
  HostFixtureV1,
  HostRoutes,
  KekVariant,
  OAuthStoresSubjectV1,
  RecoveredKeys,
  Result,
  SchemaManifestV1,
  SqlPort,
  TestClockPort,
  Tx,
} from "../src/ports/index.js";
import type { InstrumentedKekProviderV1 } from "../src/ports/index.js";
import { instrumentSql } from "../src/conformance/support/instrument-sql.js";
import { fileURLToPath } from "node:url";
import { createHostSchema, dropHostSchema, modelMembership, modelWorld, readMembership } from "./model/host.js";
import { modelKek, type ModelKek } from "./model/kek.js";
import { manifest as schemaManifest, migrate } from "./model/schema.js";
import { modelRoutes } from "./model/routes.js";
import { modelSubject, type ModelSubject } from "./model/subject.js";
import { envelopeAad, openPrivateKey } from "./model/jwks.js";

export const v = 1 as const;

export interface MutateContext {
  schema: string;
  now: () => Date;
  logs: string[];
  adminSql: SqlPort;
  policy: {
    accessTokenTtlSeconds: number;
    refreshTtlSeconds: number;
    authCodeTtlSeconds: number;
    jwksPropagationSeconds: number;
    verificationSkewSeconds: number;
  };
}

export interface ModelFixtureOptions {
  connectionString: string;
  /** Where the run's `package-lock.json` lives; the suite reads it for §6. */
  lockfilePath: string;
  suiteVersion: string;
  /** The epoch the frozen vectors name. */
  epoch: string;
  policy: { refreshTtlSeconds: number; authCodeTtlSeconds: number; jwksPropagationSeconds: number };
  logs?: string[];
  /** Mount the in-process model token function (default: true). */
  mountRoutes?: boolean;
  /** Concurrent race loser handling for the model refresh store (default: `revoke-family`). */
  c2RaceLoserPolicy?: "revoke-family" | "refuse-only";
  /**
   * The kill matrix's seam (§8): a mutant decorates every subject this fixture boots, so a
   * deliberately wrong library can be run through the real suite. Omitted by every other caller,
   * which is what keeps the model itself unmutated.
   */
  mutate?: (subject: ModelSubject, ctx: MutateContext) => OAuthStoresSubjectV1;
  /** Optional fixture-level hook for mutants that alter boot, migrate, recover, or routes (§8). */
  mutateFixture?: (fixture: ModelFixture, helpers: { pool: Pool; logs: string[]; bootModel: (schema: string) => Promise<OAuthStoresSubjectV1> }) => void;
}

export interface ModelFixture extends HostFixtureV1 {
  readonly v: 1;
  /** The model subject currently open, for a test that wants the internals. */
  readonly kek: ModelKek;
  dispose(): Promise<void>;
}

/** A clock that starts at the frozen epoch and only moves when the suite says so. */
function testClock(epoch: string): TestClockPort {
  let offset = 0;
  const base = new Date(epoch).getTime();
  return {
    now: () => new Date(base + offset),
    advance(ms: number): void {
      if (!Number.isFinite(ms) || ms < 0) return;
      offset += ms;
    },
  };
}

/**
 * Whether the checkout the model runs from carries changes git can see. §6 makes a receipt from a
 * dirty tree inadmissible, and this run is always in-repo, so the model reports the truth instead
 * of a constant: it asks git in the package directory, and refuses to guess when git is missing.
 */
function treeIsDirty(): boolean {
  if (process.env.L03_TREE_DIRTY === "1") return true;
  if (process.env.L03_TREE_DIRTY === "0") return false;
  try {
    const out = execFileSync("git", ["status", "--porcelain"], {
      cwd: fileURLToPath(new URL("..", import.meta.url)),
      encoding: "utf8",
      stdio: ["ignore", "pipe", "ignore"],
    });
    return out.trim().length > 0;
  } catch {
    return true;
  }
}

/** The checked-out commit, read the same way, so a receipt names the bytes it ran against. */
function treeSha(): string {
  if (process.env.L03_SHA) return process.env.L03_SHA;
  try {
    return execFileSync("git", ["rev-parse", "HEAD"], {
      cwd: fileURLToPath(new URL("..", import.meta.url)),
      encoding: "utf8",
      stdio: ["ignore", "pipe", "ignore"],
    }).trim();
  } catch {
    return "0".repeat(40);
  }
}

export async function modelFixture(options: ModelFixtureOptions): Promise<ModelFixture> {
  const logs = options.logs ?? [];
  // The race checks hold one transaction per racer, and they prepare each round while those
  // transactions are in flight: a pool sized to `racers` alone makes the round's own setup queue
  // behind the race it is preparing. The headroom is what keeps a race check measuring contention
  // on a row rather than a wait for a connection.
  const pool = new Pool({ connectionString: options.connectionString, max: 24 });
  const adminPool = new Pool({ connectionString: options.connectionString, max: 4 });
  const instrumented = instrumentSql(pool);
  const adminSql: SqlPort = adminPool;
  const clock = testClock(options.epoch);
  const kek = modelKek();
  const open: ModelSubject[] = [];
  let mainSchema = "";

  await createHostSchema(adminSql);

  const makeSubject = (schema: string, provider: InstrumentedKekProviderV1): OAuthStoresSubjectV1 => {
    const subject = modelSubject({
      sql: instrumented,
      schema,
      kek: provider,
      now: clock.now,
      policy: {
        refreshTtlSeconds: options.policy.refreshTtlSeconds,
        jwksPropagationSeconds: options.policy.jwksPropagationSeconds,
        accessTokenTtlSeconds: ACCESS_TOKEN_TTL_SECONDS,
        verificationSkewSeconds: VERIFICATION_SKEW_SECONDS,
      },
      ...(options.c2RaceLoserPolicy === undefined ? {} : { c2RaceLoserPolicy: options.c2RaceLoserPolicy }),
      kekAvailable: async (ref) => kek.serves(ref),
      logs,
    });
    open.push(subject);
    return options.mutate === undefined
      ? subject
      : options.mutate(subject, {
          schema,
          now: clock.now,
          logs,
          adminSql,
          policy: {
            accessTokenTtlSeconds: ACCESS_TOKEN_TTL_SECONDS,
            refreshTtlSeconds: options.policy.refreshTtlSeconds,
            authCodeTtlSeconds: options.policy.authCodeTtlSeconds,
            jwksPropagationSeconds: options.policy.jwksPropagationSeconds,
            verificationSkewSeconds: VERIFICATION_SKEW_SECONDS,
          },
        });
  };

  const boot = async (opts: {
    schema: string;
    kek?: KekVariant;
  }): Promise<Result<OAuthStoresSubjectV1, "kek_unavailable" | "kek_refused" | "schema_ahead">> => {
    const variant = opts.kek ?? "active";
    if (variant === "missing") return { ok: false, error: { v: 1, code: "kek_unavailable" } };
    if (variant === "empty" || variant === "known-fallback") return { ok: false, error: { v: 1, code: "kek_refused" } };
    const provider = kek.variant(variant);
    if (provider === null) return { ok: false, error: { v: 1, code: "kek_unavailable" } };
    try {
      // A boot reads the version marker first: a database ahead of the library is refused, not
      // used, and that refusal is what `c9.downgrade` observes.
      const ahead = await adminSql.query(`SELECT version FROM "${opts.schema}".l03_version LIMIT 1`);
      const version = Number(ahead.rows[0]?.version ?? 0);
      if (version > MIGRATION_HEAD_VERSION) return { ok: false, error: { v: 1, code: "schema_ahead" } };
      await provider.activeKeyRef();
    } catch {
      return { ok: false, error: { v: 1, code: "kek_unavailable" } };
    }
    return { ok: true, value: makeSubject(opts.schema, provider) };
  };

  const withAdmin = async <T>(work: () => Promise<T>): Promise<T> => {
    try {
      return await work();
    } catch (error) {
      logs.push("model.fixture: " + String((error as { code?: unknown }).code ?? "error"));
      throw error;
    }
  };

  const recover = async (opts: { schema: string }): Promise<Result<RecoveredKeys, "kek_unavailable" | "envelope_invalid">> => {
    for (const subject of open.splice(0, open.length)) await subject.close();
    return withAdmin(async () => {
      try {
        await kek.provider.activeKeyRef();
      } catch {
        return { ok: false as const, error: { v: 1 as const, code: "kek_unavailable" as const } };
      }
      const rows = await adminSql.query(
        `SELECT kid, alg, public_jwk, wrapped_key, wrapped_dek, aad, kek_provider, kek_id, kek_version
           FROM "${opts.schema}".l03_signing_keys ORDER BY kid`,
      );
      const recovered: RecoveredKeys = [];
      for (const row of rows.rows) {
        const ref = { providerId: String(row.kek_provider), keyId: String(row.kek_id), version: String(row.kek_version) };
        if (!kek.serves(ref)) return { ok: false as const, error: { v: 1 as const, code: "kek_unavailable" as const } };
        try {
          const aad = envelopeAad(String(row.kid), String(row.alg), row.public_jwk as Record<string, string>);
          const dataKey = await kek.provider.unwrap(ref, new Uint8Array(row.wrapped_dek as Buffer), aad);
          recovered.push({
            kid: String(row.kid),
            privateKeyPkcs8: openPrivateKey(new Uint8Array(row.wrapped_key as Buffer), dataKey, aad),
          });
        } catch {
          return { ok: false as const, error: { v: 1 as const, code: "envelope_invalid" as const } };
        }
      }
      return { ok: true as const, value: recovered };
    });
  };

  const membership = modelMembership({
    invalidate: (tx, key) => invalidateThrough(open.at(-1) ?? null, tx, key),
    withTransaction: async <T>(fn: (tx: unknown) => Promise<T>): Promise<T> => {
      const subject = open.at(-1);
      if (subject === undefined) throw new Error("membership: no subject open");
      return subject.withTransaction(fn);
    },
    query: async (text, values) => (await adminSql.query(text, values)).rows,
  });

  const routes: HostRoutes | undefined =
    options.mountRoutes === false
      ? undefined
      : modelRoutes({
          async bootMain() {
            const booted = await boot({ schema: mainSchema, kek: "active" });
            if (!booted.ok) throw new Error("routes:boot:" + booted.error.code);
            return booted.value;
          },
          adminSql,
          now: clock.now,
          authCodeTtlSeconds: options.policy.authCodeTtlSeconds,
          accessTokenTtlSeconds: ACCESS_TOKEN_TTL_SECONDS,
        });

  const fixture: ModelFixture = {
    v: 1,
    host: { id: "l03-model", repo: "rhanka/sentbase", sha: treeSha(), dirty: treeIsDirty() },
    packages: {
      lockfilePath: options.lockfilePath,
      lockfileFormat: "npm-package-lock",
      library: "@sentropic/l0-3-oauth-stores",
      suite: "@sentropic/sentbase-oauth-contract",
      driver: "pg",
    },
    provenance: {
      licenceVerdictRef: "l0-2:model",
      upstream: [],
      ...(routes === undefined ? { routesUnavailableReason: "model: no HTTP issuer is mounted" } : {}),
    },
    sql: instrumented,
    adminSql,
    schemaPrefix: "l03model",
    schemas: {
      async create(name: string): Promise<void> {
        await adminSql.query(`CREATE SCHEMA IF NOT EXISTS "${name}"`);
      },
      async drop(name: string): Promise<void> {
        await adminSql.query(`DROP SCHEMA IF EXISTS "${name}" CASCADE`);
      },
    },
    hostSchemas: ["l03_host"],
    clock,
    kek,
    world: modelWorld(adminSql),
    membership,
    policy: {
      accessTokenTtlSeconds: ACCESS_TOKEN_TTL_SECONDS,
      refreshTtlSeconds: options.policy.refreshTtlSeconds,
      authCodeTtlSeconds: options.policy.authCodeTtlSeconds,
      jwksPropagationSeconds: options.policy.jwksPropagationSeconds,
      verificationSkewSeconds: VERIFICATION_SKEW_SECONDS,
    },
    boot,
    async migrate(opts: { schema: string }) {
      if (mainSchema === "") mainSchema = opts.schema;
      return migrate(pool, opts.schema);
    },
    manifest(opts: { schema: string }): SchemaManifestV1 {
      return schemaManifest(opts.schema);
    },
    recover,
    logs: {
      drain(): string[] {
        return logs.splice(0, logs.length);
      },
    },
    routes,
    dispose: async (): Promise<void> => {
      for (const subject of open.splice(0, open.length)) await subject.close().catch(() => undefined);
      await dropHostSchema(adminSql).catch(() => undefined);
      await pool.end().catch(() => undefined);
      await adminPool.end().catch(() => undefined);
    },
  };
  options.mutateFixture?.(fixture, {
    pool,
    logs,
    bootModel: async (schema) => makeSubject(schema, kek.provider),
  });
  return fixture;
}

const MIGRATION_HEAD_VERSION = 5;

/** The access-token lifetime and accepted skew the model declares to the suite (C4, C5). */
const ACCESS_TOKEN_TTL_SECONDS = 900;
const VERIFICATION_SKEW_SECONDS = 60;

async function invalidateThrough(
  subject: ModelSubject | null,
  tx: Tx,
  key: { principalId: string; tenantId: string; workspaceId?: string },
): Promise<{ revokedFamilies: number }> {
  if (subject === null) return { revokedFamilies: 0 };
  return subject.membership.invalidate(tx, key);
}

/** Exposed so a test can assert the migration head without importing the model schema. */
export const MODEL_MIGRATION_HEAD = MIGRATION_HEAD_VERSION;

export { readMembership, modelSubject };
export type { GrantV1, ModelSubject };
