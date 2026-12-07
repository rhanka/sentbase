/**
 * The model fixture's own contract (§8): the suite can only be trusted if the double it is tested
 * against is accurate. These checks are the double's, not the library's — they assert the model
 * behaves the way the ports say, so a failure here never indicts a candidate library.
 */

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { modelFixture, type ModelFixture } from "./host.js";
import type { Tx } from "../src/ports/index.js";

const PG_URL = process.env.L03_PG_URL ?? "postgres://l03:l03@127.0.0.1:55432/l03";
const RUN = randomUUID().replace(/-/g, "").slice(0, 12);

const fixtures = JSON.parse(
  readFileSync(new URL("../fixtures/v1/vectors.json", import.meta.url), "utf8"),
) as { epoch: string };
const policy = JSON.parse(readFileSync(new URL("../fixtures/v1/policy.json", import.meta.url), "utf8")) as {
  maxAccessTokenTtlSeconds: number;
};

let fixture: ModelFixture;
const schemas = { main: `l03smoke_${RUN}`, second: `l03smoke_${RUN}_b` };

beforeAll(async () => {
  fixture = await modelFixture({
    connectionString: PG_URL,
    lockfilePath: new URL("../../../package-lock.json", import.meta.url).pathname,
    suiteVersion: "0.1.0-pre.1",
    epoch: fixtures.epoch,
    policy: { refreshTtlSeconds: 604800, authCodeTtlSeconds: 60, jwksPropagationSeconds: 30 },
  });
  await fixture.schemas.create(schemas.main);
  const migrated = await fixture.migrate({ schema: schemas.main });
  expect(migrated.ok).toBe(true);
}, 120_000);

afterAll(async () => {
  if (!fixture) return;
  for (const schema of Object.values(schemas)) await fixture.schemas.drop(schema);
  await fixture.dispose();
});

describe("model fixture", () => {
  it("migrates to the declared head and is idempotent", async () => {
    const again = await fixture.migrate({ schema: schemas.main });
    expect(again.ok).toBe(true);
    // The applied ids are the model's own; the head is whatever the last one says, not a literal
    // this file has to be kept in step with whenever the schema grows.
    if (again.ok) expect(again.value.applied).toEqual([]);
    const manifest = fixture.manifest({ schema: schemas.main });
    const tables = await fixture.adminSql.query(
      `SELECT table_name FROM information_schema.tables WHERE table_schema = $1 ORDER BY table_name`,
      [schemas.main],
    );
    const names = tables.rows.map((row) => String(row.table_name));
    for (const table of manifest.tables) expect(names).toContain(table);
  });

  it("provisions a world whose identifiers are opaque and stable per alias", async () => {
    const spec = {
      runId: RUN,
      tenants: ["t-alpha", "t-beta"],
      workspaces: [{ alias: "w-a1", tenant: "t-alpha" }],
      principals: ["u-ada"],
      clients: [{ alias: "c-web", redirectUri: "https://client.example.invalid/cb", auth: "client_secret_basic" as const }],
    };
    const ids = await fixture.world.provision(spec);
    expect(ids.tenants["t-alpha"]).toMatch(/^[0-9a-f-]{36}$/);
    expect(ids.tenants["t-alpha"]).not.toBe("t-alpha");
    expect(ids.workspaces["w-a1"]).toBeDefined();
  });

  it("boots a subject and round-trips a code exactly once", async () => {
    const booted = await fixture.boot({ schema: schemas.main });
    expect(booted.ok).toBe(true);
    if (!booted.ok) return;
    const subject = booted.value;
    const code = "l03-smoke-code-" + RUN;
    const payload = {
      clientId: "client-a",
      principalId: "principal-a",
      tenantId: null,
      redirectUri: "https://client.example.invalid/cb",
      scope: "tasks.read",
      codeChallenge: "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM",
      codeChallengeMethod: "S256" as const,
      offline: false,
      expiresAt: new Date(fixture.clock.now().getTime() + 60_000),
    };
    const verifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
    await subject.withTransaction(async (tx: Tx) => subject.codes.save(tx, code, payload));
    const first = await subject.withTransaction(async (tx: Tx) =>
      subject.codes.redeem(tx, { code, clientId: payload.clientId, redirectUri: payload.redirectUri, codeVerifier: verifier }),
    );
    expect(first.ok).toBe(true);
    const second = await subject.withTransaction(async (tx: Tx) =>
      subject.codes.redeem(tx, { code, clientId: payload.clientId, redirectUri: payload.redirectUri, codeVerifier: verifier }),
    );
    expect(second.ok ? "accepted" : second.error.code).toBe("invalid_grant");
    await subject.close();
  });

  it("reports its policy and refuses a schema ahead of the library", async () => {
    expect(fixture.policy.authCodeTtlSeconds).toBe(60);
    expect(policy.maxAccessTokenTtlSeconds).toBe(3600);
    await fixture.schemas.create(schemas.second);
    await fixture.adminSql.query(`CREATE TABLE "${schemas.second}".l03_version (version integer NOT NULL)`);
    await fixture.adminSql.query(`INSERT INTO "${schemas.second}".l03_version (version) VALUES (99)`);
    const refused = await fixture.boot({ schema: schemas.second });
    expect(refused.ok ? "booted" : refused.error.code).toBe("schema_ahead");
  });
});
