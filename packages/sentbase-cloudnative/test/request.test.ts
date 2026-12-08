import { describe, expect, it } from "vitest";
import { databaseRequestV1Schema, validateDatabaseRequest } from "@sentropic/sentbase-cloudnative/contracts";
import { validate } from "@sentropic/sentbase-cloudnative/platform";
import { request } from "./fixtures.js";

describe("DatabaseRequest v1", () => {
  it("accepts the study request with an explicit backup operator", () => {
    const value = {
      ...request(),
      engine: { major: 18, flavor: "standard" },
      backup: { ...request().backup, pitrDays: 7 },
      migration: { from: "legacy/geo", method: "dump-restore" },
    };
    expect(validate(value)).toEqual({ ok: true, value, diagnostics: [] });
    expect(validate).toBe(validateDatabaseRequest);
    expect(databaseRequestV1Schema).toMatchObject({ type: "object", additionalProperties: false });
  });
  it.each([
    "version",
    "tenant",
    "environment",
    "app",
    "name",
    "engine",
    "size",
    "access",
    "backup",
    "rpo",
    "rto",
  ])("requires %s", (key) => {
    const value = Object.fromEntries(Object.entries(request()).filter(([k]) => k !== key));
    expect(validate(value)).toMatchObject({
      ok: false,
      diagnostics: [{ path: "$." + key, code: "required" }],
    });
  });
  it.each([
    ["$", null],
    ["$", []],
    ["version", "v2"],
    ["tenant", "../tenant"],
    ["environment", ""],
    ["app", "bad\n"],
    ["name", "select 1"],
    ["engine.major", 15],
    ["engine.major", "16"],
    ["engine.flavor", "custom"],
    ["engine.extensions", ["postgis"]],
    ["engine.extensions", ["x", "x"]],
    ["engine.extensions", ["create extension hstore"]],
    ["engine.imageName", "operand:latest"],
    ["placement", "pooled"],
    ["databaseParameters", { statement_timeout: "select 1" }],
    ["databaseParameters.search_path", "public; DROP SCHEMA public"],
    ["size.storage", "0Gi"],
    ["size.storage", "999999999999999999999Ti"],
    ["size.cpuRequest", "0"],
    ["size.cpuRequest", "0.0001"],
    ["size.memoryRequest", "-1Mi"],
    ["size.memoryLimit", "1Mi"],
    ["access", []],
    ["access.0.role", "superuser"],
    ["access.0.namespace", "*"],
    ["access.0.podSelector", {}],
    ["access.0.podSelector", { "invalid key": "x" }],
    ["access.0.podSelector", { "app.kubernetes.io/name": ["any"] }],
    ["backup.operator", ""],
    ["backup.schedule", "ad hoc"],
    ["backup.pitrDays", -1],
    ["backup.pitrDays", 1.5],
    ["rpo", "0h"],
    ["rto", "4"],
    ["migration", { from: "postgres://user:password@host/db", method: "dump-restore" }],
    ["migration", { from: "legacy", method: "raw-sql" }],
    ["password", "CREDENTIAL_CANARY"],
    ["backup.credentials", "CREDENTIAL_CANARY"],
    ["manifest", { kind: "Secret" }],
    ["sql", "SELECT 1"],
  ])("refuses invalid input at %s", (path, invalid) => {
    const parts = String(path).split(".");
    const value = request();
    if (path !== "$") {
      const node = parts.slice(0, -1).reduce((o, k) => Reflect.get(o, k) as object, value as object);
      Reflect.set(node, parts.at(-1)!, invalid);
    }
    const result = validate(path === "$" ? invalid : value);
    expect(result.ok).toBe(false);
    expect(result.diagnostics.length).toBeGreaterThan(0);
    expect(JSON.stringify(result.diagnostics)).not.toContain("CREDENTIAL_CANARY");
  });
  it("ties the engine major to the operand family: 18 alone for standard, and no tenant PostGIS", () => {
    const standard = (major: number) => ({ ...request(), engine: { major, flavor: "standard" } });
    expect(validate(standard(18)).ok).toBe(true);
    for (const major of [16, 17, 19]) {
      expect(validate(standard(major))).toMatchObject({
        ok: false,
        diagnostics: [{ path: "$.engine.major" }],
      });
    }
    // The PostGIS operand is operator-only (EX-20261208-03): a tenant request never reaches it,
    // whatever major it names and even when it only asks for the extension. The contract itself
    // stops advertising the flavor and its major, and the validator states the operator-only reason.
    const postgis = (major: number) => ({
      ...request(),
      engine: { major, flavor: "postgis", extensions: ["postgis"] },
    });
    for (const major of [16, 18, 19]) {
      const result = validate(postgis(major));
      expect(result.ok).toBe(false);
      expect(JSON.stringify(result.diagnostics)).toMatch(/operator-only|allowed string/);
    }
    expect(() => validate({ ...request(), engine: { major: 16, flavor: "standard" } })).not.toThrow();
  });
  it("reports all missing nested fields together", () => {
    const value = { ...request(), backup: {}, engine: {}, size: {} };
    expect(validate(value).diagnostics.map((d) => d.path)).toEqual(
      expect.arrayContaining([
        "$.backup.operator",
        "$.backup.schedule",
        "$.engine.major",
        "$.engine.flavor",
        "$.size.cpuRequest",
        "$.size.memoryLimit",
      ]),
    );
  });
  it.each([
    { environment: "prod" },
    { rpo: "23h" },
    { backup: { ...request().backup, pitrDays: 1 } },
    { backup: { ...request().backup, schedule: "weekly" } },
  ])("refuses ineligible explicit shared placement %j", (fields) => {
    expect(validate({ ...request(), placement: "cross-tenant-pool", ...fields })).toMatchObject({
      ok: false,
      diagnostics: [{ path: "$.placement" }],
    });
  });
});
