import { cpuMillis, nanosPerMilli, quantityBytes, quantityNanos, quantityPattern } from "./quantities.js";

export const placementModes = ["dedicated", "same-tenant-pool", "cross-tenant-pool"] as const;
export type PlacementMode = (typeof placementModes)[number];
/** Tenant PostgreSQL operands: PostgreSQL 18 only until the operator admits 19 (owner decision of
 *  2026-12-08, "18 maintenant, 1.31 dès stable"). */
export const tenantMajors = [18] as const;
export type TenantMajor = (typeof tenantMajors)[number];
/** The operator-only D4 PostGIS operand is pinned at `16-3.4` and no PostGIS image exists for a later
 *  major, so the `postgis` flavor keeps asking major 16 until such an operand is admitted. It is
 *  operator-only (EX-20261208-03): a tenant request never selects it. */
export const postgisMajors = [16] as const;
export type EngineMajor = TenantMajor | (typeof postgisMajors)[number];
export type Environment = string;
export interface AllowedDatabaseParameters {
  search_path?: "public";
}
export interface DatabaseRequestV1 {
  version: "v1";
  tenant: string;
  environment: Environment;
  app: string;
  name: string;
  engine: { major: EngineMajor; flavor: "standard" | "postgis"; extensions?: string[] };
  placement?: PlacementMode;
  databaseParameters?: AllowedDatabaseParameters;
  size: { storage: string; cpuRequest: string; cpuLimit?: string; memoryRequest: string; memoryLimit: string };
  access: { namespace: string; podSelector: Record<string, string>; role: "app" | "reader" | "ops" }[];
  backup: { operator: string; schedule: "hourly" | "daily" | "weekly"; pitrDays?: number };
  rpo: string;
  rto: string;
  migration?: { from: string; method: "dump-restore" };
}

export interface Diagnostic {
  path: string;
  code: "required" | "unknown" | "invalid";
  message: string;
}
export type ValidationResult =
  | { ok: true; value: DatabaseRequestV1; diagnostics: [] }
  | { ok: false; diagnostics: Diagnostic[] };

export const dnsLabel = /^[a-z0-9](?:[-a-z0-9]{0,61}[a-z0-9])?$/;
const labelName = "[a-zA-Z0-9](?:[-_.a-zA-Z0-9]{0,61}[a-zA-Z0-9])?";
const dnsPart = "[a-z0-9](?:[-a-z0-9]{0,61}[a-z0-9])?";
const labelKey = "^(?:(?=.{1,253}/)" + dnsPart + "(?:\\." + dnsPart + ")*/)?" + labelName + "$";
const duration = /^[1-9]\d{0,8}[smhd]$/;
export function durationSeconds(value: string): number {
  const scale: Record<string, number> = { s: 1, m: 60, h: 3600, d: 86400 };
  if (!duration.test(value)) throw new Error("Invalid recovery duration");
  return Number.parseInt(value, 10) * scale[value.slice(-1)]!;
}

type Schema =
  | { type: "string"; pattern?: string; enum?: readonly string[] }
  | { type: "integer"; enum?: readonly number[]; minimum?: number }
  | { type: "array"; items: Schema; minItems: number; uniqueItems?: boolean }
  | {
      type: "object";
      properties: Record<string, Schema>;
      required: readonly string[];
      additionalProperties: false | Schema;
      propertyNames?: { pattern: string };
      minProperties?: number;
    };
const str = (pattern: RegExp): Schema => ({ type: "string", pattern: pattern.source });
const choice = (...values: string[]): Schema => ({ type: "string", enum: values });
const obj = (properties: Record<string, Schema>, required = Object.keys(properties)): Schema => ({
  type: "object",
  properties,
  required,
  additionalProperties: false,
});
const identifier = str(dnsLabel);

// JSON Schema for decoded request documents. Operational compatibility is checked by the planner.
export const databaseRequestV1Schema = {
  $schema: "https://json-schema.org/draft/2020-12/schema",
  ...obj(
    {
      version: choice("v1"),
      tenant: identifier,
      environment: identifier,
      app: identifier,
      name: identifier,
      engine: obj(
        {
          // Tenant requests carry a tenant operand and the standard flavor only: the PostGIS flavor
          // and its major are operator-only (EX-20261208-03) and never appear in this contract.
          major: { type: "integer", enum: [...tenantMajors] },
          flavor: choice("standard"),
          extensions: { type: "array", items: str(/^[a-z][a-z0-9_]{0,62}$/), minItems: 0, uniqueItems: true },
        },
        ["major", "flavor"],
      ),
      placement: choice(...placementModes),
      databaseParameters: obj({ search_path: choice("public") }, []),
      size: obj(
        {
          storage: str(quantityPattern),
          cpuRequest: str(quantityPattern),
          cpuLimit: str(quantityPattern),
          memoryRequest: str(quantityPattern),
          memoryLimit: str(quantityPattern),
        },
        ["storage", "cpuRequest", "memoryRequest", "memoryLimit"],
      ),
      access: {
        type: "array",
        minItems: 1,
        items: obj({
          namespace: identifier,
          role: choice("app", "reader", "ops"),
          podSelector: {
            type: "object",
            properties: {},
            required: [],
            minProperties: 1,
            propertyNames: { pattern: labelKey },
            additionalProperties: { type: "string", pattern: "^(?:" + labelName + ")?$" },
          },
        }),
      },
      backup: obj(
        {
          operator: identifier,
          schedule: choice("hourly", "daily", "weekly"),
          pitrDays: { type: "integer", minimum: 0 },
        },
        ["operator", "schedule"],
      ),
      rpo: str(duration),
      rto: str(duration),
      migration: obj({
        from: str(/^[a-z0-9][a-z0-9-]*(?:\/[a-z0-9][a-z0-9_-]*){0,2}$/),
        method: choice("dump-restore"),
      }),
    },
    ["version", "tenant", "environment", "app", "name", "engine", "size", "access", "backup", "rpo", "rto"],
  ),
};

function inspect(schema: Schema, value: unknown, path: string, out: Diagnostic[]): void {
  const invalid = (message: string) => {
    out.push({ path, code: "invalid", message });
  };
  switch (schema.type) {
    case "string":
      if (
        typeof value !== "string" ||
        /[\r\n\0]/.test(value) ||
        (schema.enum && !schema.enum.includes(value)) ||
        (schema.pattern && !new RegExp(schema.pattern).test(value))
      )
        invalid("Expected an allowed string");
      return;
    case "integer":
      if (
        typeof value !== "number" ||
        !Number.isSafeInteger(value) ||
        (schema.enum && !schema.enum.includes(value)) ||
        value < (schema.minimum ?? 0)
      )
        invalid("Expected an allowed integer");
      return;
    case "array":
      if (!Array.isArray(value) || value.length < schema.minItems)
        return invalid("Expected an array of the required length");
      if (schema.uniqueItems && new Set(value).size !== value.length) invalid("Duplicate entries");
      for (const [i, item] of value.entries()) inspect(schema.items, item, path + "[" + i + "]", out);
      return;
    case "object": {
      if (
        !value ||
        typeof value !== "object" ||
        ![Object.prototype, null].includes(Object.getPrototypeOf(value))
      )
        return invalid("Expected a mapping");
      const entries = Object.entries(value);
      if (entries.length < (schema.minProperties ?? 0)) invalid("Expected a non-empty mapping");
      for (const key of schema.required) {
        if (!Object.hasOwn(value, key))
          out.push({ path: path + "." + key, code: "required", message: "Required field" });
      }
      for (const [key, field] of entries) {
        const child = Object.hasOwn(schema.properties, key)
          ? schema.properties[key]
          : schema.additionalProperties;
        if (!child) out.push({ path: path + "." + key, code: "unknown", message: "Unknown field" });
        else if (schema.propertyNames && !new RegExp(schema.propertyNames.pattern).test(key))
          invalid("Invalid label key");
        else inspect(child, field, path + "." + key, out);
      }
    }
  }
}

export function validateDatabaseRequest(input: unknown): ValidationResult {
  const diagnostics: Diagnostic[] = [];
  inspect(databaseRequestV1Schema, input, "$", diagnostics);
  if (diagnostics.length) return { ok: false, diagnostics };
  const request = input as DatabaseRequestV1;
  function refuse(path: string, message: string) {
    diagnostics.push({ path, code: "invalid", message });
  }
  const size = request.size;
  for (const key of ["storage", "cpuRequest", "cpuLimit", "memoryRequest", "memoryLimit"] as const) {
    if (key === "cpuLimit" && size.cpuLimit === undefined) continue;
    try {
      const value = size[key]!;
      const isCpu = key === "cpuRequest" || key === "cpuLimit";
      if ((isCpu ? cpuMillis : quantityBytes)(value) <= 0 ||
          (isCpu && quantityNanos(value) % nanosPerMilli !== 0n))
        throw new Error();
    } catch {
      refuse("$.size." + key, "Expected a positive representable quantity");
    }
  }
  if (!diagnostics.length && size.cpuLimit !== undefined && quantityNanos(size.cpuLimit) < quantityNanos(size.cpuRequest))
    refuse("$.size.cpuLimit", "CPU limit must cover the request");
  if (!diagnostics.length && quantityNanos(size.memoryLimit) < quantityNanos(size.memoryRequest))
    refuse("$.size.memoryLimit", "Memory limit must cover the request");
  if (request.engine.flavor === "standard" && request.engine.extensions?.includes("postgis"))
    refuse("$.engine.extensions", "PostGIS requires the PostGIS image family");
  // The PostGIS operand is operator-only (EX-20261208-03): a tenant request cannot select it, and
  // asking for the `postgis` extension on the `postgis` flavor does not open the operator path.
  if (request.engine.flavor === "postgis")
    refuse("$.engine.flavor", "The PostGIS operand is operator-only and not requestable by a tenant");
  else if (!(tenantMajors as readonly number[]).includes(request.engine.major))
    refuse("$.engine.major", "No admitted operand for the requested engine family");
  if (request.placement === "cross-tenant-pool") {
    const reason = crossTenantRefusal(request);
    if (reason) refuse("$.placement", reason);
  }
  return diagnostics.length ? { ok: false, diagnostics } : { ok: true, value: request, diagnostics: [] };
}

export function crossTenantRefusal(request: DatabaseRequestV1): string | undefined {
  if (!["dev", "preprod"].includes(request.environment)) return "Cross-tenant pools require dev or preprod";
  if (request.backup.pitrDays) return "PITR requires tenant-owned physical backup";
  if (durationSeconds(request.rpo) < 86400 || request.backup.schedule === "weekly")
    return "Cross-tenant recovery requires daily logical backups and a 24-hour recovery budget";
}
