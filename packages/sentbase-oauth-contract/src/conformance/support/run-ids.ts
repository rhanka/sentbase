/**
 * Run-scoped values: the epoch, the run identifier, generated canaries and the PKCE pair (§4.1).
 *
 * A canary is `sbcanary-` followed by random bytes, so a leak is recognisable in a CI log even
 * before the scanner reports it. Nothing generated here reaches a receipt: the registry holds it,
 * the receipt holds the alias it belongs to.
 */

import { createHash, randomBytes } from "node:crypto";
import type { Json } from "../../ports/index.js";
import { canonicalize } from "../jcs.js";

export const CANARY_PREFIX = "sbcanary-";

export interface VectorsV1 {
  format: string;
  epoch: string;
  world: {
    tenants: string[];
    workspaces: Array<{ alias: string; tenant: string }>;
    principals: string[];
    clients: Array<{
      alias: string;
      auth: "client_secret_basic" | "none";
      confidential: boolean;
      redirectUri: string;
      secretPrefix?: string;
    }>;
    scopes: string[];
  };
  pkce: { method: "S256"; verifier: string; challenge: string; usedBy: string };
  knownFallbackKekBase64: string;
  canaryPrefix: string;
  secretBytes: number;
  runIdBytes: number;
}

export interface PolicyV1 {
  format: string;
  maxAccessTokenTtlSeconds: number;
  raceRounds: number;
  racers: number;
  checkTimeoutMs: number;
  c2RaceLoserPolicy: "revoke-family" | "refuse-only";
  c3PartialWithdrawal: "revoke-key" | "revoke-holders";
  rawScanBudgetMs: number;
}

export interface FixturesV1 {
  vectors: VectorsV1;
  policy: PolicyV1;
  digest: string;
}

/** A canary with `bytes` random bytes behind the prefix, as base64url text. */
export function canary(bytes = 32, prefix = CANARY_PREFIX): string {
  return prefix + randomBytes(bytes).toString("base64url");
}

export function runId(bytes = 4): string {
  return randomBytes(bytes).toString("hex");
}

/** RFC 7636 §4.2: 43 to 128 unreserved characters. */
export function pkceVerifier(): string {
  return randomBytes(32).toString("base64url");
}

export function pkceChallenge(verifier: string): string {
  return createHash("sha256").update(verifier).digest("base64url");
}

export function pkcePair(): { verifier: string; challenge: string } {
  const verifier = pkceVerifier();
  return { verifier, challenge: pkceChallenge(verifier) };
}

/** True when `value` is JSON the fixture layer accepts (`Json`, not `undefined`, not a Date). */
export function isJson(value: unknown): value is Json {
  if (value === null) return true;
  const type = typeof value;
  if (type === "boolean" || type === "number" || type === "string") return true;
  if (Array.isArray(value)) return value.every(isJson);
  if (type !== "object") return false;
  const prototype = Object.getPrototypeOf(value);
  if (prototype !== Object.prototype && prototype !== null) return false;
  return Object.values(value as Record<string, unknown>).every(isJson);
}

/** SHA-256 over the RFC 8785 form of both fixture documents (§4.1, gate G2). */
export function fixtureDigest(vectors: unknown, policy: unknown): string {
  return createHash("sha256").update(canonicalize(vectors)).update(canonicalize(policy)).digest("hex");
}
