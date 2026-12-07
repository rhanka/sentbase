/**
 * What a case is built against (§5.2). Cases receive a `CaseRun` — the fixture, the frozen
 * values, the per-run world and the two accumulators of §5.1 — and return their check results.
 * They never assemble a receipt: `run.ts` owns the document.
 */

import type { AuthCodeV1, HostFixtureV1, Json, MembershipKey, OAuthStoresSubjectV1 } from "../../ports/index.js";
import { assert as assertCondition, equal as equalCondition } from "./check-context.js";
import type { Gate } from "./barrier.js";
import { SecretRegistry } from "./scan.js";
import { pkceChallenge, pkceVerifier, type PolicyV1, type VectorsV1 } from "./run-ids.js";

export type StepId = "C1" | "C2" | "C3" | "C4" | "C5" | "C6" | "C7" | "C8" | "C9" | "R" | "C10";

export type CaseId = Exclude<StepId, "R">;

/** Aliases resolved for this run through `world.provision`; receipts name aliases only. */
export interface Identity {
  runId: string;
  tenants: Record<string, string>;
  workspaces: Record<string, string>;
  principals: Record<string, string>;
  clients: Record<string, string>;
}

export interface CaseRun {
  /** The host policy values the checks compare against (§3.5). */
  readonly hostPolicy: HostFixtureV1["policy"];
  readonly fixture: HostFixtureV1;
  readonly vectors: VectorsV1;
  readonly policy: PolicyV1;
  readonly identity: Identity;
  /** The main schema of this run. */
  readonly schema: string;
  /** The three empty scratch schemas allocated for C9 (§4.1). */
  readonly scratchSchemas: { readonly c9a: string; readonly c9b: string; readonly c9c: string };
  /** All schemas allocated in this run (for C10 row scan). */
  allSchemas(): string[];
  /** Records a KEK version observed during the run (for the receipt's `kek.versionsSeen`). */
  recordKekVersion(version: string): void;
  /** Records a recovered kid whose private key verified against `listPublic()` (§4.2). */
  recordVerifiedKid(kid: string): void;
  /** Published kids seen via `jwks.create()` / `listPublic()`, mapped to whether their private key was captured. */
  readonly publishedKids: Set<string>;
  readonly verifiedKids: Set<string>;
  /** SQL trace coverage violations observed during the run (§3 rules). */
  readonly sqlCoverageIssues: string[];
  /** Application log lines drained during the run (for `c10.logs`). */
  readonly capturedLogs: string[];
  /**
   * A migrated schema of its own, for a check whose subject is schema-global state (the signing
   * key set) and would otherwise inherit what an earlier check left behind. Names are derived from
   * the main schema, so `schemas.drop` can remove them and a receipt can name them.
   */
  isolate(label: string): Promise<string>;
  readonly manifest: ReturnType<HostFixtureV1["manifest"]>;
  readonly registry: SecretRegistry;
  /** Everything `c10.errors` will scan: refusals and rejections, rendered. */
  readonly errors: string[];
  /** Refusals seen by a check that cares (C8 counts them), in the same rendering. */
  readonly refusals: string[];
  /** The confidential client's secret, generated for this run. */
  readonly clientSecret: string;
  /** The App. B known answer (§4.1), registered like any other verifier. */
  readonly knownVerifier: string;
  readonly knownChallenge: string;
  /** Instances handed back by `boot`, so the run can close a case that forgot to. */
  readonly opened: OAuthStoresSubjectV1[];

  boot(schema?: string): Promise<OAuthStoresSubjectV1>;
  close(subject: OAuthStoresSubjectV1): Promise<void>;
  /** A fresh gate a case can suspend a transaction on (C8). */
  gate(): Gate;
  now(): Date;
  advance(ms: number): void;
  pkce(): { verifier: string; challenge: string };
  /** Registers a generated value with the scanner and returns it. */
  secret(label: Parameters<SecretRegistry["add"]>[0], value?: string | Uint8Array): string;
  /** A fresh `AuthCodeV1` for the fixture world, with the policy's TTL applied. */
  code(overrides?: Partial<AuthCodeV1>): AuthCodeV1;
  key(tenant?: string, workspace?: string): MembershipKey;
  json(value: unknown): Json;
}

/** Two-argument assertion, so a case reads like a spec line. */
export { assertCondition as assert, equalCondition as equal };
export type { CaseDefinition, CheckDefinition } from "./check-context.js";

export function tenantOf(run: CaseRun, alias: string): string {
  return run.identity.tenants[alias] ?? alias;
}

export function principalOf(run: CaseRun, alias: string): string {
  return run.identity.principals[alias] ?? alias;
}

export function clientOf(run: CaseRun, alias: string): string {
  return run.identity.clients[alias] ?? alias;
}

export function workspaceOf(run: CaseRun, alias: string): string {
  return run.identity.workspaces[alias] ?? alias;
}

export function redirectOf(run: CaseRun, alias: string): string {
  const client = run.vectors.world.clients.find((entry) => entry.alias === alias);
  return client === undefined ? "" : client.redirectUri;
}

/** Registers a fresh PKCE verifier for this check and returns both halves. */
export function freshPkce(run: CaseRun): { verifier: string; challenge: string } {
  const verifier = pkceVerifier();
  run.registry.add("pkce-verifier", verifier);
  return { verifier, challenge: pkceChallenge(verifier) };
}
