/** What each host hands to the suite (§3.5). */

import type { InstrumentedKekProviderV1, KekHarness, KekVariant } from "./kek.js";
import type { MembershipHarness, WorldHarness } from "./membership.js";
import type { Result } from "./result.js";
import type { InstrumentedSqlPort, SqlPort, TestClockPort } from "./sql.js";
import type { GrantV1, OAuthStoresSubjectV1, SchemaManifestV1 } from "./subject.js";

export type RecoveredKeys = Array<{ kid: string; privateKeyPkcs8: Uint8Array }>;

export interface HostIdentityV1 {
  id: "sentropic-api" | "sentbase-gateway" | (string & {});
  repo: string;
  sha: string;
  dirty: boolean;
}

export interface HostPackagesV1 {
  lockfilePath: string;
  lockfileFormat: "npm-package-lock";
  library: string;
  suite: string;
  driver: string;
}

export interface HostProvenanceV1 {
  /** Lot 0.2 record id for the closure in the lockfile. */
  licenceVerdictRef: string;
  upstream: Array<{
    name: string;
    repository: string;
    sourceSha: string;
    workflow: string;
    runId: string;
  }>;
  /** Required when `routes` is omitted. */
  routesUnavailableReason?: string;
}

export interface HostPolicyV1 {
  accessTokenTtlSeconds: number;
  refreshTtlSeconds: number;
  authCodeTtlSeconds: number;
  jwksPropagationSeconds: number;
  verificationSkewSeconds: number;
}

export interface HostSchemas {
  create(name: string): Promise<void>;
  drop(name: string): Promise<void>;
}

export interface HostRoutes {
  issueCode(grant: GrantV1 & { redirectUri: string; codeChallenge: string; offline: boolean }): Promise<string>;
  /** Header names are lower-cased by the host. */
  token(
    form: Record<string, string>,
    headers?: Record<string, string>,
  ): Promise<{ status: number; headers: Record<string, string>; body: string }>;
}

export interface HostFixtureV1 {
  readonly v: 1;
  host: HostIdentityV1;
  packages: HostPackagesV1;
  provenance: HostProvenanceV1;
  /** Runtime role; the same object the library uses. */
  sql: InstrumentedSqlPort;
  /** DDL-capable role: suite triggers, row and catalogue reads, `pg_stat_activity`. */
  adminSql: SqlPort;
  /** `/^[a-z][a-z0-9_]{0,39}$/`. */
  schemaPrefix: string;
  schemas: HostSchemas;
  /** Host-owned schemas the library must never alter (C9). */
  hostSchemas: string[];
  /** The instance wired into the library. */
  clock: TestClockPort;
  kek: KekHarness;
  world: WorldHarness;
  membership: MembershipHarness;
  policy: HostPolicyV1;
  boot(opts: { schema: string; kek?: KekProviderOrVariant }): Promise<
    Result<OAuthStoresSubjectV1, "kek_unavailable" | "kek_refused" | "schema_ahead">
  >;
  /** The host chain applying the library migrations. */
  migrate(opts: { schema: string }): Promise<Result<{ applied: string[] }, "schema_ahead">>;
  manifest(opts: { schema: string }): SchemaManifestV1;
  /** Callable with every subject closed. */
  recover(
    opts: { schema: string },
  ): Promise<Result<RecoveredKeys, "kek_unavailable" | "envelope_invalid">>;
  /** Library and host application log lines since the last drain. */
  logs: { drain(): string[] };
  /** Real HTTP entry points, when the host mounts an issuer. */
  routes?: HostRoutes;
}

/** A boot may pass the instrumented provider or ask the host for a variant by name. */
export type KekProviderOrVariant = InstrumentedKekProviderV1 | KekVariant;
