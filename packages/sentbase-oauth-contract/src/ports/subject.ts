/**
 * The library surface the suite exercises (§3.4). Structural types: the library under test
 * does not import them. Each host fixture file must type-check with `satisfies HostFixtureV1`,
 * which is the drift detector.
 */

import type { InstrumentedKekProviderV1, KekRef } from "./kek.js";
import type { MembershipKey } from "./membership.js";
import type { Json, Result, Tx } from "./result.js";

export interface AuthCodeV1 {
  clientId: string;
  principalId: string;
  tenantId: string | null;
  redirectUri: string;
  scope: string;
  codeChallenge: string;
  codeChallengeMethod: "S256";
  offline: boolean;
  expiresAt: Date;
}

export interface GrantV1 {
  clientId: string;
  principalId: string;
  tenantId: string;
  workspaceId?: string;
  scope: string;
}

export interface ConsentKey {
  clientId: string;
  principalId: string;
  tenantId: string | null;
}

export interface RefreshIssue {
  familyId: string;
  token: string;
  scope: string;
  expiresAt: Date;
}

export interface RedeemQuery {
  code: string;
  clientId: string;
  redirectUri: string;
  codeVerifier: string;
}

export interface SignedData {
  kid: string;
  alg: string;
  signature: Uint8Array;
}

export interface PublicJwk {
  kid: string;
  alg: string;
  jwk: Record<string, string>;
}

export interface EnvelopeReference {
  kid: string;
  kek: KekRef;
}

export interface OAuthStoresSubjectV1 {
  /** One pooled connection per call; rolls back when `fn` rejects. */
  withTransaction<T>(fn: (tx: Tx) => Promise<T>): Promise<T>;
  codes: {
    save(tx: Tx, code: string, payload: AuthCodeV1): Promise<void>;
    redeem(tx: Tx, q: RedeemQuery): Promise<Result<AuthCodeV1, "invalid_grant">>;
  };
  refresh: {
    createFamily(
      tx: Tx,
      grant: GrantV1,
    ): Promise<Result<RefreshIssue, "consent_required" | "membership_inactive">>;
    rotate(tx: Tx, q: { token: string; clientId: string }): Promise<Result<RefreshIssue, "invalid_grant">>;
    revokeFamily(tx: Tx, familyId: string): Promise<void>;
    familyStatus(tx: Tx, familyId: string): Promise<{ status: "active" | "revoked"; liveLeaves: number }>;
  };
  consent: {
    grant(tx: Tx, key: ConsentKey, scopes: string[]): Promise<{ generation: string }>;
    withdraw(tx: Tx, key: ConsentKey, scopes: string[]): Promise<{ revokedFamilies: number }>;
    read(tx: Tx, key: ConsentKey): Promise<{ scopes: string[]; generation: string } | null>;
  };
  membership: { invalidate(tx: Tx, key: MembershipKey): Promise<{ revokedFamilies: number }> };
  state: {
    save(tx: Tx, key: string, payload: Json, ttlSec: number): Promise<void>;
    consume(tx: Tx, key: string): Promise<Json | null>;
  };
  jwks: {
    /** Published, not yet signing. */
    create(): Promise<{ kid: string; publishedAt: Date }>;
    activate(kid: string): Promise<Result<{ kid: string }, "key_not_propagated" | "unknown_key">>;
    activeKid(): Promise<string | null>;
    listPublic(): Promise<PublicJwk[]>;
    /** Signature in JWS form, RFC 7518 §3. */
    sign(data: Uint8Array): Promise<
      Result<SignedData, "no_active_key" | "envelope_invalid" | "kek_unavailable">
    >;
    prune(): Promise<{ removed: string[] }>;
    rewrap(opts?: { limit?: number }): Promise<{ rewrapped: number; remaining: number }>;
    envelopeRefs(): Promise<EnvelopeReference[]>;
  };
  close(): Promise<void>;
}

/** Lets the suite inspect rows without knowing the DDL. */
export interface SchemaManifestV1 {
  schema: string;
  /** Every table the library owns, unqualified. */
  tables: string[];
  /**
   * Library-owned, single-row integer marker inside `schema`, read by the library's migrate and
   * boot. Independent of the host chain's own bookkeeping (a drizzle journal, …).
   */
  versionMarker: { table: string; column: string };
  signingKeys: { table: string; kidColumn: string; envelopeColumns: string[]; kekRefColumns: string[] };
  refreshTokens: { table: string };
}

/** A KEK provider for a boot attempt, selected by variant. */
export type BootKek = InstrumentedKekProviderV1 | { variant: import("./kek.js").KekVariant };
