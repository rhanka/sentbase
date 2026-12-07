/**
 * The model subject: one object per `boot()`, one pooled session behind it.
 *
 * The subject exists so the suite can be exercised before the library is published (§8). Each
 * domain module keeps to its own file; this one owns only the wiring — the transaction boundary,
 * the `Tx` handle, the KEK provider and the TTL the host policy names.
 */

import type {
  InstrumentedKekProviderV1,
  MembershipFactV1,
  MembershipKey,
  OAuthStoresSubjectV1,
  SqlPort,
  Tx,
} from "../../src/ports/index.js";
import { modelCodes, type CodeStore } from "./codes.js";
import { modelConsent, modelState, type ConsentStore, type StateStore } from "./consent.js";
import { readMembership } from "./host.js";
import { modelJwks, type JwksStore } from "./jwks.js";
import { modelRefresh, type RefreshStore } from "./refresh.js";
import { modelSession, type ModelClient, type ModelSession } from "./session.js";

export interface ModelSubjectOptions {
  sql: SqlPort;
  schema: string;
  kek: InstrumentedKekProviderV1;
  now: () => Date;
  policy: {
    refreshTtlSeconds: number;
    jwksPropagationSeconds: number;
    accessTokenTtlSeconds: number;
    verificationSkewSeconds: number;
  };
  /** Concurrent race loser handling (default: `revoke-family`). */
  c2RaceLoserPolicy?: "revoke-family" | "refuse-only";
  /** Whether the wired KEK harness still serves a version; omitted for a KEK that never refuses. */
  kekAvailable?: (ref: { providerId: string; keyId: string; version: string }) => Promise<boolean>;
  logs?: string[];
}

export interface ModelSubject extends OAuthStoresSubjectV1 {
  /** For the harness: the session the fixture instruments. */
  readonly session: ModelSession;
}

export function modelSubject(options: ModelSubjectOptions): ModelSubject {
  const session = modelSession({ sql: options.sql, schema: options.schema });
  const query = (tx: Tx): ModelClient => session.clientOf(tx);
  const now = options.now;

  const codes: CodeStore = modelCodes(query, { now });

  const revokeFamilies = async (
    tx: Tx,
    selector: { clientId?: string; principalId?: string; tenantId?: string },
  ): Promise<number> => {
    const clauses: string[] = ["status = 'active'"];
    const values: unknown[] = [];
    for (const [column, value] of Object.entries(selector)) {
      if (value === undefined) continue;
      values.push(value);
      clauses.push(`${snake(column)} = $${values.length}`);
    }
    const families = (await query(tx).query(
      `UPDATE l03_refresh_families SET status = 'revoked' WHERE ${clauses.join(" AND ")} RETURNING family_id`,
      values,
    )) as unknown as Array<{ family_id: string }>;
    for (const row of families) {
      await query(tx).query(
        `UPDATE l03_refresh_tokens SET consumed_at = $2 WHERE family_id = $1 AND consumed_at IS NULL`,
        [row.family_id, now()],
      );
    }
    return families.length;
  };

  const consent: ConsentStore = modelConsent({ query, revokeFamilies });

  const refresh: RefreshStore = modelRefresh({
    query,
    now,
    refreshTtlSeconds: options.policy.refreshTtlSeconds,
    ...(options.c2RaceLoserPolicy === undefined ? {} : { c2RaceLoserPolicy: options.c2RaceLoserPolicy }),
    readConsent: (tx, key) => consent.read(tx, { clientId: key.clientId, principalId: key.principalId, tenantId: key.tenantId }),
    readMembership: (tx, key) => membership.readCurrent(tx, key),
  });

  const state: StateStore = modelState({ query, now });

  const jwks: JwksStore = modelJwks({
    session,
    query,
    now,
    kek: options.kek,
    jwksPropagationSeconds: options.policy.jwksPropagationSeconds,
    accessTokenTtlSeconds: options.policy.accessTokenTtlSeconds,
    verificationSkewSeconds: options.policy.verificationSkewSeconds,
    ...(options.kekAvailable === undefined ? {} : { kekAvailable: options.kekAvailable }),
    ...(options.logs === undefined ? {} : { logs: options.logs }),
  });

  const membership = {
    async readCurrent(tx: Tx, key: MembershipKey): Promise<MembershipFactV1> {
      return readMembership(
        (text, values) => query(tx).query(text, values),
        key,
      );
    },
    async invalidate(tx: Tx, key: MembershipKey): Promise<{ revokedFamilies: number }> {
      return { revokedFamilies: await revokeFamilies(tx, { principalId: key.principalId, tenantId: key.tenantId }) };
    },
  };

  return {
    session,
    withTransaction: (fn) => session.withTransaction(fn),
    codes,
    refresh,
    consent,
    membership,
    state,
    jwks,
    close: () => session.close(),
  } satisfies OAuthStoresSubjectV1 & { session: ModelSession };
}

function snake(name: string): string {
  return name.replace(/[A-Z]/g, (letter) => "_" + letter.toLowerCase());
}
