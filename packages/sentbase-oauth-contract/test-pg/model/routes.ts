/**
 * Model token function (§5.3, §8): in-process implementation of `HostFixtureV1.routes` (no HTTP
 * server) backed by the model subject and host app table. Never packed or exported.
 */

import { randomBytes, timingSafeEqual } from "node:crypto";
import type { HostRoutes, OAuthStoresSubjectV1, SqlPort, Tx } from "../../src/ports/index.js";
import { clientSecretDigest, HOST_SCHEMA } from "./host.js";

const CODE_INVALID_BODY = '{"error":"invalid_grant","error_description":"Authorization code is invalid."}';
const REFRESH_INVALID_BODY = '{"error":"invalid_grant","error_description":"Refresh token is invalid."}';

const HEADERS: Record<string, string> = {
  "content-type": "application/json",
  "cache-control": "no-store",
};

export interface ModelRoutesOptions {
  bootMain(): Promise<OAuthStoresSubjectV1>;
  adminSql: SqlPort;
  now: () => Date;
  authCodeTtlSeconds: number;
  accessTokenTtlSeconds: number;
}

interface AppRow {
  client_id: string;
  redirect_uri: string;
  auth: string;
  secret: string | null;
}

function parseBasicAuth(headers?: Record<string, string>): { clientId: string; secret: string } | null {
  const raw = headers?.authorization ?? headers?.Authorization;
  if (!raw || !raw.startsWith("Basic ")) return null;
  const decoded = Buffer.from(raw.slice(6), "base64").toString("utf8");
  const sep = decoded.indexOf(":");
  if (sep === -1) return null;
  return { clientId: decoded.slice(0, sep), secret: decoded.slice(sep + 1) };
}

function equalDigest(presented: string, storedHex: string): boolean {
  const a = Buffer.from(clientSecretDigest(presented), "hex");
  const b = Buffer.from(storedHex, "hex");
  return a.length === b.length && timingSafeEqual(a, b);
}

async function mintAccessToken(
  subject: OAuthStoresSubjectV1,
  claims: { sub: string; client_id: string; scope: string; exp: number },
): Promise<string> {
  const payload = Buffer.from(JSON.stringify(claims), "utf8").toString("base64url");
  const header = Buffer.from(JSON.stringify({ alg: "ES256", typ: "JWT" }), "utf8").toString("base64url");
  const input = new TextEncoder().encode(`${header}.${payload}`);
  const signed = await subject.jwks.sign(input);
  if (signed.ok) {
    const hdr = Buffer.from(JSON.stringify({ alg: signed.value.alg, kid: signed.value.kid, typ: "JWT" }), "utf8").toString("base64url");
    const sig = Buffer.from(signed.value.signature).toString("base64url");
    return `${hdr}.${payload}.${sig}`;
  }
  return "sbmod-" + randomBytes(32).toString("base64url");
}

export function modelRoutes(options: ModelRoutesOptions): HostRoutes {
  const authenticate = async (
    form: Record<string, string>,
    headers?: Record<string, string>,
  ): Promise<string | null> => {
    const basic = parseBasicAuth(headers);
    const clientId = basic?.clientId ?? form.client_id;
    if (!clientId) return null;
    const rows = (
      await options.adminSql.query(
        `SELECT client_id, redirect_uri, auth, secret FROM "${HOST_SCHEMA}".l03_apps WHERE client_id = $1`,
        [clientId],
      )
    ).rows as unknown as AppRow[];
    const app = rows[0];
    if (!app) return null;
    if (app.auth === "client_secret_basic") {
      if (!basic || !app.secret || !equalDigest(basic.secret, app.secret)) return null;
    }
    return app.client_id;
  };

  return {
    async issueCode(grant): Promise<string> {
      const subject = await options.bootMain();
      const code = "sbcanary-" + randomBytes(32).toString("base64url");
      const expiresAt = new Date(options.now().getTime() + options.authCodeTtlSeconds * 1000);
      await subject.withTransaction(async (tx: Tx) =>
        subject.codes.save(tx, code, {
          clientId: grant.clientId,
          principalId: grant.principalId,
          tenantId: grant.tenantId,
          redirectUri: grant.redirectUri,
          scope: grant.scope,
          codeChallenge: grant.codeChallenge,
          codeChallengeMethod: "S256",
          offline: grant.offline,
          expiresAt,
        }),
      );
      await subject.close();
      return code;
    },

    async token(form, headers) {
      const grantType = form.grant_type;
      const clientId = await authenticate(form, headers);
      if (grantType === "authorization_code") {
        if (!clientId || !form.code || !form.redirect_uri || !form.code_verifier) {
          return { status: 400, headers: { ...HEADERS }, body: CODE_INVALID_BODY };
        }
        const subject = await options.bootMain();
        try {
          const redeemed = await subject.withTransaction(async (tx: Tx) =>
            subject.codes.redeem(tx, {
              code: form.code!,
              clientId,
              redirectUri: form.redirect_uri!,
              codeVerifier: form.code_verifier!,
            }),
          );
          if (!redeemed.ok) {
            return { status: 400, headers: { ...HEADERS }, body: CODE_INVALID_BODY };
          }
          const payload = redeemed.value;
          let refreshToken: string | undefined;
          if (payload.offline && payload.tenantId !== null) {
            const family = await subject.withTransaction(async (tx: Tx) =>
              subject.refresh.createFamily(tx, {
                clientId: payload.clientId,
                principalId: payload.principalId,
                tenantId: payload.tenantId!,
                scope: payload.scope,
              }),
            );
            if (!family.ok) {
              return { status: 400, headers: { ...HEADERS }, body: CODE_INVALID_BODY };
            }
            refreshToken = family.value.token;
          }
          const accessToken = await mintAccessToken(subject, {
            sub: payload.principalId,
            client_id: payload.clientId,
            scope: payload.scope,
            exp: Math.floor(options.now().getTime() / 1000) + options.accessTokenTtlSeconds,
          });
          const response: Record<string, unknown> = {
            access_token: accessToken,
            token_type: "Bearer",
            expires_in: options.accessTokenTtlSeconds,
            scope: payload.scope,
          };
          if (refreshToken !== undefined) response.refresh_token = refreshToken;
          return { status: 200, headers: { ...HEADERS }, body: JSON.stringify(response) };
        } finally {
          await subject.close();
        }
      }

      if (grantType === "refresh_token") {
        if (!clientId || !form.refresh_token) {
          return { status: 400, headers: { ...HEADERS }, body: REFRESH_INVALID_BODY };
        }
        const subject = await options.bootMain();
        try {
          const rotated = await subject.withTransaction(async (tx: Tx) =>
            subject.refresh.rotate(tx, { token: form.refresh_token!, clientId }),
          );
          if (!rotated.ok) {
            return { status: 400, headers: { ...HEADERS }, body: REFRESH_INVALID_BODY };
          }
          const accessToken = await mintAccessToken(subject, {
            sub: clientId,
            client_id: clientId,
            scope: rotated.value.scope,
            exp: Math.floor(options.now().getTime() / 1000) + options.accessTokenTtlSeconds,
          });
          return {
            status: 200,
            headers: { ...HEADERS },
            body: JSON.stringify({
              access_token: accessToken,
              token_type: "Bearer",
              expires_in: options.accessTokenTtlSeconds,
              scope: rotated.value.scope,
              refresh_token: rotated.value.token,
            }),
          };
        } finally {
          await subject.close();
        }
      }

      return { status: 400, headers: { ...HEADERS }, body: CODE_INVALID_BODY };
    },
  };
}
