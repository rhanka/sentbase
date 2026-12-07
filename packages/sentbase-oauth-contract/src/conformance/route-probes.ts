/**
 * Route probes (step `R`, §5.3).
 *
 * Runs against the host's real `/token` entry point whenever `host.routes` is supplied. Captures
 * every refusal's headers and body so `r4.no-secret` can scan them after registering every code,
 * verifier, client secret and issued token.
 */

import type { CheckReceiptV1 } from "../receipt/index.js";
import type { HostRoutes, Tx } from "../ports/index.js";
import {
  assert,
  clientOf,
  equal,
  principalOf,
  redirectOf,
  tenantOf,
  type CaseRun,
  type CheckDefinition,
} from "./support/case-run.js";
import { runCheck } from "./support/check-context.js";
import { at, runRace } from "./support/race.js";

const T = (seconds: number) => seconds * 1000;
const EXPECTED_ERROR_BODY = '{"error":"invalid_grant","error_description":"Authorization code is invalid."}';

interface CapturedRefusal {
  probe: string;
  status: number;
  headers: Record<string, string>;
  body: string;
}

const refusalsByRun = new WeakMap<CaseRun, CapturedRefusal[]>();

function refusalLog(run: CaseRun): CapturedRefusal[] {
  let list = refusalsByRun.get(run);
  if (!list) {
    list = [];
    refusalsByRun.set(run, list);
  }
  return list;
}

function basicAuthHeader(clientId: string, secret: string): Record<string, string> {
  return { authorization: "Basic " + Buffer.from(`${clientId}:${secret}`, "utf8").toString("base64") };
}

function registerTokenResponse(run: CaseRun, body: string): Record<string, unknown> {
  let parsed: Record<string, unknown>;
  try {
    parsed = JSON.parse(body) as Record<string, unknown>;
  } catch {
    return {};
  }
  if (typeof parsed.access_token === "string" && parsed.access_token.length >= 16) {
    run.registry.add("access-token", parsed.access_token);
  }
  if (typeof parsed.id_token === "string" && parsed.id_token.length >= 16) {
    run.registry.add("id-token", parsed.id_token);
  }
  if (typeof parsed.refresh_token === "string" && parsed.refresh_token.length >= 16) {
    run.registry.add("refresh-token", parsed.refresh_token);
  }
  return parsed;
}

function hasNoStore(headers: Record<string, string>): boolean {
  const value = headers["cache-control"] ?? "";
  return value
    .split(",")
    .map((part) => part.trim().toLowerCase())
    .includes("no-store");
}

async function prepareRouteGrant(run: CaseRun): Promise<void> {
  const principalId = principalOf(run, "u-ada");
  const tenantId = tenantOf(run, "t-alpha");
  await run.fixture.membership.setAccountActive(principalId, true);
  await run.fixture.membership.enrol({ principalId, tenantId });
  const subject = await run.boot();
  for (const alias of ["c-web", "c-cli"] as const) {
    await subject.withTransaction(async (tx: Tx) =>
      subject.consent.grant(
        tx,
        { clientId: clientOf(run, alias), principalId, tenantId },
        ["openid", "tasks.read", "tasks.write", "offline_access"],
      ),
    );
  }
  await run.close(subject);
}

async function issueRegisteredCode(
  run: CaseRun,
  routes: HostRoutes,
  opts: { clientAlias: "c-web" | "c-cli"; offline: boolean; challenge: string },
): Promise<string> {
  const code = await routes.issueCode({
    clientId: clientOf(run, opts.clientAlias),
    principalId: principalOf(run, "u-ada"),
    tenantId: tenantOf(run, "t-alpha"),
    redirectUri: redirectOf(run, opts.clientAlias),
    scope: opts.offline ? "tasks.read offline_access" : "tasks.read",
    codeChallenge: opts.challenge,
    offline: opts.offline,
  });
  if (code.length >= 16) run.registry.add("authorization-code", code);
  return code;
}

export const ROUTE_PROBE_IDS = [
  "r1.code-uniform",
  "r1.offline-gate",
  "r2.refresh-race",
  "r3.ttl",
  "r4.no-secret",
] as const;

function routeChecks(routes: HostRoutes): CheckDefinition[] {
  return [
    {
      id: "r1.code-uniform",
      async run(run) {
        await prepareRouteGrant(run);
        const log = refusalLog(run);
        const clientId = clientOf(run, "c-cli");
        const altClientId = clientOf(run, "c-alt");
        const redirectUri = redirectOf(run, "c-cli");

        const snapshots: Array<{ cause: string; status: number; contentType: string; body: string }> = [];
        for (const offline of [false, true]) {
          const tag = offline ? "offline" : "ordinary";
          const unknownCode = run.secret("authorization-code");
          const pkceUnknown = run.pkce();
          const rUnknown = await routes.token({
            grant_type: "authorization_code",
            code: unknownCode,
            client_id: clientId,
            redirect_uri: redirectUri,
            code_verifier: pkceUnknown.verifier,
          });
          log.push({ probe: `r1.unknown.${tag}`, ...rUnknown });

          const pkceUsed = run.pkce();
          const usedCode = await issueRegisteredCode(run, routes, { clientAlias: "c-cli", offline, challenge: pkceUsed.challenge });
          const firstUse = await routes.token({
            grant_type: "authorization_code",
            code: usedCode,
            client_id: clientId,
            redirect_uri: redirectUri,
            code_verifier: pkceUsed.verifier,
          });
          assert(firstUse.status === 200, `r1 first redeem (${tag})`, String(firstUse.status));
          registerTokenResponse(run, firstUse.body);
          const rUsed = await routes.token({
            grant_type: "authorization_code",
            code: usedCode,
            client_id: clientId,
            redirect_uri: redirectUri,
            code_verifier: pkceUsed.verifier,
          });
          log.push({ probe: `r1.used.${tag}`, ...rUsed });

          const pkceExpired = run.pkce();
          const expiredCode = await issueRegisteredCode(run, routes, { clientAlias: "c-cli", offline, challenge: pkceExpired.challenge });
          run.advance(T(run.hostPolicy.authCodeTtlSeconds));
          const rExpired = await routes.token({
            grant_type: "authorization_code",
            code: expiredCode,
            client_id: clientId,
            redirect_uri: redirectUri,
            code_verifier: pkceExpired.verifier,
          });
          log.push({ probe: `r1.expired.${tag}`, ...rExpired });

          const pkceBound = run.pkce();
          const boundCode = await issueRegisteredCode(run, routes, { clientAlias: "c-cli", offline, challenge: pkceBound.challenge });
          const rWrongRedirect = await routes.token({
            grant_type: "authorization_code",
            code: boundCode,
            client_id: clientId,
            redirect_uri: "https://client.example.invalid/wrong",
            code_verifier: pkceBound.verifier,
          });
          log.push({ probe: `r1.wrong-redirect.${tag}`, ...rWrongRedirect });

          const rWrongVerifier = await routes.token({
            grant_type: "authorization_code",
            code: boundCode,
            client_id: clientId,
            redirect_uri: redirectUri,
            code_verifier: run.pkce().verifier,
          });
          log.push({ probe: `r1.wrong-verifier.${tag}`, ...rWrongVerifier });

          const rWrongClient = await routes.token({
            grant_type: "authorization_code",
            code: boundCode,
            client_id: altClientId,
            redirect_uri: redirectUri,
            code_verifier: pkceBound.verifier,
          });
          log.push({ probe: `r1.wrong-client.${tag}`, ...rWrongClient });

          for (const [cause, res] of [
            [`unknown.${tag}`, rUnknown],
            [`used.${tag}`, rUsed],
            [`expired.${tag}`, rExpired],
            [`wrong-redirect.${tag}`, rWrongRedirect],
            [`wrong-verifier.${tag}`, rWrongVerifier],
            [`wrong-client.${tag}`, rWrongClient],
          ] as const) {
            assert(res.status === 400, "r1 status 400 for " + cause, String(res.status));
            assert(hasNoStore(res.headers), "r1 cache-control no-store for " + cause, res.headers["cache-control"] ?? "");
            equal(res.body, EXPECTED_ERROR_BODY, "r1 body for " + cause);
            snapshots.push({
              cause,
              status: res.status,
              contentType: res.headers["content-type"] ?? "",
              body: res.body,
            });
          }
        }
        const firstType = snapshots[0]!.contentType;
        for (const snap of snapshots) {
          equal(snap.contentType, firstType, "r1 identical content-type for " + snap.cause);
        }
      },
    },
    {
      id: "r1.offline-gate",
      async run(run) {
        await prepareRouteGrant(run);
        const clientId = clientOf(run, "c-web");
        const redirectUri = redirectOf(run, "c-web");
        const headers = basicAuthHeader(clientId, run.clientSecret);

        const pkceOrd = run.pkce();
        const ordCode = await issueRegisteredCode(run, routes, { clientAlias: "c-web", offline: false, challenge: pkceOrd.challenge });
        const ordRes = await routes.token(
          {
            grant_type: "authorization_code",
            code: ordCode,
            redirect_uri: redirectUri,
            code_verifier: pkceOrd.verifier,
          },
          headers,
        );
        assert(ordRes.status === 200, "offline:false status 200", String(ordRes.status));
        assert(hasNoStore(ordRes.headers), "offline:false cache-control no-store", ordRes.headers["cache-control"] ?? "");
        const ordJson = registerTokenResponse(run, ordRes.body);
        assert(!("refresh_token" in ordJson), "offline:false must not return refresh_token");

        const pkceOff = run.pkce();
        const offCode = await issueRegisteredCode(run, routes, { clientAlias: "c-web", offline: true, challenge: pkceOff.challenge });
        const offRes = await routes.token(
          {
            grant_type: "authorization_code",
            code: offCode,
            redirect_uri: redirectUri,
            code_verifier: pkceOff.verifier,
          },
          headers,
        );
        assert(offRes.status === 200, "offline:true status 200", String(offRes.status));
        assert(hasNoStore(offRes.headers), "offline:true cache-control no-store", offRes.headers["cache-control"] ?? "");
        const offJson = registerTokenResponse(run, offRes.body);
        assert(typeof offJson.refresh_token === "string" && offJson.refresh_token.length >= 16, "offline:true returns refresh_token");
      },
    },
    {
      id: "r2.refresh-race",
      async run(run) {
        await prepareRouteGrant(run);
        const log = refusalLog(run);
        const clientId = clientOf(run, "c-web");
        const redirectUri = redirectOf(run, "c-web");
        const headers = basicAuthHeader(clientId, run.clientSecret);

        const pkce = run.pkce();
        const code = await issueRegisteredCode(run, routes, { clientAlias: "c-web", offline: true, challenge: pkce.challenge });
        const initial = await routes.token(
          {
            grant_type: "authorization_code",
            code,
            redirect_uri: redirectUri,
            code_verifier: pkce.verifier,
          },
          headers,
        );
        assert(initial.status === 200, "r2 seed token", String(initial.status));
        const seeded = registerTokenResponse(run, initial.body);
        const refreshToken = String(seeded.refresh_token ?? "");
        assert(refreshToken.length >= 16, "r2 seed refresh_token");

        const rounds = await runRace({
          racers: run.policy.racers,
          rounds: 1,
          async prepare() {
            // One refresh token raced across `racers` parallel `/token` calls (§5.3 r2.refresh-race).
          },
          racer: async () =>
            routes.token(
              {
                grant_type: "refresh_token",
                refresh_token: refreshToken,
              },
              headers,
            ),
        });
        const responses = at(rounds, 0);
        let wins = 0;
        for (const res of responses) {
          if (res.status === 200) {
            wins++;
            registerTokenResponse(run, res.body);
          } else {
            log.push({ probe: "r2.refresh-race", ...res });
            assert(res.status === 400, "r2 loser status 400", String(res.status));
            let parsed: { error?: unknown } = {};
            try {
              parsed = JSON.parse(res.body) as { error?: unknown };
            } catch {
              // Handled by assertion below.
            }
            equal(parsed.error, "invalid_grant", "r2 loser error code");
          }
        }
        equal(wins, 1, "r2 parallel refresh winner count");
      },
    },
    {
      id: "r3.ttl",
      async run(run) {
        await prepareRouteGrant(run);
        const clientId = clientOf(run, "c-web");
        const redirectUri = redirectOf(run, "c-web");
        const headers = basicAuthHeader(clientId, run.clientSecret);
        const pkce = run.pkce();
        const code = await issueRegisteredCode(run, routes, { clientAlias: "c-web", offline: false, challenge: pkce.challenge });
        const res = await routes.token(
          {
            grant_type: "authorization_code",
            code,
            redirect_uri: redirectUri,
            code_verifier: pkce.verifier,
          },
          headers,
        );
        assert(res.status === 200, "r3 status 200", String(res.status));
        const parsed = registerTokenResponse(run, res.body);
        equal(parsed.expires_in, run.hostPolicy.accessTokenTtlSeconds, "r3 expires_in matches policy");
      },
    },
    {
      id: "r4.no-secret",
      async run(run) {
        const log = refusalLog(run);
        assert(log.length > 0, "r4 refusals captured", undefined, "not-covered");
        for (const entry of log) {
          const bodyHits = run.registry.scanText(entry.body);
          assert(
            bodyHits.length === 0,
            "r4 secret in refusal body (" + entry.probe + ")",
            bodyHits.map((h) => h.label).join(","),
            "secret-found",
          );
          for (const [name, value] of Object.entries(entry.headers)) {
            const headerHits = run.registry.scanText(name + ": " + value);
            assert(
              headerHits.length === 0,
              "r4 secret in refusal header (" + entry.probe + ":" + name + ")",
              headerHits.map((h) => h.label).join(","),
              "secret-found",
            );
          }
        }
      },
    },
  ];
}

export async function runRouteProbes(
  run: CaseRun,
  routes: HostRoutes,
  timeoutMs: number,
): Promise<{ checks: CheckReceiptV1[]; durationMs: number }> {
  const started = Date.now();
  const checks: CheckReceiptV1[] = [];
  for (const check of routeChecks(routes)) {
    checks.push((await runCheck(run, check, timeoutMs)).receipt);
  }
  return { checks, durationMs: Date.now() - started };
}
