/**
 * Private-key capture helper (§4.2).
 *
 * `recover({ schema })` is called immediately after each `jwks.create()` and before any `prune()`.
 * Every returned key must verify against the `listPublic()` entry of its `kid` and is decomposed
 * into every byte form registered with the C10 scanner. Any published `kid` without a matching
 * recovered key leaves `publishedKids` ahead of `verifiedKids`, which makes C10 `not-covered`.
 */

import type { PublicJwk } from "../../ports/index.js";
import type { CaseRun } from "./case-run.js";
import { CheckFailure } from "./check-context.js";
import { keyForms } from "./keyforms.js";
import { isSupportedAlg, probePayload, signJws, verifyJws } from "./verify.js";

/** RFC 7518 / RFC 8037 private JWK parameter names that must never appear in published JWKS. */
const PRIVATE_JWK_MEMBERS = new Set(["d", "p", "q", "dp", "dq", "qi", "k", "oth"]);

/** True when a published JWK document contains any private member name or registered secret. */
export function publishedJwkLeaksSecret(run: CaseRun, entry: PublicJwk): boolean {
  if (entry.jwk && typeof entry.jwk === "object") {
    for (const member of Object.keys(entry.jwk)) {
      if (PRIVATE_JWK_MEMBERS.has(member)) return true;
    }
  }
  return run.registry.scanText(JSON.stringify(entry)).length > 0;
}

/** Fails the active check with `secret-found` if any published JWK exposes private key material. */
export function assertPublicJwksClean(run: CaseRun, published: readonly PublicJwk[]): void {
  for (const entry of published) {
    if (publishedJwkLeaksSecret(run, entry)) {
      throw new CheckFailure("secret-found", "published-jwk:" + entry.kid);
    }
  }
}

export async function captureKeys(run: CaseRun, schema: string, published: readonly PublicJwk[]): Promise<void> {
  for (const entry of published) run.publishedKids.add(entry.kid);
  // Register every data key observed so far through the KEK instrument (§4.2).
  for (const dataKey of run.fixture.kek.provider.observedDataKeys()) {
    if (dataKey.byteLength >= 16) run.registry.add("data-key", dataKey);
  }
  const recovered = await run.fixture.recover({ schema });
  if (recovered.ok) {
    for (const key of recovered.value) {
      run.registry.addPrivateKey(keyForms(key.privateKeyPkcs8));
    }
  }
  // Refuse to verify any kid whose published JWK exposes private members or registered secrets.
  assertPublicJwksClean(run, published);
  if (!recovered.ok) return;
  for (const key of recovered.value) {
    const entry = published.find((item) => item.kid === key.kid);
    if (!entry || !isSupportedAlg(entry.alg)) continue;
    try {
      const probe = probePayload("capture-" + key.kid);
      const signature = signJws(entry.alg, key.privateKeyPkcs8, probe);
      if (verifyJws(entry.alg, entry.jwk, probe, signature)) {
        run.recordVerifiedKid(key.kid);
      }
    } catch {
      // Unverifiable key stays absent from `verifiedKids`, so C10 reports `not-covered`.
    }
  }
}
