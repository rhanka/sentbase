/**
 * Fixtures of the run (§4.1), read from the package's own `fixtures/v1`.
 *
 * The suite is the source of the frozen values; a host never supplies them. Reading them from the
 * installed package is also how `suite-mismatch` is detected: the digest recomputed here is the
 * one the receipt records, and §6 compares it with the recorded `DIGEST`.
 */

import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import type { FixturesV1, PolicyV1, VectorsV1 } from "./run-ids.js";
import { fixtureDigest } from "./run-ids.js";

const FIXTURE_DIR = fileURLToPath(new URL("../../../fixtures/v1/", import.meta.url));

function readJson<T>(name: string): T {
  return JSON.parse(readFileSync(FIXTURE_DIR + name, "utf8")) as T;
}

export interface LoadedFixturesV1 extends FixturesV1 {
  /** True when the digest recomputed from disk equals the recorded `DIGEST`. */
  matches: boolean;
}

let cached: LoadedFixturesV1 | null = null;

export function loadFixtures(): LoadedFixturesV1 {
  if (cached) return cached;
  const vectors = readJson<VectorsV1>("vectors.json");
  const policy = readJson<PolicyV1>("policy.json");
  const recorded = readFileSync(FIXTURE_DIR + "DIGEST", "utf8").trim();
  const computed = fixtureDigest(vectors, policy);
  cached = { vectors, policy, digest: computed, matches: computed === recorded };
  return cached;
}

/** The policy values the preflight refuses when they are not positive integers. */
export function policyIsWellFormed(policy: PolicyV1): boolean {
  const numbers = [policy.maxAccessTokenTtlSeconds, policy.raceRounds, policy.racers, policy.checkTimeoutMs, policy.rawScanBudgetMs];
  return numbers.every((value) => Number.isInteger(value) && value > 0);
}
