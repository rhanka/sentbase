/**
 * The 28-mutant kill matrix (§8).
 *
 * Every mutant declares a unique `target` check id and a `coupled` list restricted to C8, C10 or R.
 * Pass rule: `target` fails; nothing fails outside the target's own case and the declared `coupled`
 * list. Race mutants widen their window with an extra round trip so kills do not rely on luck.
 */

import type { Pool } from "pg";
import type { OAuthStoresSubjectV1 } from "../src/ports/index.js";
import type { ModelFixture, MutateContext } from "./host.js";
import type { ModelSubject } from "./model/subject.js";
import { coreMutants } from "./mutants-core.js";
import { cryptoMutants } from "./mutants-crypto.js";
import { opsMutants } from "./mutants-ops.js";

export interface Mutant {
  id: string;
  defect: string;
  target: string;
  coupled: string[];
  apply?: (subject: ModelSubject, ctx: MutateContext) => OAuthStoresSubjectV1;
  mutateFixture?: (
    fixture: ModelFixture,
    helpers: { pool: Pool; logs: string[]; bootModel: (schema: string) => Promise<OAuthStoresSubjectV1> },
  ) => void;
}

export function mutants(): Mutant[] {
  return [...coreMutants(), ...cryptoMutants(), ...opsMutants()];
}

/** §8: `coupled` may only name checks of C8, C10 or R. */
const COUPLABLE = /^(c8\.|c10\.|r\d\.)/;

/** Structural rules of the kill matrix itself, checked before running any mutant. */
export function matrixProblems(list: readonly Mutant[]): string[] {
  const problems: string[] = [];
  const targets = new Set<string>();
  for (const mutant of list) {
    if (targets.has(mutant.target)) problems.push(mutant.id + ": duplicate target " + mutant.target);
    targets.add(mutant.target);
    if (mutant.coupled.includes(mutant.target)) problems.push(mutant.id + ": coupled names its own target");
    for (const check of mutant.coupled) {
      if (!COUPLABLE.test(check)) problems.push(mutant.id + ": coupled names " + check + " outside C8, C10 and R");
    }
  }
  return problems;
}
