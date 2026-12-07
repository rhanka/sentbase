/**
 * Shared vocabulary of the ports (§3). Every operation reports a protocol refusal as a
 * `Result` and a storage failure as a rejection shaped `StoreFailureV1`: one rule, applied
 * to operations that return `void` as well.
 */

/** An opaque host transaction handle. The suite only ever passes it back. */
export type Tx = unknown;

export type Result<T, C extends string> =
  | { ok: true; value: T }
  | { ok: false; error: { v: 1; code: C; ref?: string } };

export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };

/** The shape of every rejection caused by storage: driver error, constraint, trigger, lost connection. */
export interface StoreFailureV1 {
  name: "OAuthStoreError";
  v: 1;
  code: "storage_failure";
  ref?: string;
}

export function ok<T>(value: T): { ok: true; value: T } {
  return { ok: true, value };
}

export function refuse<C extends string>(code: C): { ok: false; error: { v: 1; code: C } } {
  return { ok: false, error: { v: 1, code } };
}
