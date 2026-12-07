/**
 * The one rule of §1.7: a protocol refusal is a `Result` value, a storage failure is a rejection.
 *
 * Every operation is called through `guarded`, which separates the two deterministic outcomes
 * from a third: a rejection that is not shaped `StoreFailureV1`. That third case is a protocol
 * error — a check records it as `protocol-error`, never as a pass and never as a refusal.
 */

import type { Result, StoreFailureV1 } from "../../ports/index.js";

export type Outcome<T> =
  | { kind: "value"; value: T }
  | { kind: "refused"; code: string; ref?: string }
  | { kind: "storage"; failure: StoreFailureV1 }
  | { kind: "error"; error: unknown };

/** True for an object shaped like `StoreFailureV1`. */
export function isStoreFailure(value: unknown): value is StoreFailureV1 {
  return (
    typeof value === "object" &&
    value !== null &&
    (value as StoreFailureV1).name === "OAuthStoreError" &&
    (value as StoreFailureV1).code === "storage_failure"
  );
}

function isResult(value: unknown): value is Result<unknown, string> {
  return typeof value === "object" && value !== null && "ok" in (value as Record<string, unknown>);
}

/** True for a `Result` whose `value` is itself a `Result` (an operation wrapped by `withTransaction`). */
function isNestedResult(value: unknown): boolean {
  if (!isResult(value)) return false;
  const outer = value as { ok: boolean; value?: unknown };
  return outer.ok === true && isResult(outer.value);
}

/** Runs a subject call and classifies its outcome. Never throws. */
export async function guarded<T>(call: () => Promise<T>): Promise<Outcome<T>> {
  let value: T;
  try {
    value = await call();
  } catch (error) {
    return isStoreFailure(error) ? { kind: "storage", failure: error } : { kind: "error", error };
  }
  // A call that returns a `Result` has one more layer: the refusal is inside it.
  if (isNestedResult(value)) {
    const inner = (value as unknown as Result<Result<T, string>, string>);
    if (!inner.ok) {
      const error = inner.error as { code: string; ref?: string };
      const refusal = { kind: "refused" as const, code: error.code };
      return error.ref === undefined ? refusal : { ...refusal, ref: error.ref };
    }
    value = inner.value as unknown as T;
  }
  if (isResult(value)) {
    const result = value as Result<T, string>;
    if (!result.ok) {
      const error = result.error as { code: string; ref?: string };
      const refusal = { kind: "refused" as const, code: error.code };
      return error.ref === undefined ? refusal : { ...refusal, ref: error.ref };
    }
    return { kind: "value", value: result.value };
  }
  return { kind: "value", value };
}

/** Unwraps the `Result` a `withTransaction` call returns, so a case sees one layer. */
export function settle<T>(outcome: Outcome<T>): Outcome<T> {
  if (outcome.kind !== "value") return outcome;
  const value = outcome.value as unknown;
  if (!isResult(value)) return outcome;
  const result = value as Result<unknown, string>;
  if (result.ok) return { kind: "value", value: result.value as T };
  const error = result.error as { code: string; ref?: string };
  const refusal = { kind: "refused" as const, code: error.code };
  return error.ref === undefined ? refusal : { ...refusal, ref: error.ref };
}

/** `guarded` followed by `settle`: the form every case uses for a call inside a transaction. */
export async function call<T>(work: () => Promise<T>): Promise<Outcome<T>> {
  const outcome = await guarded(work);
  return settle(settle(outcome) as never) as Outcome<T>;
}
