/**
 * Suite-owned assertions and the check runner (§5.1).
 *
 * A check either returns, or throws a `CheckFailure` carrying one of the closed codes of §6.
 * Anything else is a `protocol-error`, which is a failure: a suite that hid its own bugs as
 * passes would prove nothing.
 */

import { inspect } from "node:util";
import type { CheckReceiptV1, CheckResult, FailureCode } from "../../receipt/index.js";
import type { CaseRun, StepId } from "./case-run.js";

/** Renders anything the suite caught, for the `c10.errors` haystack. */
export function renderError(error: unknown): string {
  if (typeof error === "string") return error;
  const parts: string[] = [];
  try {
    parts.push(String(error));
  } catch {
    parts.push("<unrenderable>");
  }
  if (error !== null && typeof error === "object") {
    const stack = (error as { stack?: unknown }).stack;
    if (typeof stack === "string") parts.push(stack);
    try {
      parts.push(JSON.stringify(error) ?? "");
    } catch {
      parts.push("<unserialisable>");
    }
    try {
      parts.push(inspect(error, { depth: 6 }));
    } catch {
      parts.push("<uninspectable>");
    }
  }
  return parts.join("\n");
}

export class CheckFailure extends Error {
  readonly code: FailureCode;
  readonly ref?: string;

  constructor(code: FailureCode, ref?: string) {
    super(ref === undefined ? code : code + " " + ref);
    this.name = "CheckFailure";
    this.code = code;
    if (ref !== undefined) this.ref = ref;
  }
}

export function fail(code: FailureCode = "assertion", ref?: string): never {
  throw new CheckFailure(code, ref);
}

export function assert(
  condition: unknown,
  what: string,
  detail?: unknown,
  code: FailureCode = "assertion",
): asserts condition {
  if (!condition) throw new CheckFailure(code, detail === undefined ? what : what + " " + String(detail));
}

export function equal(actual: unknown, expected: unknown, what: string): void {
  if (canonical(actual) !== canonical(expected)) throw new CheckFailure("assertion", what);
}

/** Order-independent structural form, so `undefined` and `NaN` compare as themselves. */
export function canonical(value: unknown): string {
  if (value instanceof Date) return "date:" + value.toISOString();
  if (value === undefined) return "undefined";
  if (typeof value === "number") return Number.isNaN(value) ? "NaN" : String(value);
  if (typeof value === "bigint") return value + "n";
  if (typeof value === "function") return "function";
  if (typeof value === "symbol") return "symbol";
  if (value === null || typeof value !== "object") return JSON.stringify(value) ?? String(value);
  if (value instanceof Uint8Array) return "bytes:" + Buffer.from(value).toString("hex");
  if (Array.isArray(value)) return "[" + value.map(canonical).join(",") + "]";
  const record = value as Record<string, unknown>;
  return (
    "{" +
    Object.keys(record)
      .sort()
      .map((key) => JSON.stringify(key) + ":" + canonical(record[key]))
      .join(",") +
    "}"
  );
}

export interface CheckDefinition {
  id: string;
  run: (run: CaseRun) => Promise<void>;
}

export interface CaseDefinition {
  id: StepId;
  checks: CheckDefinition[];
  /** Runs before the case's checks; its failure fails the case. */
  setup?: (run: CaseRun) => Promise<void>;
  /** Runs after the case's checks, whatever their outcome. */
  teardown?: (run: CaseRun) => Promise<void>;
}

/** Registers every check id of the suite, so an unselected step can be reported `not-covered`. */
export function checkIdsOf(definition: CaseDefinition): string[] {
  return definition.checks.map((check) => check.id);
}

/** Case result from its checks: a case passes only when every check passes. */
export function caseResult(checks: CheckReceiptV1[]): CheckResult {
  if (checks.length === 0) return "not-covered";
  if (checks.every((check) => check.result === "not-covered")) return "not-covered";
  return checks.every((check) => check.result === "pass") ? "pass" : "fail";
}

/** Runs one check under the policy timeout and maps its outcome to a receipt entry. */
export async function runCheck(
  run: CaseRun,
  check: CheckDefinition,
  timeoutMs: number,
): Promise<{ receipt: CheckReceiptV1; durationMs: number }> {
  const started = Date.now();
  const openedBefore = run.opened.length;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new CheckFailure("timeout")), timeoutMs);
  });
  try {
    // Promise.race cannot cancel an in-flight JS promise; on timeout we close any subjects opened
    // by this check before the next check starts so later checks do not inherit them.
    await Promise.race([check.run(run), timeout]);
    return { receipt: { id: check.id, result: "pass" }, durationMs: Date.now() - started };
  } catch (error) {
    if (error instanceof CheckFailure) {
      if (error.code === "timeout") {
        const openedByCheck = run.opened.splice(openedBefore);
        for (const subject of openedByCheck) {
          await subject.close().catch(() => undefined);
        }
      }
      const receipt: CheckReceiptV1 = {
        id: check.id,
        result: error.code === "not-covered" ? "not-covered" : "fail",
        code: error.code,
      };
      if (error.ref !== undefined) receipt.ref = error.ref;
      return { receipt, durationMs: Date.now() - started };
    }
    run.errors.push(check.id + ": " + renderError(error));
    return { receipt: { id: check.id, result: "fail", code: "protocol-error" }, durationMs: Date.now() - started };
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}
