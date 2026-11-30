import { createHash } from "node:crypto";
import type { ExecutionOutcome, NamedRef, Operation } from "./ports.js";

export function digest(value: unknown): string {
  const json = JSON.stringify(value, (_key, v: unknown) =>
    v && typeof v === "object" && !Array.isArray(v)
      ? Object.fromEntries(Object.entries(v).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)))
      : v,
  );
  return createHash("sha256").update(json).digest("hex");
}
export const isDigest = (value: unknown): value is string => typeof value === "string" && /^[a-f0-9]{64}$/.test(value);
export function outcome(op: Operation, stepId: string, state: ExecutionOutcome["outcome"],
  observedRefs: readonly NamedRef[] = [], metadataHashes: readonly string[] = []): ExecutionOutcome {
  return { operationId: op.operationId, planDigest: op.planDigest, stepId, outcome: state, observedRefs, metadataHashes };
}
export function namedRef({ kind, namespace, name }: NamedRef): NamedRef {
  return { kind, namespace, name };
}
