import { objectPrefix } from "./verify.js";

/**
 * Prefix fence (design §3.6). A restored copy keeps the source's `Database system identifier`; only its
 * timeline changes, so the pair `(systemIdentifier, timeline)` is what binds a prefix to one database.
 */

export function prefixFor(tenant: string, cluster: string): string {
  return objectPrefix(tenant, cluster);
}

export function fenceKeyFor(prefix: string): string {
  return `${prefix}fence/`;
}

export function fenceEntryName(systemIdentifier: string, timeline: number): string {
  return `${systemIdentifier}-${timeline.toString(16).toLowerCase().padStart(8, "0")}`;
}

export interface FencePair {
  systemIdentifier: string;
  timeline: number;
}

/** The timeline is written lowercase, but a listing may carry upper case: both name the same timeline. */
const FENCE_ENTRY = /^(\d{1,20})-([0-9a-fA-F]{8})$/;

export function parseFence(name: string): FencePair | null {
  // A listing returns full keys; the entry is the last path segment.
  const entry = name.includes("/") ? name.slice(name.lastIndexOf("/") + 1) : name;
  const match = FENCE_ENTRY.exec(entry);
  if (!match) return null;
  return { systemIdentifier: match[1]!, timeline: Number.parseInt(match[2]!, 16) };
}

export interface FenceResult {
  ok: boolean;
  exitCode: 0 | 3;
  reason: string;
}

/**
 * `archive run` and `backup run` call this at start and on every loop: exactly one entry, equal to the
 * live database's pair. Anything else stops with exit 3 and nothing is uploaded or removed.
 *
 * `parseFence` reads the last path segment, so a bare key list would let `fence/<anything>/<pair>`
 * satisfy the fence while a real listing of `fence/` is empty. `fenceDir` makes the direct-child rule
 * explicit, mirroring what `restore` (`restore-live.ts`) and `verify` (`commands.ts`) already require.
 */
export function verifyFence(input: {
  keys: readonly string[];
  live: FencePair;
  fenceDir: string;
}): FenceResult {
  // A nested object is not a fence entry: the writers would otherwise accept a key that `restore` rejects.
  // A key without the directory prefix is a bare entry name and is judged as one.
  const nested = input.keys.filter((key) => {
    const rel = key.startsWith(input.fenceDir) ? key.slice(input.fenceDir.length) : key;
    return rel.includes("/");
  });
  if (nested.length > 0) {
    return {
      ok: false,
      exitCode: 3,
      reason: `fence entry is not a direct child of ${input.fenceDir}: ${nested.slice(0, 5).join(", ")}`,
    };
  }
  // An entry the fence cannot parse is not "no entry": a foreign or malformed object in `fence/` means the
  // prefix is not provably this database's, so the check refuses instead of ignoring it.
  const parsed = input.keys.map((key) => parseFence(key));
  const unexpected = input.keys.filter((_, index) => parsed[index] === null);
  if (unexpected.length > 0) {
    return {
      ok: false,
      exitCode: 3,
      reason: `unexpected object in fence/: ${unexpected.length} entry(ies) name no system identifier and timeline`,
    };
  }
  const entries = parsed.filter((entry): entry is FencePair => entry !== null);
  if (entries.length === 0) {
    return { ok: false, exitCode: 3, reason: "no fence object: run init against this database" };
  }
  if (entries.length > 1) {
    return { ok: false, exitCode: 3, reason: `fence/ holds ${entries.length} entries: one timeline per prefix` };
  }
  const found = entries[0]!;
  if (found.systemIdentifier !== input.live.systemIdentifier) {
    return {
      ok: false,
      exitCode: 3,
      reason: `fence system identifier ${found.systemIdentifier} does not match the live database ${input.live.systemIdentifier}`,
    };
  }
  if (found.timeline !== input.live.timeline) {
    return {
      ok: false,
      exitCode: 3,
      reason: `fence timeline ${found.timeline} does not match the live timeline ${input.live.timeline}`,
    };
  }
  return { ok: true, exitCode: 0, reason: "fence matches the live database" };
}

/** `init` refuses when `fence/` is not empty (design §3.6). */
export function assertFenceEmpty(existing: readonly string[]): void {
  if (existing.length > 0) {
    throw new Error(`fence/ already holds ${existing.length} entry: one timeline per prefix`);
  }
}
