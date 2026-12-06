import type { ListEntry } from "./verify.js";

/**
 * `replicate` of design §8: catches an optional target up from a complete one by copying the same
 * ciphertext, so no key is needed. It never overwrites: an object present with another size is a conflict the
 * operator resolves by hand, because the writer could only replace it.
 */

export interface ReplicateConflict {
  name: string;
  sourceBytes: number;
  destinationBytes: number;
}

export interface ReplicatePlan {
  copies: string[];
  skips: string[];
  conflicts: ReplicateConflict[];
}

export function planReplicate(input: {
  source: readonly ListEntry[];
  destination: readonly ListEntry[];
  prefix: string;
}): ReplicatePlan {
  const present = new Map(input.destination.map((entry) => [entry.name, entry]));
  const copies: string[] = [];
  const skips: string[] = [];
  const conflicts: ReplicateConflict[] = [];
  for (const entry of input.source) {
    if (!entry.name.startsWith(input.prefix)) continue;
    const existing = present.get(entry.name);
    if (!existing) {
      copies.push(entry.name);
      continue;
    }
    if (existing.bytes === entry.bytes) {
      skips.push(entry.name);
      continue;
    }
    conflicts.push({ name: entry.name, sourceBytes: entry.bytes, destinationBytes: existing.bytes });
  }
  return { copies, skips, conflicts };
}
