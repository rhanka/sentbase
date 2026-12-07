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

/**
 * Completion markers go last: `backup.json.sbenc` makes a base look complete to `verify` and to `prune`, so
 * a replication interrupted after it would publish a base whose parts are missing and let `prune` delete the
 * older, genuinely complete ones.
 */
function copyRank(name: string): number {
  if (name.endsWith("/backup.json.sbenc")) return 2;
  if (name.endsWith(".backup.zst.sbenc")) return 1;
  return 0;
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
  const heartbeatObjectKey = `${input.prefix}status/archiver.json`;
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
    // Design §3.5: the heartbeat is the only key rewritten by design; every archive object conflict refuses.
    if (entry.name === heartbeatObjectKey) {
      copies.push(entry.name);
      continue;
    }
    conflicts.push({ name: entry.name, sourceBytes: entry.bytes, destinationBytes: existing.bytes });
  }
  copies.sort((a, b) => copyRank(a) - copyRank(b) || (a < b ? -1 : a > b ? 1 : 0));
  return { copies, skips, conflicts };
}
