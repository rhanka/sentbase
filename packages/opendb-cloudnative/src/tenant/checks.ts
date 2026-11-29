export interface Seal {
  lsn: string;
  commits: string;
  tuples: string;
  reset: string | null;
  limit: number;
  writers: number;
  prepared: number;
  maxPrepared: string;
  content: string;
  ddl: string;
  sequences: string;
}
const isHash = (value: unknown): value is string => typeof value === "string" && /^[a-f0-9]{64}$/.test(value);
function lsn(value: string): bigint {
  const [segment, offset] = value.split("/");
  return (BigInt("0x" + segment) << 32n) + BigInt("0x" + offset);
}
export function verifySeal(before: Seal, after: Seal): void {
  for (const s of [before, after]) {
    if (
      typeof s.lsn !== "string" ||
      !/^[0-9A-F]{1,8}\/[0-9A-F]{1,8}$/.test(s.lsn) ||
      typeof s.commits !== "string" ||
      !/^\d+$/.test(s.commits) ||
      typeof s.tuples !== "string" ||
      !/^\d+\/\d+\/\d+$/.test(s.tuples) ||
      ![s.content, s.ddl, s.sequences].every(isHash) ||
      !(s.reset === null || (typeof s.reset === "string" && s.reset.length > 0))
    )
      throw new Error("Incomplete source seal");
    if (s.limit !== 0 || s.writers !== 0 || s.prepared !== 0 || s.maxPrepared !== "0")
      throw new Error("Writer fence is open");
  }
  // Siblings advance the WAL and read-only probes commit. Only regressions invalidate those counters.
  if (
    lsn(after.lsn) < lsn(before.lsn) ||
    BigInt(after.commits) < BigInt(before.commits) ||
    before.reset !== after.reset ||
    before.tuples !== after.tuples ||
    before.ddl !== after.ddl ||
    before.sequences !== after.sequences ||
    before.content !== after.content
  )
    throw new Error("Source changed across dump");
}

// Compare SHA-256 of the tenant's ordered data, sequence, catalog, grants and settings observations.
export function verifyPostcheck(sealedContent: string, restoredContent: string): void {
  if (!isHash(sealedContent) || restoredContent !== sealedContent)
    throw new Error("Post-restore comparison failed");
}
export function verifyArchive(expected: string, observed: string): void {
  if (!isHash(expected) || observed !== expected) throw new Error("Archive digest mismatch");
}
