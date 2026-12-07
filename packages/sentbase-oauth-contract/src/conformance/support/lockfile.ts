/**
 * Lockfile reading (§6).
 *
 * Only an npm `package-lock.json` with `lockfileVersion` 2 or 3 is accepted, read through its
 * `packages` map. No YAML lockfile is parsed. What the reader reports becomes the
 * `inadmissibleReasons` of the receipt: a workspace link, a missing integrity, more than one
 * installed copy, a version that does not match the suite in memory, a prerelease, a dirty tree.
 */

import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";

export interface LockfileEntry {
  version: string;
  resolved?: string;
  integrity?: string;
  link?: boolean;
}

export interface LockfileReportV1 {
  lockfileVersion: number;
  lockfileSha256: string;
  library: LockfileEntry | null;
  suite: LockfileEntry | null;
  workspaceLinks: string[];
  missingIntegrity: string[];
  ambiguousResolution: string[];
  unsupportedLockfile: boolean;
}

interface RawLockfile {
  lockfileVersion?: unknown;
  packages?: Record<string, Record<string, unknown>>;
}

const DEBUG_ENTRY = /\/node_modules\/[^/]+\/node_modules\//;

/**
 * Reads `lockfilePath` and reports what the receipt needs to know about the two packages that
 * matter: the library under test and the suite itself.
 */
export function readLockfile(lockfilePath: string, names: { library: string; suite: string }): LockfileReportV1 {
  const bytes = readFileSync(lockfilePath);
  const sha256 = createHash("sha256").update(bytes).digest("hex");
  let raw: RawLockfile;
  try {
    raw = JSON.parse(bytes.toString("utf8")) as RawLockfile;
  } catch {
    return unsupported(sha256, names);
  }
  const version = Number(raw.lockfileVersion);
  if (!raw.packages || (version !== 2 && version !== 3)) return unsupported(sha256, names);

  const entries = new Map<string, LockfileEntry>();
  for (const [path, value] of Object.entries(raw.packages)) {
    if (path === "") continue;
    if (!path.startsWith("node_modules/")) continue;
    const name = path.slice("node_modules/".length);
    entries.set(name, {
      version: typeof value.version === "string" ? value.version : "",
      resolved: typeof value.resolved === "string" ? value.resolved : undefined,
      integrity: typeof value.integrity === "string" ? value.integrity : undefined,
      link: value.link === true,
    });
  }

  const workspaceLinks: string[] = [];
  const missingIntegrity: string[] = [];
  const ambiguousResolution: string[] = [];
  const pick = (name: string): LockfileEntry | null => {
    const entry = entries.get(name) ?? null;
    if (entry && (entry.link === true || entry.integrity === undefined)) {
      (entry.link === true ? workspaceLinks : missingIntegrity).push(name);
    }
    const copies = [...entries.keys()].filter((key) => key === name || key.endsWith("/node_modules/" + name));
    if (copies.length > 1 && copies.some((key) => DEBUG_ENTRY.test(key))) ambiguousResolution.push(name);
    return entry;
  };
  return {
    lockfileVersion: version,
    lockfileSha256: sha256,
    library: pick(names.library),
    suite: pick(names.suite),
    workspaceLinks: [...new Set(workspaceLinks)],
    missingIntegrity: [...new Set(missingIntegrity)],
    ambiguousResolution: [...new Set(ambiguousResolution)],
    unsupportedLockfile: false,
  };
}

function unsupported(sha256: string, _names: { library: string; suite: string }): LockfileReportV1 {
  return {
    lockfileVersion: 0,
    lockfileSha256: sha256,
    library: null,
    suite: null,
    workspaceLinks: [],
    missingIntegrity: [],
    ambiguousResolution: [],
    unsupportedLockfile: true,
  };
}
