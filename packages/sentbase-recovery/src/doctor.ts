import type { VerifyLevel } from "./verify.js";

/**
 * `doctor` of design §8: every precondition the runner depends on, checked once, before a tenant relies on
 * the archive. Findings carry a level so the command can exit 0, 2 (warning) or 3 (refused) like `verify`.
 */

export interface DoctorFinding {
  check: string;
  level: VerifyLevel;
  detail: string;
}

export interface DoctorReport {
  findings: DoctorFinding[];
  exitCode: 0 | 2 | 3;
}

export interface DoctorInput {
  nodeVersion: string;
  hasZstd: boolean;
  binaries: Record<string, boolean>;
  /** `id -u` inside the database container. */
  execUid: number;
  /** `id -u postgres` inside the container: Alpine 70, Debian 999, CloudNativePG 26. */
  postgresUid?: number | null;
  privilegeHelpers: readonly string[];
  walSegmentSize: number;
  tablespaces: number;
  spoolInsidePgdata: boolean;
  spoolFreeBytes: number;
  dataChecksums: boolean;
  failureDomainOk: boolean;
  /** True when `pg_is_in_recovery()` is true (standby, not primary). */
  inRecovery?: boolean;
  /** False when `replicationRole` lacks the PostgreSQL `REPLICATION` attribute. */
  replicationRoleOk?: boolean;
}

/** First 22.x with zstd in `node:zlib` (design §2). */
export const MIN_NODE = "22.15.0";

function atLeast(actual: string, minimum: string): boolean {
  const parse = (value: string) => value.split(".").map((part) => Number.parseInt(part, 10));
  const [aMajor = 0, aMinor = 0, aPatch = 0] = parse(actual);
  const [bMajor = 0, bMinor = 0, bPatch = 0] = parse(minimum);
  if (aMajor !== bMajor) return aMajor > bMajor;
  if (aMinor !== bMinor) return aMinor > bMinor;
  return aPatch >= bPatch;
}

export function doctor(input: DoctorInput): DoctorReport {
  const findings: DoctorFinding[] = [];

  if (!atLeast(input.nodeVersion, MIN_NODE)) {
    findings.push({
      check: "node",
      level: 3,
      detail: `Node ${input.nodeVersion} is older than ${MIN_NODE}`,
    });
  }
  if (!input.hasZstd) {
    findings.push({ check: "zstd", level: 3, detail: "node:zlib has no zstd; there is no gzip fallback" });
  }

  const missing = Object.entries(input.binaries)
    .filter(([, present]) => !present)
    .map(([name]) => name);
  if (missing.length) {
    findings.push({ check: "binaries", level: 3, detail: `missing on PATH: ${missing.join(", ")}` });
  }

  const postgresUid = input.postgresUid === undefined || input.postgresUid === null ? 70 : input.postgresUid;
  if (input.execUid !== postgresUid && input.execUid !== 0) {
    findings.push({
      check: "privilege",
      level: 3,
      detail: `exec runs as uid ${input.execUid}; only the postgres uid (${postgresUid}) or root can be used`,
    });
  } else if (input.execUid === 0 && input.privilegeHelpers.length === 0) {
    findings.push({ check: "privilege", level: 3, detail: "exec runs as root and no su-exec or gosu exists" });
  }

  // `tablespaces` counts user tablespaces only, so a default cluster reports 0.
  if (input.tablespaces !== 0) {
    findings.push({
      check: "tablespaces",
      level: 3,
      detail: `${input.tablespaces} user tablespaces: pg_basebackup -Ft needs a single tablespace`,
    });
  }

  if (input.spoolInsidePgdata) {
    findings.push({ check: "spool", level: 3, detail: "the spool is inside PGDATA and would enter every base backup" });
  }
  const segments = Math.floor(input.spoolFreeBytes / input.walSegmentSize);
  findings.push({
    check: "spool-space",
    level: segments >= 4 ? 0 : segments >= 1 ? 2 : 3,
    detail: `${segments} segments free in the spool; the runbook asks for at least 2 h of peak WAL`,
  });

  if (!input.dataChecksums) {
    findings.push({
      check: "data_checksums",
      level: 2,
      detail:
        "data checksums are off: corruption of restored pages stays silent; turning them on requires an offline initdb or pg_checksums",
    });
  }

  if (!input.failureDomainOk) {
    findings.push({
      check: "failure-domain",
      level: 3,
      detail: "no required target leaves the source failure domain",
    });
  }

  if (input.inRecovery === true) {
    findings.push({
      check: "recovery-state",
      level: 3,
      detail: "database is in recovery (standby): archive and init must target the primary",
    });
  }

  if (input.replicationRoleOk === false) {
    findings.push({
      check: "replication-role",
      level: 3,
      detail: "configured replicationRole lacks the REPLICATION attribute required by pg_basebackup",
    });
  }

  const worst = Math.max(0, ...findings.map((finding) => finding.level));
  return { findings, exitCode: (worst >= 3 ? 3 : worst === 2 ? 2 : 0) as 0 | 2 | 3 };
}
