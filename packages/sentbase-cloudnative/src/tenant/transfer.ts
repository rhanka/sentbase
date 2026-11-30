import { mkdtemp, rm } from "node:fs/promises";
import { isAbsolute, join, normalize } from "node:path/posix";
import { dnsLabel } from "../contracts/request.js";
import type { DbRef } from "../contracts/ports.js";
import { verifyArchive, verifySeal, type Seal } from "./checks.js";

export interface PgConnection extends DbRef {
  role: string;
  passfile: string;
}
export interface PgCommand {
  executable: "pg_dump" | "pg_restore" | "vacuumdb";
  argv: string[];
  env: Record<string, string>;
}
export async function withArchiveDirectory<T>(parent: string, use: (work: string) => Promise<T>): Promise<T> {
  const work = await mkdtemp(join(parent, "archive-"));
  try {
    return await use(work);
  } finally {
    await rm(work, { recursive: true, force: true });
  }
}
export function archivePath(path: string): string {
  if (
    !isAbsolute(path) ||
    path === "/" ||
    path.endsWith("/") ||
    normalize(path) !== path ||
    /[\0\r\n]/.test(path)
  )
    throw new Error("Expected an absolute mounted file path");
  return path;
}
function environment(connection: PgConnection): Record<string, string> {
  if (
    connection.host.length > 253 ||
    !connection.host.split(".").every((s) => dnsLabel.test(s)) ||
    ![connection.role, connection.database].every((s) => /^[a-z][a-z0-9_]{0,62}$/.test(s))
  )
    throw new Error("Invalid PostgreSQL endpoint or login");
  return {
    PGHOST: connection.host,
    PGDATABASE: connection.database,
    PGUSER: connection.role,
    PGPASSFILE: archivePath(connection.passfile),
    PGSSLMODE: "require",
    PGCONNECT_TIMEOUT: "5",
    LC_ALL: "C",
  };
}

const entry = /^\d+;\s+\d+\s+\d+\s+/;
function tocLines(toc: string): string[] {
  const lines = toc.split(/\r?\n/);
  if (lines.some((line) => line.trim() !== "" && !line.startsWith(";") && !entry.test(line)))
    throw new Error("Malformed archive TOC entry");
  return lines;
}
export interface ExtensionAcl {
  extension: string;
  // pg_restore's namespace + object description, e.g. "public FUNCTION st_area(geometry)".
  aclObject: string;
}
export const extensionAclSql = `SELECT json_build_object('extension',e.extname,'aclObject',coalesce(n.nspname,'-')||' '||m.description)
  FROM pg_extension e JOIN pg_depend d ON d.refclassid='pg_extension'::regclass AND d.refobjid=e.oid AND d.deptype='e'
  JOIN LATERAL (
    SELECT c.relnamespace AS namespace, (CASE c.relkind WHEN 'S' THEN 'SEQUENCE ' ELSE 'TABLE ' END)||c.relname AS description
      FROM pg_class c WHERE d.classid='pg_class'::regclass AND c.oid=d.objid
    UNION ALL SELECT p.pronamespace,(CASE p.prokind WHEN 'p' THEN 'PROCEDURE ' WHEN 'a' THEN 'AGGREGATE ' ELSE 'FUNCTION ' END)
      ||quote_ident(p.proname)||'('||(CASE WHEN p.prokind='a' AND p.pronargs=0 THEN '*'
        ELSE pg_get_function_identity_arguments(p.oid) END)||')'
      FROM pg_proc p WHERE d.classid='pg_proc'::regclass AND p.oid=d.objid
    UNION ALL SELECT t.typnamespace,(CASE t.typtype WHEN 'd' THEN 'DOMAIN ' ELSE 'TYPE ' END)||t.typname FROM pg_type t WHERE d.classid='pg_type'::regclass AND t.oid=d.objid
    UNION ALL SELECT NULL::oid,'SCHEMA '||ns.nspname FROM pg_namespace ns WHERE d.classid='pg_namespace'::regclass AND ns.oid=d.objid
    UNION ALL SELECT NULL::oid,'LANGUAGE '||l.lanname FROM pg_language l WHERE d.classid='pg_language'::regclass AND l.oid=d.objid
    UNION ALL SELECT NULL::oid,'FOREIGN DATA WRAPPER '||f.fdwname FROM pg_foreign_data_wrapper f
      WHERE d.classid='pg_foreign_data_wrapper'::regclass AND f.oid=d.objid
    UNION ALL SELECT NULL::oid,'FOREIGN SERVER '||s.srvname FROM pg_foreign_server s WHERE d.classid='pg_foreign_server'::regclass AND s.oid=d.objid
  ) m ON true LEFT JOIN pg_namespace n ON n.oid=m.namespace`;

const spatialData = /^TABLE DATA public spatial_ref_sys(?:\s|$)/;
function precreatedObject(extensions: readonly string[], members: readonly ExtensionAcl[]) {
  const installed = new Set(extensions);
  const acls = new Set(members.filter((m) => installed.has(m.extension)).map((m) => m.aclObject));
  if (installed.has("postgis")) acls.add("public TABLE spatial_ref_sys");
  return (line: string) => {
    if (!entry.test(line)) return false;
    const item = line.replace(entry, "");
    const name = item.match(/^(?:EXTENSION - |(?:COMMENT|ACL) - EXTENSION )(\S+)(?:\s|$)/)?.[1];
    if (name) return installed.has(name);
    if (spatialData.test(item)) return installed.has("postgis");
    if (!item.startsWith("ACL ")) return false;
    const target = item.slice(4).trimEnd();
    return acls.has(target) || acls.has(target.replace(/\s+\S+$/, ""));
  };
}
export function filterToc(
  toc: string,
  precreatedExtensions: readonly string[],
  members: readonly ExtensionAcl[] = [],
): string {
  const lines = tocLines(toc);
  if (!lines.some((line) => entry.test(line))) throw new Error("Archive TOC is empty");
  const omit = precreatedObject(precreatedExtensions, members);
  return lines.filter((line) => !omit(line)).join("\n");
}
// Inspect the target's schema-only dump before reserving it for a restore.
export function verifyEmptyTarget(
  schemaToc: string,
  precreatedExtensions: readonly string[],
  members: readonly ExtensionAcl[] = [],
): void {
  const lines = tocLines(schemaToc);
  const objects = lines.filter((line) => entry.test(line));
  if (!objects.length && !lines.some((line) => line.trimEnd() === "; Selected TOC Entries:"))
    throw new Error("Missing target schema TOC");
  const allowed = precreatedObject(precreatedExtensions, members);
  if (objects.some((line) => !allowed(line) || spatialData.test(line.replace(entry, ""))))
    throw new Error("Occupied target refused");
}
export function planDump(
  connection: PgConnection,
  archive: string,
  before: Seal,
  spatialCatalog?: { sourceHash: string; targetHash: string },
) {
  verifySeal(before, before);
  const options: string[] = [];
  if (spatialCatalog) {
    verifyArchive(spatialCatalog.sourceHash, spatialCatalog.targetHash);
    options.push("--exclude-table-data=public.spatial_ref_sys");
  }
  const dump: PgCommand = {
    executable: "pg_dump",
    argv: ["-w", "-Fc", ...options, "-f", archivePath(archive)],
    env: environment(connection),
  };
  const list: PgCommand = { executable: "pg_restore", argv: ["-l", archive], env: { LC_ALL: "C" } };
  return { dump, list };
}
export interface RestoreEvidence {
  expectedDigest: string;
  observedDigest: string;
  targetSchemaToc: string;
  targetSuperuser: boolean;
  toc: string;
  precreatedExtensions: readonly string[];
  extensionAcls?: readonly ExtensionAcl[];
  spatialCatalog?: { sourceHash: string; targetHash: string };
}
export function planRestore(
  connection: PgConnection,
  archive: string,
  tocFile: string,
  evidence: RestoreEvidence,
) {
  if (evidence.targetSuperuser !== false) throw new Error("Restore requires a non-superuser owner");
  verifyEmptyTarget(evidence.targetSchemaToc, evidence.precreatedExtensions, evidence.extensionAcls);
  verifyArchive(evidence.expectedDigest, evidence.observedDigest);
  if (archive === tocFile) throw new Error("Use separate archive and TOC files");
  if (
    evidence.precreatedExtensions.includes("postgis") &&
    tocLines(evidence.toc).some((l) => spatialData.test(l.replace(entry, "")))
  ) {
    if (!evidence.spatialCatalog) throw new Error("Spatial catalog parity required");
    verifyArchive(evidence.spatialCatalog.sourceHash, evidence.spatialCatalog.targetHash);
  }
  const filteredToc = filterToc(evidence.toc, evidence.precreatedExtensions, evidence.extensionAcls);
  const env = environment(connection);
  const restore: PgCommand = {
    executable: "pg_restore",
    argv: [
      "-w",
      "--exit-on-error",
      "--no-owner",
      "-L",
      archivePath(tocFile),
      "-d",
      connection.database,
      archivePath(archive),
    ],
    env,
  };
  const analyze: PgCommand = { executable: "vacuumdb", argv: ["-w", "--analyze-only"], env };
  return { filteredToc, restore, analyze };
}
