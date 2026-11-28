// Tenant operations for the synthetic phase-0 databases. All libpq processes run in the client pod.
import { atomic, dir, exclusive, fail, hash, run } from "./common.js";
import { readGuard, explicitTarget } from "./guard.js";
import { pathToFileURL } from "node:url";
import { join } from "node:path";
import { readFile } from "node:fs/promises";

export const namespace = "lab-moves";
export interface Endpoint {
  host: string;
  db: string;
  owner: string;
  spatial?: boolean;
}
export const sites = {
  alpine: { host: "legacy-alpine", db: "atlas", owner: "atlas" },
  pg16: { host: "plain-rw", db: "atlas", owner: "atlas" },
  gis: { host: "legacy-gis", db: "carto", owner: "carto", spatial: true },
  postgis: { host: "spatial-rw", db: "carto", owner: "carto", spatial: true },
  pool: { host: "shared-rw", db: "moving", owner: "moving" },
  single: { host: "single-rw", db: "moving", owner: "moving" },
  reverse: { host: "shared-rw", db: "moving_return", owner: "moving" },
  mergeFrom: { host: "merge-source-rw", db: "merging", owner: "merging" },
  mergeTo: { host: "shared-rw", db: "merging", owner: "merging" },
  partial: { host: "single-rw", db: "partial", owner: "moving" },
  sibling: { host: "shared-rw", db: "sibling", owner: "sibling" },
} satisfies Record<string, Endpoint>;
export const reader = (e: Endpoint) => e.owner + "_ro";
export const ops = (e: Endpoint) => e.owner + "_ops";
export type Kube = (...args: string[]) => Promise<string>;
export function labKube(args: string[]): Kube {
  const target = explicitTarget(args);
  return async (...cmd) => {
    await readGuard(target);
    return run("kubectl", [...target, "-n", namespace, ...cmd]);
  };
}
export function filterToc(toc: string) {
  if (!/^\d+; \d+ \d+ /m.test(toc)) throw Error("Archive TOC is empty");
  return toc
    .split("\n")
    .filter((line) => !/^\d+; \d+ \d+ (EXTENSION |COMMENT - EXTENSION )/.test(line))
    .join("\n");
}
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
}
export function verifySeal(a: Seal, b: Seal) {
  const lsn = (value: string) => value.split("/").reduce((n, part) => (n << 32n) + BigInt("0x" + part), 0n);
  for (const s of [a, b]) {
    if (
      !/^[0-9A-F]{1,8}\/[0-9A-F]{1,8}$/.test(s.lsn) ||
      !/^\d+$/.test(s.commits) ||
      !/^\d+\/\d+\/\d+$/.test(s.tuples) ||
      !/^[a-f0-9]{64}$/.test(s.content) ||
      (s.reset !== null && typeof s.reset !== "string")
    )
      throw Error("Incomplete source seal");
    if (s.limit !== 0 || s.writers !== 0 || s.prepared !== 0 || s.maxPrepared !== "0")
      throw Error("Writer fence is open");
  }
  if (
    lsn(b.lsn) < lsn(a.lsn) ||
    BigInt(b.commits) < BigInt(a.commits) ||
    a.reset !== b.reset ||
    a.tuples !== b.tuples ||
    a.content !== b.content
  )
    throw Error("Source changed across dump");
}
export function recordRef(e: Endpoint) {
  return e.host + "/" + e.db;
}
const pause = (ms: number) => new Promise((r) => setTimeout(r, ms));
export class TenantMove {
  constructor(
    readonly kube: Kube,
    readonly pod: string,
  ) {}
  exec(...args: string[]) {
    return this.kube("exec", this.pod, "--", ...args);
  }
  connection(e: Endpoint, role: string) {
    if (![e.db, e.owner, role].every((v) => /^[a-z][a-z0-9_]*$/.test(v)) || !/^[a-z][a-z0-9-]*$/.test(e.host))
      throw Error("Invalid lab database reference");
    return [
      "env",
      "PGHOST=" + e.host,
      "PGUSER=" + role,
      "PGDATABASE=" + e.db,
      "PGPASSFILE=/auth/" + role + "/pgpass",
      "PGSSLMODE=" + (e.host.startsWith("legacy-") ? "disable" : "require"),
      "PGCONNECT_TIMEOUT=5",
      "LC_ALL=C",
    ];
  }
  sql(e: Endpoint, role: string, query: string) {
    return this.exec(...this.connection(e, role), "psql", "-XAtqw", "-v", "ON_ERROR_STOP=1", "-c", query);
  }
  async fenceDenied(e: Endpoint) {
    const result = await this.exec(
      ...this.connection(e, e.owner),
      "sh",
      "-ec",
      'if err=$(psql -XAtqw -c "select 1" 2>&1); then echo open; else case "$err" in *"too many connections for role"*) echo fenced;; *"pg_hba.conf rejects connection"*) echo hba;; *) echo unknown;; esac; fi',
    );
    return result;
  }
  async snapshot(e: Endpoint) {
    // C ordering makes row checksums independent of the database's libc collation.
    const role = reader(e);
    const rows = await this.sql(
      e,
      role,
      `
      SELECT count(*), md5(string_agg(row_to_json(p)::text,',' ORDER BY id)) FROM parent p;
      SELECT count(*), md5(string_agg(row_to_json(c)::text,',' ORDER BY id)) FROM child c;
      SELECT last_value,is_called FROM parent_id_seq;
      SELECT count(*),sum(id) FROM child_view;
      SELECT indexrelid::regclass,indisvalid,indisready,pg_get_indexdef(indexrelid)
        FROM pg_index WHERE indrelid IN ('parent'::regclass,'child'::regclass) ORDER BY 1::text,pg_get_indexdef(indexrelid) COLLATE "C";
      SELECT conname,convalidated,pg_get_constraintdef(oid) FROM pg_constraint
        WHERE conrelid IN ('parent'::regclass,'child'::regclass) ORDER BY conname COLLATE "C";
      SELECT pg_get_viewdef('child_view'::regclass);
      SELECT relname,pg_get_userbyid(relowner),has_table_privilege(current_user,oid,'SELECT'),
        has_table_privilege(current_user,oid,'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER') FROM pg_class WHERE oid IN
        ('parent'::regclass,'child'::regclass,'child_view'::regclass) ORDER BY relname COLLATE "C";
      SHOW search_path;
      ${e.spatial ? "SELECT ST_SRID(location),count(*) FROM child WHERE ST_DWithin(location,ST_SetSRID(ST_Point(1,1),4326),10) GROUP BY 1; SELECT extversion FROM pg_extension WHERE extname='postgis';" : ""}
    `,
    );
    if (
      !["parent_pkey", "child_pkey", "child_search"].every((index) => rows.includes(index + "|t|t|CREATE")) ||
      !rows.includes("child_parent_id_fkey|t|FOREIGN KEY") ||
      !rows.includes("child_view|" + e.owner + "|t|f") ||
      !rows.includes("parent|" + e.owner + "|t|f") ||
      !rows.includes("child|" + e.owner + "|t|f") ||
      (e.spatial && !rows.includes("4326|"))
    )
      throw Error("Fixture catalog or grants incomplete");
    return e.spatial ? rows + "\n" + (await this.sridCatalog(e, role)) : rows;
  }
  sridCatalog(e: Endpoint, role: string) {
    return this.sql(
      e,
      role,
      "SELECT count(*),md5(string_agg(md5(row_to_json(s)::text),'' ORDER BY srid)) FROM public.spatial_ref_sys s",
    );
  }
  async seal(e: Endpoint): Promise<Seal> {
    const data = await this.sql(
      e,
      ops(e),
      `SELECT json_build_object(
      'lsn',pg_current_wal_insert_lsn(),'commits',xact_commit::text,'reset',stats_reset,
      'tuples',concat_ws('/',tup_inserted,tup_updated,tup_deleted),
      'limit',(SELECT rolconnlimit FROM pg_roles WHERE rolname='${e.owner}'),
      'writers',(SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND usename='${e.owner}'),
      'prepared',(SELECT count(*) FROM pg_prepared_xacts),'maxPrepared',current_setting('max_prepared_transactions'))
      FROM pg_stat_database WHERE datname=current_database()`,
    );
    return { ...JSON.parse(data), content: hash(await this.snapshot(e)) };
  }
  async precheck(e: Endpoint) {
    if (
      (await this.sql(
        e,
        ops(e),
        "SELECT current_setting('max_prepared_transactions'),count(*) FROM pg_prepared_xacts",
      )) !== "0|0"
    )
      throw Error("Prepared transactions prevent fencing");
  }
  async drain(e: Endpoint) {
    for (let i = 0; i < 90; i++) {
      if ((await this.fenceDenied(e)) === "fenced") break;
      if (i === 89) throw Error("Writer reconnect did not reach the engine fence");
      await pause(1000);
    }
    const drained = await this.sql(
      e,
      ops(e),
      `SELECT pg_terminate_backend(pid,5000) FROM pg_stat_activity
      WHERE datname=current_database() AND usename='${e.owner}'`,
    );
    if (drained.split("\n").some((v) => v && v !== "t")) throw Error("Writer drain failed");
    return drained ? drained.split("\n").length : 0;
  }
  async dump(e: Endpoint, target: Endpoint) {
    const work = await this.exec("mktemp", "-d", "/work/archive.XXXXXX");
    if (!/^\/work\/archive\.[a-zA-Z0-9]+$/.test(work)) throw Error("Invalid private archive path");
    const before = await this.seal(e);
    verifySeal(before, before);
    const start = Date.now();
    const options: string[] = [];
    if (e.spatial) {
      // PostGIS owns this table. COPY checks INSERT even for an empty extension-data stream.
      // Omit it only when every catalog row already exists identically at the destination.
      if (
        !target.spatial ||
        (await this.sridCatalog(e, reader(e))) !== (await this.sridCatalog(target, target.owner))
      )
        throw Error("Spatial reference catalogs differ");
      options.push("--exclude-table-data=public.spatial_ref_sys");
    }
    await this.exec(
      ...this.connection(e, reader(e)),
      "pg_dump",
      "-w",
      "-Fc",
      ...options,
      "-f",
      work + "/db.dump",
    );
    const after = await this.seal(e);
    verifySeal(before, after);
    const digest = (await this.exec("sha256sum", work + "/db.dump")).split(" ")[0]!;
    const bytes = Number(await this.exec("stat", "-c", "%s", work + "/db.dump"));
    const toc = await this.exec("pg_restore", "-l", work + "/db.dump");
    const kept = filterToc(toc);
    await this.exec("sh", "-ec", 'umask 077; printf "%s\n" "$1" > "$2/list"', "toc", kept, work);
    return {
      work,
      digest,
      bytes,
      removed: toc.split("\n").length - kept.split("\n").length,
      before,
      after,
      ms: Date.now() - start,
    };
  }
  async empty(e: Endpoint) {
    // Ask pg_dump which user objects it would recreate. Extension-owned indexes and
    // composite types have internal dependencies and are not reliably found via deptype alone.
    const toc = await this.exec(
      ...this.connection(e, e.owner),
      "sh",
      "-ec",
      'umask 077; f=$(mktemp /work/schema.XXXXXX); trap \'rm -f "$f"\' EXIT; pg_dump -w -s -Fc -f "$f"; pg_restore -l "$f"',
    );
    const objects = toc.split("\n").filter((line) => /^\d+; /.test(line));
    const allowed = new Set(e.spatial ? ["postgis", "plpgsql"] : ["plpgsql"]);
    for (const line of objects) {
      const extension = line.match(/^\d+; \d+ \d+ (?:EXTENSION - |COMMENT - EXTENSION )(\w+)(?: |$)/);
      if (!extension || !allowed.has(extension[1]!)) throw Error("Occupied target refused: " + recordRef(e));
    }
    if (
      e.spatial &&
      (await this.sql(e, e.owner, "SELECT count(*) FROM pg_extension WHERE extname='postgis'")) !== "1"
    )
      throw Error("Target PostGIS extension missing");
  }
  async restore(e: Endpoint, a: Awaited<ReturnType<TenantMove["dump"]>>, interrupt = false) {
    await this.empty(e);
    const args = this.connection(e, e.owner);
    const file = a.work + "/db.dump";
    if ((await this.exec("sha256sum", file)).split(" ")[0] !== a.digest)
      throw Error("Archive digest changed");
    if ((await this.sql(e, e.owner, "SELECT rolsuper FROM pg_roles WHERE rolname=current_user")) !== "f")
      throw Error("Restore requires non-superuser");
    const journal = join(dir, "move-restore-" + e.host + "-" + e.db + ".json");
    const status = (state: string) =>
      atomic(journal, JSON.stringify({ target: recordRef(e), archive: a.digest, state }));
    await status("reserved");
    await this.sql(e, e.owner, "CREATE SCHEMA move_in_progress");
    const start = Date.now();
    if (interrupt) {
      // Pause COPY behind a target lock, then interrupt the native data restore.
      await this.exec(
        ...args,
        "pg_restore",
        "-w",
        "--exit-on-error",
        "--no-owner",
        "--section=pre-data",
        "-L",
        a.work + "/list",
        "-d",
        e.db,
        file,
      );
      await this.exec(
        ...args,
        "sh",
        "-ec",
        'PGAPPNAME=interrupt-lock psql -Xqw -c "BEGIN; LOCK TABLE parent,child IN ACCESS EXCLUSIVE MODE; SELECT pg_sleep(120)" </dev/null >/dev/null 2>&1 &',
      );
      const activity = (condition: string) =>
        this.sql(
          e,
          e.owner,
          "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND " + condition,
        );
      async function waitFor(check: () => Promise<string>) {
        for (let i = 0; i < 40; i++) {
          if ((await check()) === "1") return;
          await pause(250);
        }
        throw Error("Restore interrupt synchronization failed");
      }
      try {
        await waitFor(() => activity("application_name='interrupt-lock' AND wait_event='PgSleep'"));
        await this.exec(
          ...args,
          "sh",
          "-ec",
          '(set +e; PGAPPNAME=interrupt-copy pg_restore -w --exit-on-error --no-owner --section=data -L "$1/list" -d "$2" "$1/db.dump" & pid=$!; echo "$pid" > "$1/pid"; wait "$pid"; echo $? > "$1/status") </dev/null >/dev/null 2>&1 &',
          "restore",
          a.work,
          e.db,
        );
        await waitFor(() => activity("application_name='interrupt-copy' AND wait_event_type='Lock'"));
        await this.exec("sh", "-ec", 'kill -TERM "$(cat "$1/pid")"', "interrupt", a.work);
        await waitFor(
          async () =>
            await this.exec(
              "sh",
              "-c",
              'test -f "$1/status" && test "$(cat "$1/status")" -gt 0 && echo 1 || echo 0',
              "signal",
              a.work,
            ),
        );
      } finally {
        await this.sql(
          e,
          e.owner,
          "SELECT pg_terminate_backend(pid,5000) FROM pg_stat_activity WHERE datname=current_database() AND application_name='interrupt-lock'",
        );
      }
      if (
        (await this.sql(e, e.owner, "SELECT (SELECT count(*) FROM parent)+(SELECT count(*) FROM child)")) !==
        "0"
      )
        throw Error("Interrupted restore unexpectedly loaded rows");
      await status("interrupted");
      throw Error("Interrupted restore scratch: " + recordRef(e));
    }
    await this.exec(
      ...args,
      "pg_restore",
      "-w",
      "--exit-on-error",
      "--no-owner",
      "-L",
      a.work + "/list",
      "-d",
      e.db,
      file,
    );
    await this.sql(e, e.owner, "ANALYZE parent,child; DROP SCHEMA move_in_progress");
    await status("analyzed");
    return Date.now() - start;
  }
  async switch(id: string, from: Endpoint, to: Endpoint, sealed: Seal) {
    if (id !== from.owner || id !== to.owner || recordRef(await this.routed(id)) !== recordRef(from))
      throw Error("Current route mismatch");
    if (hash(await this.snapshot(to)) !== sealed.content) throw Error("Comparison rejected; freeze held");
    verifySeal(sealed, await this.seal(from));
    await atomic(join(dir, id + "-route.json"), JSON.stringify(to));
  }
  async routed(id: string): Promise<Endpoint> {
    if (!/^[a-z][a-z0-9_]*$/.test(id)) throw Error("Invalid lab route name");
    return JSON.parse(await readFile(join(dir, id + "-route.json"), "utf8"));
  }
}

// Tenant-only CLI for a provisioned fixture. The conductor owns the CNPG fence and the initial route.
async function main() {
  const [operation, scenario, ...flags] = process.argv.slice(2);
  const plans = {
    alpine: [16, sites.alpine, sites.pg16],
    gis: [16, sites.gis, sites.postgis],
    split: [17, sites.pool, sites.single],
    merge: [17, sites.mergeFrom, sites.mergeTo],
    rollback: [17, sites.single, sites.reverse],
  } as const;
  if (!scenario || !Object.hasOwn(plans, scenario))
    throw Error("Expected alpine, gis, split, merge or rollback");
  const [major, from, to] = plans[scenario as keyof typeof plans];
  const tenant = new TenantMove(labKube(flags), "move-client-" + major);
  switch (operation) {
    case "precheck":
      await tenant.precheck(from);
      break;
    case "drain":
      await tenant.precheck(from);
      console.log("Writer sessions terminated", await tenant.drain(from));
      break;
    case "transfer": {
      if (recordRef(await tenant.routed(from.owner)) !== recordRef(from))
        throw Error("Current route mismatch");
      await tenant.empty(to);
      await tenant.sql(to, to.owner, "ALTER DATABASE " + to.db + " SET search_path=public");
      const archive = await tenant.dump(from, to);
      await tenant.restore(to, archive);
      await tenant.switch(from.owner, from, to, archive.after);
      console.log("Verified switch", recordRef(to), "archive SHA-256", archive.digest);
      break;
    }
    case "postcheck": {
      const active = await tenant.routed(from.owner);
      console.log(recordRef(active), "catalog and data SHA-256", hash(await tenant.snapshot(active)));
      break;
    }
    default:
      throw Error("Expected precheck, drain, transfer or postcheck");
  }
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) exclusive(main).catch(fail);
