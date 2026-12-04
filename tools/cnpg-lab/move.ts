// Tenant SQL and archive operations. Each client session has one credential.
import {
  extensionAclSql,
  filterToc as packageFilterToc,
  observeContent,
  observeSeal,
  stagedPassfile,
  tableHashSql,
  tenantWork,
  verifyEmptyTarget,
  verifyPostcheck,
  verifySeal,
  withArchiveDirectory,
  writerRolesSql,
  type Seal,
  type SnapshotReader,
  type ExtensionAcl,
} from "@sentropic/sentbase-cloudnative/tenant";
import { guardKubeTarget, guardKubectlCommand } from "@sentropic/sentbase-cloudnative/platform";
import { atomic, config, context, dir, exclusiveLock, fail, hash, runScoped, server } from "./common.js";
import { namespace, sites, sqlHost, reader, type Endpoint, type Kube } from "./move-endpoints.js";
import type { WithClient } from "./move-fixtures.js";
import { dirname, join, resolve } from "node:path";
import { readFile, realpath } from "node:fs/promises";
import { pathToFileURL } from "node:url";
import { isDeepStrictEqual } from "node:util";
import { parse } from "yaml";

export { verifySeal, type Seal };
export { sites, reader, ops, type Endpoint } from "./move-endpoints.js";
export const moveScenarios = {
  alpine: [sites.alpine, sites.pg16], gis: [sites.gis, sites.postgis], split: [sites.pool, sites.single],
  merge: [sites.mergeFrom, sites.mergeTo], rollback: [sites.single, sites.reverse],
} as const;
export const tenantOperations = ["precheck", "drain", "transfer", "postcheck"] as const;
export type TenantOperation = typeof tenantOperations[number];
export interface MoveAccess { kubeconfig: string; pod: string }
export interface ApprovedMoveSession extends MoveAccess { role: string; endpoint: Endpoint }
export interface ClientSession {
  exec: Kube;
  upload(localFile: string, remoteFile: string): Promise<string>;
  download(remoteFile: string, localFile: string): Promise<string>;
  access?: MoveAccess;
}
export function scopedMoveKube(kubeconfig: string): Kube {
  return (...args) => {
    guardKubectlCommand(args);
    return runScoped("kubectl", ["--kubeconfig", kubeconfig, "--context", context, "-n", namespace, ...args], { KUBECONFIG: kubeconfig });
  };
}
export function movePodSession(kube: Kube, pod: string): ClientSession {
  const exec: Kube = (...args) => kube("exec", pod, "-c", "client", "--", ...args);
  return {
    exec,
    upload: (local, remote) => kube("cp", "-c", "client", "--no-preserve", local, pod + ":" + remote),
    download: (remote, local) => kube("cp", "-c", "client", pod + ":" + remote, local),
  };
}
export function filterToc(
  toc: string,
  extensions: readonly string[] = ["postgis", "plpgsql"],
  acls: readonly ExtensionAcl[] = [],
) {
  return packageFilterToc(toc, extensions, acls);
}
export function recordRef(e: Endpoint) {
  return sqlHost(e) + "/" + e.db;
}
const pause = (ms: number) => new Promise((r) => setTimeout(r, ms));
interface Archive {
  work: string;
  digest: string;
  bytes: number;
  removed: number;
  before: Seal;
  after: Seal;
  sourceContent: string;
  ms: number;
}
export class TenantMove {
  constructor(readonly withClient: WithClient, private readonly artifactDirectory = dir) {}
  connection(e: Endpoint, role: string) {
    if (![e.db, e.owner, role].every((v) => /^[a-z][a-z0-9_]*$/.test(v)) || !/^[a-z][a-z0-9-]*$/.test(e.host))
      throw Error("Invalid lab database reference");
    return [
      "env",
      "PGHOST=" + sqlHost(e),
      "PGUSER=" + role,
      "PGDATABASE=" + e.db,
      "PGPASSFILE=" + stagedPassfile,
      "PGSSLMODE=" + (e.host.startsWith("legacy-") ? "disable" : "require"),
      "PGCONNECT_TIMEOUT=5",
      "LC_ALL=C",
    ];
  }
  sql(e: Endpoint, role: string, query: string, client?: ClientSession): Promise<string> {
    if (!client) return this.withClient(role, (c) => this.sql(e, role, query, c), [e]);
    return client.exec(...this.connection(e, role), "psql", "-XAtqw", "-v", "ON_ERROR_STOP=1", "-c", query);
  }
  async fenceDenied(e: Endpoint, role = e.owner, client?: ClientSession): Promise<string> {
    if (!client) return this.withClient(role, (c) => this.fenceDenied(e, role, c), [e]);
    return client.exec(
      ...this.connection(e, role),
      "sh",
      "-ec",
      'if err=$(psql -XAtqw -c "select 1" 2>&1); then echo open; else case "$err" in *"too many connections for role"*) echo fenced;; *"pg_hba.conf rejects connection"*) echo hba;; *) echo unknown;; esac; fi',
    );
  }
  sqlReader(e: Endpoint, role: string, client: ClientSession): SnapshotReader {
    return {
      read: (q) => this.sql(e, role, q, client),
      hashRows: async (q) => {
        // A FIFO preserves the psql exit status and bounds memory on both sides of the transport.
        const output = await client.exec(
          ...this.connection(e, role),
          "PGOPTIONS=-c timezone=UTC -c datestyle=ISO,YMD -c intervalstyle=postgres -c extra_float_digits=3 -c bytea_output=hex -c row_security=off",
          "sh",
          "-ec",
          [
            'd=$(mktemp -d); trap \'rm -rf "$d"\' EXIT; mkfifo "$d/rows"',
            'sha256sum < "$d/rows" > "$d/hash" & sum=$!',
            'rc=0; psql -XAtqw -v ON_ERROR_STOP=1 -c "$1" > "$d/rows" || rc=$?',
            'wait "$sum"; test "$rc" = 0; cat "$d/hash"',
          ].join("\n"),
          "hash-rows",
          "COPY (" + q + ") TO STDOUT",
        );
        const digest = output.split(" ")[0]!;
        if (!/^[a-f0-9]{64}$/.test(digest)) throw Error("Invalid streamed digest");
        return digest;
      },
    };
  }
  snapshot(e: Endpoint) {
    return this.withClient(
      reader(e),
      async (c) => (await observeContent(this.sqlReader(e, reader(e), c), e.owner)).content,
      [e],
    );
  }
  seal(e: Endpoint) {
    return this.withClient(reader(e), (c) => observeSeal(e.owner, this.sqlReader(e, reader(e), c)), [e]);
  }
  loginMembers(e: Endpoint, client?: ClientSession) {
    return this.sql(
      e,
      reader(e),
      "SELECT rolname FROM (" + writerRolesSql(e.owner) + ") w ORDER BY rolname",
      client,
    ).then((rows) => {
      const roles = rows.split("\n");
      if (!roles.includes(e.owner) || !roles.every((r) => /^[a-z][a-z0-9_]{0,62}$/.test(r)))
        throw Error("Invalid writer role inventory");
      return roles;
    });
  }
  async precheck(e: Endpoint) {
    if (
      (await this.sql(
        e,
        reader(e),
        "SELECT current_setting('max_prepared_transactions'),count(*) FROM pg_prepared_xacts",
      )) !== "0|0"
    )
      throw Error("Prepared transactions prevent fencing");
  }
  async drain(e: Endpoint) {
    for (const role of await this.loginMembers(e)) {
      await this.withClient(role, async (c) => {
        for (let i = 0; i < 90; i++) {
          if ((await this.fenceDenied(e, role, c)) === "fenced") return;
          await pause(1000);
        }
        throw Error("Writer reconnect did not reach the engine fence for " + role);
      }, [e]);
    }
    const drained = await this.sql(
      e,
      e.owner + "_drain",
      `SELECT pg_terminate_backend(pid,5000) FROM pg_stat_activity
      WHERE datname=current_database() AND usesysid IN (SELECT oid FROM (${writerRolesSql(e.owner)}) w)`,
    );
    if (drained.split("\n").some((v) => v && v !== "t")) throw Error("Writer drain failed");
    return drained ? drained.split("\n").length : 0;
  }
  async withDump<T>(e: Endpoint, target: Endpoint, use: (archive: Archive) => Promise<T>) {
    return withArchiveDirectory(this.artifactDirectory, async (work) => {
      const before = await this.seal(e);
      verifySeal(before, before);
      const start = Date.now(),
        options: string[] = [];
      const sourceContent = await this.snapshot(e);
      if (e.spatial) {
        const srids = tableHashSql("public", "spatial_ref_sys");
        const source = await this.withClient(reader(e), (c) =>
          this.sqlReader(e, reader(e), c).hashRows(srids),
          [e],
        );
        if (
          !target.spatial ||
          source !==
            (await this.withClient(target.owner, (c) =>
              this.sqlReader(target, target.owner, c).hashRows(srids),
              [target],
            ))
        )
          throw Error("Spatial reference catalogs differ");
        options.push("--exclude-table-data=public.spatial_ref_sys");
      }
      const file = tenantWork + "/db.dump";
      const observed = await this.withClient(reader(e), async (c) => {
        await c.exec(...this.connection(e, reader(e)), "pg_dump", "-w", "-Fc", ...options, "-f", file);
        const digest = (await c.exec("sha256sum", file)).split(" ")[0]!;
        const bytes = Number(await c.exec("stat", "-c", "%s", file));
        if (!/^[a-f0-9]{64}$/.test(digest) || !Number.isSafeInteger(bytes) || bytes <= 0)
          throw Error("Invalid archive metadata");
        const toc = await c.exec("pg_restore", "-l", file);
        const acls = await this.extensionAcls(e, c, reader(e));
        const kept = filterToc(toc, e.spatial ? ["postgis", "plpgsql"] : ["plpgsql"], acls);
        await atomic(join(work, "list"), kept);
        await c.download(file, join(work, "db.dump"));
        return { digest, bytes, removed: toc.split("\n").length - kept.split("\n").length };
      }, [e]);
      const after = await this.seal(e);
      verifySeal(before, after);
      return await use({ work, before, after, sourceContent, ms: Date.now() - start, ...observed });
    });
  }
  async extensionAcls(e: Endpoint, client: ClientSession, role: string): Promise<ExtensionAcl[]> {
    if (!e.spatial) return [];
    const rows = await this.sql(e, role, extensionAclSql, client);
    return rows
      .split("\n")
      .filter(Boolean)
      .map((line) => JSON.parse(line) as ExtensionAcl);
  }
  async empty(e: Endpoint, client?: ClientSession): Promise<void> {
    if (!client) return this.withClient(e.owner, (c) => this.empty(e, c), [e]);
    const toc = await client.exec(
      ...this.connection(e, e.owner),
      "sh",
      "-ec",
      'f=$(mktemp); trap \'rm -f "$f"\' EXIT; pg_dump -w -s -Fc -f "$f"; pg_restore -l "$f"',
    );
    try {
      verifyEmptyTarget(
        toc,
        e.spatial ? ["postgis", "plpgsql"] : ["plpgsql"],
        await this.extensionAcls(e, client, e.owner),
      );
    } catch (err) {
      if (err instanceof Error && err.message === "Occupied target refused")
        throw Error("Occupied target refused: " + recordRef(e));
      throw err;
    }
    if (
      e.spatial &&
      (await this.sql(e, e.owner, "SELECT count(*) FROM pg_extension WHERE extname='postgis'", client)) !==
        "1"
    )
      throw Error("Target PostGIS extension missing");
  }
  async restore(e: Endpoint, a: Archive, interrupt = false, client?: ClientSession): Promise<number> {
    if (!client) return this.withClient(e.owner, (c) => this.restore(e, a, interrupt, c), [e]);
    await this.empty(e, client);
    await client.upload(join(a.work, "db.dump"), tenantWork + "/db.dump");
    await client.upload(join(a.work, "list"), tenantWork + "/list");
    const exec = client.exec;
    const sql = (query: string) => this.sql(e, e.owner, query, client);
    const args = this.connection(e, e.owner);
    const file = tenantWork + "/db.dump";
    if ((await exec("sha256sum", file)).split(" ")[0] !== a.digest) throw Error("Archive digest changed");
    if ((await sql("SELECT rolsuper FROM pg_roles WHERE rolname=current_user")) !== "f")
      throw Error("Restore requires non-superuser");
    const journal = join(this.artifactDirectory, "move-restore-" + e.host + "-" + e.db + ".json");
    const status = (state: string) =>
      atomic(journal, JSON.stringify({ target: recordRef(e), archive: a.digest, state }));
    await status("reserved");
    await sql("CREATE SCHEMA move_in_progress");
    const start = Date.now();
    if (interrupt) {
      // Pause COPY behind a target lock, then interrupt the native data restore.
      await exec(
        ...args,
        "pg_restore",
        "-w",
        "--exit-on-error",
        "--no-owner",
        "--section=pre-data",
        "-L",
        tenantWork + "/list",
        "-d",
        e.db,
        file,
      );
      await exec(
        ...args,
        "sh",
        "-ec",
        'PGAPPNAME=interrupt-lock psql -Xqw -c "BEGIN; LOCK TABLE parent,child IN ACCESS EXCLUSIVE MODE; SELECT pg_sleep(120)" </dev/null >/dev/null 2>&1 &',
      );
      const activity = (condition: string) =>
        sql("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND " + condition);
      async function waitFor(check: () => Promise<string>) {
        for (let i = 0; i < 40; i++) {
          if ((await check()) === "1") return;
          await pause(250);
        }
        throw Error("Restore interrupt synchronization failed");
      }
      try {
        await waitFor(() => activity("application_name='interrupt-lock' AND wait_event='PgSleep'"));
        await exec(
          ...args,
          "sh",
          "-ec",
          '(set +e; PGAPPNAME=interrupt-copy pg_restore -w --exit-on-error --no-owner --section=data -L "$1/list" -d "$2" "$1/db.dump" & pid=$!; echo "$pid" > "$1/pid"; wait "$pid"; echo $? > "$1/status") </dev/null >/dev/null 2>&1 &',
          "restore",
          tenantWork,
          e.db,
        );
        await waitFor(() => activity("application_name='interrupt-copy' AND wait_event_type='Lock'"));
        await exec("sh", "-ec", 'kill -TERM "$(cat "$1/pid")"', "interrupt", tenantWork);
        await waitFor(
          async () =>
            await exec(
              "sh",
              "-c",
              'test -f "$1/status" && test "$(cat "$1/status")" -gt 0 && echo 1 || echo 0',
              "signal",
              tenantWork,
            ),
        );
      } finally {
        await sql(
          "SELECT pg_terminate_backend(pid,5000) FROM pg_stat_activity WHERE datname=current_database() AND application_name='interrupt-lock'",
        );
      }
      if ((await sql("SELECT (SELECT count(*) FROM parent)+(SELECT count(*) FROM child)")) !== "0")
        throw Error("Interrupted restore unexpectedly loaded rows");
      await status("interrupted");
      throw Error("Interrupted restore scratch: " + recordRef(e));
    }
    await exec(
      ...args,
      "pg_restore",
      "-w",
      "--exit-on-error",
      "--no-owner",
      "-L",
      tenantWork + "/list",
      "-d",
      e.db,
      file,
    );
    await exec(...args, "vacuumdb", "-w", "--analyze-only");
    await sql("DROP SCHEMA move_in_progress");
    await status("analyzed");
    return Date.now() - start;
  }
  async switch(id: string, from: Endpoint, to: Endpoint, archive: Pick<Archive, "sourceContent" | "after">) {
    const current = await this.routed(id);
    if (current.owner !== from.owner || recordRef(current) !== recordRef(from))
      throw Error("Current route mismatch");
    const restored = await this.snapshot(to);
    verifyPostcheck(archive.sourceContent, restored);
    verifySeal(archive.after, await this.seal(from));
    await atomic(join(this.artifactDirectory, id + "-route.json"), JSON.stringify(to));
    return restored;
  }
  async routed(id: string): Promise<Endpoint> {
    if (!/^[a-z][a-z0-9_]*$/.test(id)) throw Error("Invalid lab route name");
    const route = JSON.parse(await readFile(join(this.artifactDirectory, id + "-route.json"), "utf8"));
    if (route.peer === undefined) {
      const site = Object.values(sites).find(site => site.host === route.host);
      if (!site) throw Error("Unknown lab SQL endpoint");
      route.peer = site.peer;
    }
    return route;
  }
}

export async function runTenantMove(tenant: TenantMove, operation: string, from: Endpoint, to: Endpoint) {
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
      await tenant.withDump(from, to, async (archive) => {
        await tenant.restore(to, archive);
        await tenant.switch(from.owner, from, to, archive);
        console.log("Verified switch", recordRef(to), "archive SHA-256", archive.digest);
      });
      break;
    }
    case "postcheck": {
      const active = await tenant.routed(from.owner);
      console.log(recordRef(active), "catalog and data SHA-256", await tenant.snapshot(active));
      break;
    }
    default:
      throw Error("Expected precheck, drain, transfer or postcheck");
  }
}

export async function runScopedTenantMove(args: string[]) {
  const [operation, scenario, flag, manifest] = args;
  if (args.length !== 4 || !operation || !tenantOperations.some(verb => verb === operation) ||
      !scenario || !Object.hasOwn(moveScenarios, scenario) || flag !== "--sessions" || !manifest)
    throw Error("Expected precheck, drain, transfer or postcheck, a move scenario and --sessions <path>");
  const [from, to] = moveScenarios[scenario as keyof typeof moveScenarios];
  // The standalone CLI holds a per-route lock with its own identity, distinct from the
  // conductor's lab lock, so a second direct invocation is refused before it reads the
  // approved sessions, the route or any pod file.
  await exclusiveLock("sentbase-cnpg-move-" + from.owner, async () => {
    const sessions: ApprovedMoveSession[] = JSON.parse(await readFile(manifest, "utf8"));
    // Artifacts (route, restore journal, dump work) stay beside the approved manifest in the
    // tenant's private directory, never in the installer's lab directory.
    const tenant = new TenantMove(async (role, action, endpoints) => {
      const session = sessions.find(entry => entry.role === role && endpoints.length === 1 &&
        isDeepStrictEqual(entry.endpoint, endpoints[0]));
      if (!session || !/^move-client-[a-z0-9-]+$/.test(session.pod) || resolve(session.kubeconfig) === config)
        throw Error("Expected an approved pod session for the requested move login and endpoint");
      const kubeconfig = await realpath(session.kubeconfig);
      if (kubeconfig !== session.kubeconfig) throw Error("Expected an explicit scoped kubeconfig path");
      const raw = await readFile(kubeconfig, "utf8");
      guardKubeTarget({ kubeconfig, context, expectedServerFingerprint: hash(server) }, raw);
      const user = parse(raw).users[0].user;
      if (Object.keys(user).length !== 1 || typeof user.token !== "string" || !user.token)
        throw Error("Expected a token-only move kubeconfig");
      return action(movePodSession(scopedMoveKube(kubeconfig), session.pod));
    }, dirname(manifest));
    await runTenantMove(tenant, operation, from, to);
  }, "Another CNPG lab move is running");
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href)
  runScopedTenantMove(process.argv.slice(2)).catch(fail);
