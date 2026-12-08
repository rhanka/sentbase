import { buildPgHbaRules, retainedSlotLogins } from "@sentropic/sentbase-cloudnative/tenant";
import { fileURLToPath, pathToFileURL } from "node:url";
// Disposable lab conductor. Set up each legacy pair, then the shared/dedicated PG17 pair.
import { dirname, join, resolve } from "node:path";
import { isDeepStrictEqual } from "node:util";
import { constants, statSync } from "node:fs";
import { chmod, copyFile, lstat, mkdir, mkdtemp, open, readdir, readFile, rm, stat } from "node:fs/promises";
import { homedir } from "node:os";
import { setTimeout as sleep } from "node:timers/promises";
import { atomic, dir, exclusive, fail, root, run } from "./common.js";
import { fixtures, grantMovePod, moveClients, type ClientSession, type WithClient } from "./move-fixtures.js";
import { sites as s, TenantMove, ops, reader, recordRef, moveScenarios, tenantOperations, verifySeal,
  type ApprovedMoveSession, type Endpoint, type TenantOperation } from "./move.js";

// The tenant subprocess must not share the installer's OS identity, HOME, lab directory or
// Docker access. It runs under a sandbox principal (uid 65534) with a private HOME holding
// only copies of its scoped session kubeconfigs and the current route, a cleared environment
// and a mount namespace where the installer's home, the lab directory, /run (daemon socket)
// and the installer's scratch tree do not exist.
// Fail closed before any session is collected: the tenant boundary needs bubblewrap and kubectl.
function requireTool(tool: string) {
  for (const entry of (process.env.PATH ?? "").split(":")) {
    if (!entry) continue;
    try {
      if (statSync(resolve(entry, tool)).isFile()) return;
    } catch { /* Keep scanning the PATH entries. */ }
  }
  throw Error("Required tenant sandbox tool not found on PATH: " + tool);
}
async function copyPrivate(from: string, to: string) {
  await copyFile(from, to);
  await chmod(to, 0o600);
}
// Node installed under the installer's home (nvm, fnm, mise, volta) must stay reachable after
// the home is masked; its prefix is re-bound read-only after the mask and before the bind.
export function nodePrefix(maskedHome: string) {
  return process.execPath.startsWith(maskedHome.endsWith("/") ? maskedHome : maskedHome + "/")
    ? dirname(dirname(process.execPath))
    : undefined;
}
export async function runTenantPhase(withClient: WithClient, operation: TenantOperation, scenario: keyof typeof moveScenarios) {
  const [from, to] = moveScenarios[scenario];
  // Only the active move's route crosses the boundary in either direction: a request-scoped
  // name keeps sibling tenants' routes out of reach and leaves nothing else to re-ingest.
  const routeFile = from.owner + "-route.json";
  const requests: Record<TenantOperation, [Endpoint, string][]> = {
    precheck: [[from, reader(from)]],
    drain: [reader(from), from.owner, ops(from), from.owner + "_drain"].map(role => [from, role]),
    transfer: [[from, reader(from)], [to, to.owner], [to, reader(to)]],
    postcheck: [[from, reader(from)], [to, reader(to)]],
  };
  requireTool("bwrap");
  requireTool("kubectl");
  // The sandbox arguments start with their own argv[0]; the host never joins a PATH entry
  // for it, so the tenant cannot reach a host directory through an argument.
  const bwrap = "bwrap";
  const kubectl = "kubectl";
  await mkdir(join(root, "tmp"), { recursive: true });
  const home = await mkdtemp(join(root, "tmp", "cnpg-tenant-"));
  try {
    // The current route crosses the boundary so the tenant can read and update it.
    await copyPrivate(join(dir, routeFile), join(home, routeFile));
    async function collect(index: number, sessions: ApprovedMoveSession[]): Promise<string> {
      const request = requests[operation][index];
      if (request) {
        const [endpoint, role] = request;
        return withClient(role, ({ access }) => {
          if (!access) throw Error("Missing scoped pod access");
          return collect(index + 1, [...sessions, { ...access, endpoint, role }]);
        }, [endpoint]);
      }
      // Only private copies of the scoped credentials cross into the sandbox.
      const scoped: ApprovedMoveSession[] = [];
      for (const session of sessions) {
        const kubeconfig = join(home, "session-" + scoped.length + ".json");
        await copyPrivate(session.kubeconfig, kubeconfig);
        scoped.push({ ...session, kubeconfig });
      }
      const manifest = join(home, "sessions.json");
      await atomic(manifest, JSON.stringify(scoped));
      const varRun = await lstat("/var/run").catch(() => undefined);
      // The checkout is readable for its sources, but its scratch tree and repository metadata
      // are masked. A tmpfs mountpoint must already exist under the read-only bind, so a
      // directory is masked only when this checkout has it; `.git` is a file in a worktree.
      const hidden: string[] = [];
      for (const name of [".h2a", ".git"]) {
        const found = await lstat(join(root, name)).catch(() => undefined);
        if (found?.isDirectory()) hidden.push("--tmpfs", join(root, name));
        else if (found) hidden.push("--ro-bind-try", "/dev/null", join(root, name));
      }
      // The installer's Node binary stays runnable when it lives under the masked home.
      const node = nodePrefix(homedir());
      return run(bwrap, [
        // The tenant's mount namespace sees the private home at a path with no host twin.
        "bwrap",
        "--unshare-user", "--uid", "65534", "--gid", "65534", "--unshare-pid",
        "--new-session", "--die-with-parent",
        "--ro-bind", "/", "/",
        "--dev", "/dev", "--proc", "/proc",
        "--tmpfs", "/tmp",
        "--tmpfs", "/run",
        ...(varRun?.isSymbolicLink() ? [] : ["--tmpfs", "/var/run"]),
        "--tmpfs", homedir(),
        ...(node ? ["--ro-bind", node, node] : []),
        "--ro-bind", root, root,
        ...hidden,
        "--tmpfs", join(root, "tmp"),
        "--bind", home, home,
        "--ro-bind", kubectl, kubectl,
        "--clearenv",
        "--setenv", "PATH", "/usr/bin:/bin:" + dirname(kubectl),
        "--setenv", "HOME", home,
        "--setenv", "TMPDIR", home,
        "--setenv", "KUBECONFIG", scoped[0]!.kubeconfig,
        "--", process.execPath, ...process.execArgv,
        fileURLToPath(new URL("./move.ts", import.meta.url)), operation, scenario, "--sessions", manifest,
      ]);
    }
    const output = await collect(0, []);
    if (output) console.log(output);
    // Publish the updated route from the sandbox back into the lab directory. The file is
    // opened without following symlinks and must still be a single-link regular file holding
    // the approved source or target route, so a tenant-planted link or FIFO cannot launder the
    // installer's lab config into the lab directory and back into the next sandbox.
    const copyBack = join(home, routeFile);
    const handle = await open(copyBack, constants.O_RDONLY | constants.O_NOFOLLOW).catch((e: NodeJS.ErrnoException) => {
      // A symlink is refused by name, never followed; an absent route simply leaves the
      // previously published route in place.
      if (e.code === "ENOENT") return undefined;
      if (e.code === "ELOOP") throw Error("Refused a sandbox route that is a symbolic link: " + routeFile);
      throw e;
    });
    if (handle) {
      try {
        const info = await handle.stat();
        if (!info.isFile() || info.nlink !== 1 || info.size > 4096)
          throw Error("Refused a sandbox route that is not a bounded regular file: " + routeFile);
        const parsed: unknown = JSON.parse(await handle.readFile("utf8"));
        if (!isDeepStrictEqual(parsed, from) && !isDeepStrictEqual(parsed, to))
          throw Error("Refused a sandbox route that does not match the approved move: " + routeFile);
        await mkdir(dir, { recursive: true, mode: 0o700 });
        await atomic(join(dir, routeFile), JSON.stringify(parsed));
      } finally {
        await handle.close();
      }
    }
  } finally {
    await rm(home, { recursive: true, force: true });
  }
}

export async function runMoveLab(argv: string[]) {
  const [action, ...rest] = argv;
  const [operation, scenario, ...flags] = rest;
  if (tenantOperations.some(verb => verb === action)) throw Error("Use move.ts with an approved --sessions file");
  const args = action === "tenant-phase" ? flags : rest;
  const selected = action === "tenant-phase" ? scenario : action === "gis-retry" ? "gis" : action === "broken-seal" ? "merge" : action;
  const scenarioName = selected && Object.hasOwn(moveScenarios, selected) ? selected as keyof typeof moveScenarios : undefined;
  if (action === "tenant-phase" && (!scenarioName || !tenantOperations.some(verb => verb === operation)))
    throw Error("Expected tenant-phase <operation> <scenario> with explicit lab target");
  const f = fixtures(args);
  await f.kube("delete", "rolebinding", "cnpg-lab-move-tenant", "--ignore-not-found");
  const major = ["alpine", "gis", "setup-alpine", "setup-gis", "gis-retry"].includes(selected ?? "") ? 16 : 19;
  const grant = grantMovePod(args, f.kube);
  const t = new TenantMove(moveClients(f.kube, grant, major, scenarioName ? moveScenarios[scenarioName] : []));
  const siblingTenant = new TenantMove(moveClients(f.kube, grant, major, [s.sibling]));
  if (action === "tenant-phase") {
    await runTenantPhase(t.withClient, operation as TenantOperation, scenarioName!);
    return;
  }
  const record = (key: string, value: unknown) =>
    atomic(join(dir, "move-" + key + ".json"), JSON.stringify(value, null, 2));
  async function seed(e: Endpoint) {
    const sql = `
      CREATE TABLE parent(id serial PRIMARY KEY,label text NOT NULL);
      CREATE TABLE child(id integer PRIMARY KEY,parent_id integer NOT NULL REFERENCES parent(id)
        ${e.spatial ? ",location geometry(Point,4326) NOT NULL" : ""});
      INSERT INTO parent(label) SELECT 'fixture-'||g FROM generate_series(1,32) g;
      INSERT INTO child SELECT g,(g%32)+1 ${e.spatial ? ",ST_SetSRID(ST_Point(g%90,g%45),4326)" : ""}
        FROM generate_series(1,8192) g;
      CREATE INDEX child_search ON child ${e.spatial ? "USING gist(location)" : "(parent_id)"};
      CREATE VIEW child_view AS SELECT id,parent_id FROM child WHERE id % 2=0;
      GRANT SELECT ON parent,child,child_view TO ${reader(e)};
      GRANT SELECT ON SEQUENCE parent_id_seq TO ${reader(e)};`;
    await t.sql(e, e.owner, sql);
    await t.sql(e, e.owner, "ANALYZE parent,child");
    await t.sql(e, e.owner, "ALTER DATABASE " + e.db + " SET search_path=public");
    await atomic(join(dir, e.owner + "-route.json"), JSON.stringify(e));
  }
  async function locale(e: Endpoint, role: string) {
    return t.sql(
      e,
      role,
      `SELECT datcollate,datctype,datlocprovider,coalesce(datcollversion,'(none)'),
      (SELECT string_agg(v,',' ORDER BY v) FROM unnest(ARRAY['z','ä','A','a','Z','é']) v)
      FROM pg_database WHERE datname=current_database();` +
        (e.spatial ? " SELECT postgis_full_version();" : ""),
    );
  }
  async function expectFailure(fn: () => Promise<unknown>, prefix: string) {
    try {
      await fn();
    } catch (e) {
      if (e instanceof Error && e.message.startsWith(prefix)) return;
      throw e;
    }
    throw Error("Expected rejection: " + prefix);
  }
  async function markWriter(e: Endpoint, c: ClientSession) {
    await c.exec(
      ...t.connection(e, e.owner),
      "sh",
      "-ec",
      'PGAPPNAME=move-held-writer psql -XAtqw -c "select pg_sleep(1200)" </dev/null >/dev/null 2>&1 &',
    );
    for (let i = 0; i < 20; i++) {
      if (
        (await t.sql(
          e,
          e.owner,
          "SELECT count(*) FROM pg_stat_activity WHERE application_name='move-held-writer' AND datname=current_database()",
          c,
        )) === "1"
      )
        return;
      await sleep(300);
    }
    throw Error("Test writer session missing");
  }
  async function footprint() {
    const pods = await f.kube(
      "get",
      "pods",
      "-A",
      "--no-headers",
      "-o",
      "custom-columns=N:.metadata.namespace,P:.metadata.name,PHASE:.status.phase,NODE:.spec.nodeName",
    );
    const pvc = await f.kube(
      "get",
      "pvc",
      "-A",
      "--no-headers",
      "-o",
      "custom-columns=N:.metadata.namespace,P:.metadata.name",
    );
    return {
      time: new Date().toISOString(),
      pods: pods.split("\n").filter(Boolean),
      pvc: pvc.split("\n").filter(Boolean),
    };
  }
  let pulseStart = 0;
  async function sibling() {
    return siblingTenant.sql(
      s.sibling,
      "sibling",
      "SELECT count(*),min(pid),max(pid) FROM pulse WHERE n > " + pulseStart,
    );
  }
  async function withPulse(action: () => Promise<void>) {
    await siblingTenant.withClient("sibling", async (c) => {
      pulseStart = Number(await siblingTenant.sql(s.sibling, "sibling", "SELECT coalesce(max(n),0) FROM pulse", c));
      await c.exec(
        ...siblingTenant.connection(s.sibling, "sibling"),
        "sh",
        "-ec",
        'echo "INSERT INTO pulse(pid) VALUES(pg_backend_pid());" > pulse.sql; pgbench -n -T 3600 -R 10 -f pulse.sql </dev/null >/dev/null 2>&1 &',
      );
      for (let i = 0; (await sibling()).startsWith("0|"); i++) {
        if (i === 30) throw Error("Missing sibling pulse");
        await sleep(200);
      }
      await action();
    }, [s.sibling]);
  }
  async function move(id: string, e: Endpoint, to: Endpoint, negative = false, held = false) {
    if (recordRef(await t.routed(e.owner)) !== recordRef(e)) throw Error("Current route mismatch");
    await t.empty(to);
    await t.sql(to, to.owner, "ALTER DATABASE " + to.db + " SET search_path=public");
    if ((await t.sql(to, to.owner, "SHOW search_path")) !== "public") throw Error("Owner setting missing");
    await runTenantPhase(t.withClient, "precheck", scenarioName!);
    const drained = held
      ? await t.drain(e)
      : await t.withClient(e.owner, async (c) => {
          await markWriter(e, c);
          await f.fence(e, 0, await t.loginMembers(e));
          return t.drain(e);
        }, [e]);
    if (drained !== (held ? 0 : 1)) throw Error("Unexpected held writer count");
    const start = await footprint();
    const pulseBefore = major === 19 ? await sibling() : null;
    console.log("Dump", id);
    await t.withDump(e, to, async (archive) => {
      const pulseAfter = major === 19 ? await sibling() : null;
      if (pulseBefore && pulseAfter) {
        const [a, pid] = pulseBefore.split("|"),
          [b, first, last] = pulseAfter.split("|");
        if (Number(b) <= Number(a) || pid !== first || pid !== last)
          throw Error("Sibling did not advance on its original session");
      }
      await record(id + "-seal", archive);
      const sourceLocale = await locale(e, reader(e));
      const destLocale = await locale(to, to.owner);
      if (negative) {
        await expectFailure(() => t.restore(s.partial, archive, true), "Interrupted restore scratch");
        await expectFailure(() => t.restore(s.partial, archive), "Occupied target refused");
      }
      console.log("Restore", id);
      const restoreMs = await t.restore(to, archive);
      await expectFailure(() => t.restore(to, archive), "Occupied target refused");
      if (negative) {
        await t.sql(to, to.owner, "UPDATE parent SET label='bad-comparison' WHERE id=1");
        await expectFailure(() => t.switch(e.owner, e, to, archive), "Post-restore comparison failed");
        if ((await t.fenceDenied(e)) !== "fenced" || recordRef(await t.routed(e.owner)) !== recordRef(e))
          throw Error("Comparison released source");
        await t.sql(to, to.owner, "UPDATE parent SET label='fixture-1' WHERE id=1");
      }
      const restored = await t.switch(e.owner, e, to, archive);
      const dest = await t.routed(e.owner);
      const result = {
        id,
        runId: (await readFile(join(dir, "cluster-id"), "utf8")).trim(),
        source: recordRef(e),
        target: recordRef(dest),
        drained,
        sourceLocale,
        destLocale,
        ...archive,
        restoreMs,
        pulseBefore,
        pulseAfter,
        start,
        end: await footprint(),
        sourceCatalog: archive.sourceContent,
        digestAfterRestore: restored,
        freshOwnerSetting: await t.sql(dest, dest.owner, "SHOW search_path"),
      };
      await record(id, result);
      console.log("Verified switch", id, result.target);
    });
    if (action !== "gis-retry") await runTenantPhase(t.withClient, "postcheck", scenarioName!);
  }
  switch (action) {
    case "init":
      await f.init();
      break;
    case "setup-alpine":
      await f.legacy(s.alpine);
      await f.cluster("plain", 16, [s.pg16]);
      await f.database(s.pg16);
      break;
    case "setup-gis":
      await f.legacy(s.gis);
      await f.cluster("spatial", 16, [s.postgis], true);
      await f.database(s.postgis);
      break;
    case "release-legacy":
      await f.releaseLegacy();
      break;
    case "setup-pool":
      await f.cluster("shared", 17, [s.pool, s.sibling]);
      await f.database(s.pool);
      await f.database(s.sibling);
      await f.cluster("single", 17, [s.single]);
      await f.database(s.single);
      await f.database(s.partial);
      await f.hba(
        "single",
        buildPgHbaRules([
          { database: s.partial.db, role: s.partial.owner },
          { database: s.single.db, role: s.single.owner },
        ]).rules,
      );
      break;
    case "alpine":
      await seed(s.alpine);
      await move("alpine", s.alpine, s.pg16);
      break;
    case "gis":
      await seed(s.gis);
      await move("gis", s.gis, s.postgis);
      break;
    case "gis-retry": {
      const target = { ...s.postgis, db: "carto_retry" };
      await f.hba(
        "spatial",
        buildPgHbaRules(
          [target, s.postgis].flatMap((site) =>
            [site.owner, reader(site), ops(site), site.owner + "_drain"].map((role) => ({
              database: site.db,
              role,
            })),
          ),
        ).rules,
      );
      await f.database(target);
      await move("gis", s.gis, target, false, true);
      break;
    }
    case "split":
      await seed(s.pool);
      await siblingTenant.sql(s.sibling, "sibling", "CREATE TABLE pulse(n bigserial,pid integer)");
      await withPulse(() => move("split", s.pool, s.single, true));
      await t.sql(await t.routed("moving"), "moving", "INSERT INTO parent(label) VALUES ('post-switch')");
      break;
    case "rollback":
      await f.database(s.reverse);
      const members = await t.loginMembers(s.pool);
      const retained = retainedSlotLogins(s.pool.db, s.pool.owner, members);
      const allowed = [
        s.reverse.owner,
        reader(s.reverse),
        ops(s.reverse),
        s.reverse.owner + "_drain",
        ...members,
      ].map((role) => ({ database: s.reverse.db, role }));
      // The read-only login still verifies the historical contents on the retained slot.
      allowed.push({ database: s.pool.db, role: reader(s.pool) });
      const rollback = buildPgHbaRules(allowed, retained);
      await f.hba("shared", rollback.rules);
      for (const probe of rollback.refusalProbes) {
        for (let i = 0; (await t.fenceDenied({ ...s.pool, db: probe.database }, probe.role)) !== "hba"; i++) {
          if (i === 60) throw Error("Retained slot accessible to " + probe.role);
          await sleep(1000);
        }
      }
      await f.fence(s.pool, -1, members);
      for (let i = 0; ; i++) {
        try {
          if ((await t.sql(s.reverse, s.reverse.owner, "SELECT 1")) === "1") break;
        } catch {
          /* Wait for role reconciliation. */
        }
        if (i === 90) throw Error("Fresh rollback slot inaccessible");
        await sleep(1000);
      }
      await withPulse(() => move("rollback", s.single, s.reverse));
      if (
        (await t.sql(
          await t.routed("moving"),
          "moving",
          "SELECT count(*) FROM parent WHERE label='post-switch'",
        )) !== "1" ||
        (await t.sql(s.pool, reader(s.pool), "SELECT count(*) FROM parent WHERE label='post-switch'")) !== "0"
      )
        throw Error("Rollback marker mismatch");
      console.log("Rollback marker 1, retained slot 0");
      break;
    case "merge":
      await f.cluster("merge-source", 17, [s.mergeFrom]);
      await f.database(s.mergeFrom);
      await f.addMergeRoles(s.mergeTo);
      await f.database(s.mergeTo);
      await seed(s.mergeFrom);
      await withPulse(() => move("merge", s.mergeFrom, s.mergeTo));
      await t.sql(await t.routed("merging"), "merging", "INSERT INTO parent(label) VALUES ('merged-write')");
      break;
    case "broken-seal": {
      const a = await t.seal(s.mergeFrom);
      if ((await t.fenceDenied(s.mergeFrom, ops(s.mergeFrom))) !== "fenced")
        throw Error("Secondary writer is accessible");
      // An existing platform DBA session can change the disposable source while the tenant fence stays closed.
      await f.kube(
        "exec",
        "merge-source-1",
        "-c",
        "postgres",
        "--",
        "psql",
        "-Xqw",
        "-v",
        "ON_ERROR_STOP=1",
        "-U",
        "postgres",
        "-d",
        s.mergeFrom.db,
        "-c",
        "SET ROLE merging; UPDATE parent SET label='broken' WHERE id=2",
      );
      await expectFailure(async () => verifySeal(a, await t.seal(s.mergeFrom)), "Source changed");
      console.log("Broken source seal refused");
      break;
    }
    case "measure": {
      const metrics = () => f.kube("top", "pods", "-A", "--containers");
      const baseline = await metrics();
      const started = new Date().toISOString();
      await siblingTenant.withClient("sibling", async (c) => {
        await c.exec(
          ...siblingTenant.connection(s.sibling, "sibling"),
          "sh",
          "-ec",
          'umask 077; echo "SELECT sum(g) FROM generate_series(1,200000) g;" > load.sql; PGAPPNAME=measure-load pgbench -n -c 1 -T 75 -f load.sql </dev/null >/dev/null 2>&1 &',
        );
        // Metrics-server integrates CPU over a window. Allow two full scrape periods.
        await sleep(35000);
        const active = await siblingTenant.sql(
          s.sibling,
          "sibling",
          "SELECT count(*) FROM pg_stat_activity WHERE application_name='measure-load' AND datname=current_database()",
          c,
        );
        if (active !== "1") throw Error("Benchmark session missing during usage sample");
        const requests = await f.kube(
          "get",
          "pods",
          "-A",
          "-o",
          "custom-columns=NS:.metadata.namespace,POD:.metadata.name,NODE:.spec.nodeName,CPU:.spec.containers[*].resources.requests.cpu,MEM:.spec.containers[*].resources.requests.memory,INITCPU:.spec.initContainers[*].resources.requests.cpu,INITMEM:.spec.initContainers[*].resources.requests.memory",
        );
        await record("metrics", {
          baseline,
          started,
          sampled: new Date().toISOString(),
          active,
          requests,
          loaded: await metrics(),
          nodeUsage: await f.kube("top", "nodes"),
          footprint: await footprint(),
        });
      }, [s.sibling]);
      break;
    }
    default:
      throw Error(
        "Expected init, setup-alpine, alpine, setup-gis, gis, setup-pool, split, rollback, merge, broken-seal or measure",
      );
  }
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href)
  exclusive(() => runMoveLab(process.argv.slice(2))).catch(fail);
