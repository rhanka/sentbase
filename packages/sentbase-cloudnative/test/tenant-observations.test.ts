import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { createHash } from "node:crypto";
import { access, mkdir, readFile, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import {
  buildPgHbaRules,
  catalogSql,
  catalogSqlFor,
  extensionAclSql,
  filterToc,
  observeContent,
  observeSeal,
  renderTenantJob,
  retainedSlotLogins,
  stagedPassfile,
  tableHashSql,
  tenantWork,
  withArchiveDirectory,
  type SnapshotReader,
} from "@sentropic/sentbase-cloudnative/tenant";

const sha = (s: string) => createHash("sha256").update(s).digest("hex");
function sample(ddl = "definition", sequence = "5|f", data = "rows"): SnapshotReader {
  return {
    read: vi.fn(async (sql) => {
      if (sql.includes("json_build_object('lsn'"))
        return JSON.stringify({ tuples: "2/0/0", limit: 0, writers: 0 });
      if (sql.startsWith("SELECT last_value")) return sequence;
      return JSON.stringify(["user schema", sql.includes("WHERE relkind IN ('S')") ? "serial" : 'new"table']);
    }),
    hashRows: vi.fn(async (sql) => sha(sql === catalogSql ? ddl : data)),
  };
}
it("discovers arbitrary tables and sequences and compares row, catalog and sequence changes independently", async () => {
  const reader = sample();
  const content = await observeContent(reader);
  expect(content).toMatchObject({ ddl: sha("definition"), content: expect.stringMatching(/^[a-f0-9]{64}$/) });
  expect(reader.read).toHaveBeenCalledWith('SELECT last_value,is_called FROM "user schema"."serial"');
  expect(reader.hashRows).toHaveBeenCalledWith(tableHashSql("user schema", 'new"table'));
  expect(tableHashSql("user schema", 'new"table')).toContain('ONLY "user schema"."new""table"');
  expect(tableHashSql("s", "t")).toMatch(/sha256[\s\S]*ORDER BY h COLLATE "C"/);
  expect(tableHashSql("s", "t")).toContain("ROW(t.*)::text");
  expect(tableHashSql("s", "t")).not.toContain("to_jsonb");
  expect(catalogSql).toMatch(/pg_get_indexdef[\s\S]*pg_get_constraintdef[\s\S]*pg_get_triggerdef/);
  for (const other of [sample("ALTER"), sample(undefined, "5|t"), sample(undefined, undefined, "other")])
    expect((await observeContent(other)).content).not.toBe(content.content);
  expect((await observeContent(sample(undefined, "5|t"))).sequences).not.toBe(content.sequences);
  await expect(observeContent(sample(undefined, ""))).rejects.toThrow(/sequence/);
});
it("maps each endpoint's owner, reader, ops, ACL grants and policy roles to stable catalog identities", () => {
  for (const owner of ["legacy_login", "app_geo_0123"]) {
    const query = catalogSqlFor(owner);
    expect(query).toContain("'" + owner + "'::text");
    for (const token of ["$owner", "$ro", "$ops", "$public", "grantor.logical", "grantee.logical", "priv.is_grantable", "ANY(p.roles)"])
      expect(query).toContain(token);
    for (const acl of ["n.nspacl", "r.relacl", "a.attacl", "p.proacl"]) expect(query).toContain("aclexplode(coalesce(" + acl);
  }
  expect(() => catalogSqlFor("bad'role")).toThrow();
});
it("samples only user-table tuple counters and checks every actual login member, including an unlimited secondary", async () => {
  const reader = sample();
  const seal = await observeSeal("owner_x", reader);
  expect(seal).not.toHaveProperty("content");
  expect(reader.hashRows).toHaveBeenCalledTimes(1);
  expect(reader.hashRows).toHaveBeenCalledWith(catalogSqlFor("owner_x"));
  expect(reader.read).not.toHaveBeenCalledWith(expect.stringContaining("WHERE relkind IN ('r','m')"));
  const sql = vi.mocked(reader.read).mock.calls[0]![0];
  expect(sql).toMatch(
    /pg_stat_clear_snapshot\(\)[\s\S]*sum\(n_tup_ins\)[\s\S]*sum\(n_tup_upd\)[\s\S]*sum\(n_tup_del\)[\s\S]*pg_stat_user_tables/,
  );
  expect(sql).not.toMatch(/tup_(inserted|updated|deleted)/);
  expect(sql).toContain("pg_has_role(r.oid,'owner_x','MEMBER')");
  expect(sql).toContain("rolcanlogin");
  expect(sql).toContain("rolconnlimit <> 0");
  expect(sql).toContain("JOIN writers w ON w.oid=a.usesysid");
});
it("produces a reachable denied probe for every HBA set, including every retained writer", () => {
  const owner = "tenant_one_rw",
    members = [owner, owner + "_ops", "another_writer"];
  const paired = members.map((role) => ({ role, database: "db_new_slot" }));
  const retained = retainedSlotLogins("db_old_slot", owner, members);
  expect(retainedSlotLogins("db_old_slot", owner, members.slice(1))).toEqual(retained);
  for (const { rules, refusalProbes } of [
    buildPgHbaRules(paired),
    buildPgHbaRules(paired, retained),
    buildPgHbaRules([], retained),
    buildPgHbaRules([
      ...paired,
      { role: owner, database: "db_two" },
      { role: "sibling", database: "db_three" },
    ]),
  ]) {
    expect(refusalProbes.length).toBeGreaterThan(0);
    for (const { role, database } of refusalProbes) {
      const first = rules
        .map((r) => r.split(" "))
        .find(([, db, r]) => r === role && (db === database || db === "all"));
      expect(first?.[4]).toBe("reject");
    }
    expect(rules.at(-1)).toBe("host all all all reject");
    for (const role of new Set(rules.slice(0,-1).map((r) => r.split(" ")[2])))
      expect(refusalProbes.some((p) => p.role === role)).toBe(true);
  }
  expect(buildPgHbaRules(paired, retained).refusalProbes).toEqual(retained);
  expect(() => buildPgHbaRules([])).toThrow();
  expect(() => buildPgHbaRules(paired, paired)).toThrow();
});
it("places the passfile on a small tmpfs and uses sized disk storage for archives", () => {
  const input = {
    name: "dump",
    namespace: "tenant",
    secretName: "dump-reader",
    image: "registry.test/client@sha256:" + "a".repeat(64),
    command: ["pg_dump", "-w"] as const,
  };
  const pod = renderTenantJob(input).spec.template.spec;
  expect(pod.securityContext).toMatchObject({ runAsNonRoot: true, runAsUser: 65532, fsGroup: 65532 });
  expect(pod.volumes.filter((v) => v.secret).map((v) => v.secret)).toEqual([
    { secretName: "dump-reader", defaultMode: 0o440, items: [{ key: "pgpass", path: "pgpass" }] },
  ]);
  expect(pod.volumes).toContainEqual({ name: "pgpass", emptyDir: { medium: "Memory", sizeLimit: "1Mi" } });
  expect(pod.volumes).toContainEqual({ name: "work", emptyDir: { sizeLimit: "16Gi" } });
  expect(renderTenantJob({ ...input, workSize: "32Gi" }).spec.template.spec.volumes)
    .toContainEqual({ name: "work", emptyDir: { sizeLimit: "32Gi" } });
  const stage = pod.initContainers[0]!,
    run = pod.containers[0]!;
  expect(stage.command.join(" ")).toMatch(/chmod 0700.*cp \/source\/pgpass.*chmod 0600/);
  expect(run.volumeMounts).toEqual([{ name: "work", mountPath: "/work" }, { name: "pgpass", mountPath: "/run/pgpass" }]);
  expect(run.resources.limits).toEqual({ cpu: "250m", memory: "256Mi" });
  expect(stage.resources).toEqual(run.resources);
  expect(run.env).toContainEqual({ name: "PGPASSFILE", value: stagedPassfile });
  expect(run.workingDir).toBe(tenantWork);
  expect(run.command.join(" ")).toContain("trap 'rm -rf /work/private /run/pgpass/pgpass' EXIT");
  expect(run.command.slice(-2)).toEqual(input.command);
  const native = renderTenantJob({
    ...input,
    command: {
      executable: "pg_dump",
      argv: ["-w", "-Fc"],
      env: {
        PGHOST: "source",
        PGDATABASE: "app",
        PGUSER: "reader",
        PGPASSFILE: "/old/host/path",
        PGPASSWORD: "credential-canary",
      },
    },
  });
  expect(native.spec.template.spec.containers[0]!.env).toContainEqual({ name: "PGHOST", value: "source" });
  expect(JSON.stringify(native)).not.toMatch(/credential-canary|old\/host\/path/);
  expect(() => renderTenantJob({ ...input, image: "client:latest" })).toThrow();
  for (const value of ["postgres://u:CANARY@host/db", "postgresql://host/db", "PGPASSWORD=CANARY", "host=db password = CANARY", "--password=CANARY"]) {
    for (const command of [["client", value] as const, { executable: "pg_dump" as const, argv: [value], env: {} }])
      expect(() => renderTenantJob({ ...input, command })).toThrowError(/^Credential-bearing job argument refused$/);
  }
});
it.each([true, false])("removes the private artifact directory after success=%s", async (success) => {
  let path = "";
  const operation = withArchiveDirectory(tmpdir(), async (work) => {
    path = work;
    expect((await stat(work)).mode & 0o777).toBe(0o700);
    await writeFile(join(work, "db.dump"), "synthetic fixture");
    if (!success) throw Error("restore interrupted");
    return "done";
  });
  if (success) await expect(operation).resolves.toBe("done");
  else await expect(operation).rejects.toThrow("restore interrupted");
  await expect(access(path)).rejects.toMatchObject({ code: "ENOENT" });
});
it("removes ACLs for inventoried extension members and keeps tenant names and uninstalled extensions", () => {
  const acl = "12; 0 0 ACL geo FUNCTION distance(point) postgres";
  const user = "13; 0 0 ACL geo FUNCTION distance2(point) tenant";
  const members = [{ extension: "geo_tools", aclObject: "geo FUNCTION distance(point)" }];
  expect(filterToc(acl + "\n" + user, ["geo_tools"], members)).toBe(user);
  expect(filterToc(acl, ["postgis"], members)).toBe(acl);
  expect(extensionAclSql).toContain("pg_get_function_identity_arguments(p.oid)");
  expect(extensionAclSql).toContain("WHEN 'a' THEN 'AGGREGATE '");
  for (const description of ["FUNCTION st_area(geom geometry)", "AGGREGATE st_union(geometry)"]) {
    const member = { extension: "postgis", aclObject: "public " + description };
    expect(filterToc("14; 0 0 ACL " + member.aclObject + " postgres\n" + user, ["postgis"], [member])).toBe(user);
  }
});

it.each([0, 7])("stages a private copy and cleans it after the payload exits with %i", async (status) => {
  await withArchiveDirectory(tmpdir(), async (root) => {
    const projected = join(root, "source"),
      passDir = join(root, "pgpass"),
      work = join(root, "work"),
      privateDir = join(work, "private");
    await mkdir(projected);
    await mkdir(passDir);
    await mkdir(work, { mode: 0o2770 });
    await writeFile(join(projected, "pgpass"), "synthetic", { mode: 0o440 });
    const spec = renderTenantJob({
      name: "unit",
      namespace: "test",
      image: "client@sha256:" + "a".repeat(64),
      secretName: "reader",
      command: ["sh", "-ec", "exit " + status],
    }).spec.template.spec;
    // Run the emitted commands against temporary local mounts. Kubelet projection and fsGroup are live concerns.
    const local = (arg: string) =>
      arg.replaceAll("/work/private", privateDir).replaceAll("/run/pgpass", passDir).replaceAll("/source/pgpass", join(projected, "pgpass"));
    const shell = promisify(execFile);
    const [stage, ...args] = spec.initContainers[0]!.command.map(local);
    await shell(stage!, args);
    const passfile = join(passDir, "pgpass");
    expect((await stat(privateDir)).mode & 0o7777).toBe(0o700);
    expect((await stat(passfile)).mode & 0o777).toBe(0o600);
    expect(await readFile(passfile, "utf8")).toBe("synthetic");
    const [client, ...payload] = spec.containers[0]!.command.map(local);
    const result = shell(client!, payload, { cwd: privateDir });
    if (status === 0) await result;
    else await expect(result).rejects.toMatchObject({ code: status });
    await expect(access(privateDir)).rejects.toMatchObject({ code: "ENOENT" });
    await expect(access(passfile)).rejects.toMatchObject({ code: "ENOENT" });
    expect(await readFile(join(projected, "pgpass"), "utf8")).toBe("synthetic");
  });
});
