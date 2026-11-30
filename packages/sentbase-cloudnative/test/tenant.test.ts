import { expect, it } from "vitest";
import {
  buildPgHbaRules,
  filterToc,
  planDump,
  planRestore,
  renderTenantCronJob,
  validatePgHbaRule,
  verifyPostcheck,
  verifySeal,
  type Seal,
} from "@sentropic/sentbase-cloudnative/tenant";

const contentDigest = "a".repeat(64);
const seal: Seal = {
  lsn: "A/FFFFFFFE",
  commits: "9",
  tuples: "15/2/0",
  reset: null,
  limit: 0,
  writers: 0,
  prepared: 0,
  maxPrepared: "0",
  ddl: "d".repeat(64),
  sequences: "e".repeat(64),
};
const connection = {
  database: "geo",
  role: "geo_ro",
  host: "geo-rw.geo-preprod.svc",
  passfile: "/mounted/db/pgpass",
  password: "CREDENTIAL_CANARY",
};
const dataEntries = [
  "8; 3079 3 EXTENSION - hstore",
  "9; 1259 29 TABLE public extension_events app",
  "97; 0 0 ACL public TABLE extension_events app",
  "98; 0 0 COMMENT public TABLE extension_events app",
];
const toc = [
  "; Selected TOC Entries:",
  "6; 3079 12 EXTENSION - postgis",
  "88; 0 0 COMMENT - EXTENSION postgis",
  "22; 0 2 TABLE DATA public spatial_ref_sys postgres",
  "23; 0 2 ACL public TABLE spatial_ref_sys postgres",
  "24; 0 2 ACL - EXTENSION postgis postgres",
  ...dataEntries,
].join("\n");
const evidence = {
  targetSchemaToc: "; Selected TOC Entries:\n6; 3079 12 EXTENSION - postgis",
  targetSuperuser: false,
  toc,
  precreatedExtensions: ["postgis"],
  expectedDigest: "b".repeat(64),
  observedDigest: "b".repeat(64),
  spatialCatalog: { sourceHash: contentDigest, targetHash: contentDigest },
};

it("filters pre-created extension definitions, data and ACLs while retaining tenant objects", () => {
  expect(filterToc(toc, ["postgis"])).toBe(["; Selected TOC Entries:", ...dataEntries].join("\n"));
  expect(() => filterToc("; header only", [])).toThrow(/empty/);
  expect(() => filterToc(toc + "\nmalformed", [])).toThrow(/Malformed/);
});
it("accepts a sealed source across sibling WAL and read-only transaction activity", () => {
  expect(() => verifySeal(seal, { ...seal, lsn: "B/1", commits: "12" })).not.toThrow();
  expect(() => verifyPostcheck(contentDigest, contentDigest)).not.toThrow();
});
it.each([
  { writers: 1 },
  { limit: -1 },
  { prepared: 2 },
  { maxPrepared: "1" },
  { tuples: "16/2/0" },
  { sequences: "b".repeat(64) },
  { ddl: "b".repeat(64) },
  { ddl: "" },
  { reset: "changed" },
  { lsn: "Z/12" },
  { lsn: "9/0" },
  { commits: "8" },
])("refuses a changed, ambiguous or open seal %j", (change) =>
  expect(() => verifySeal(seal, { ...seal, ...change })).toThrow(),
);
it("rejects incomplete and mismatched post-check observations", () => {
  expect(() => verifyPostcheck("", "")).toThrow();
  expect(() => verifyPostcheck(contentDigest, "c".repeat(64))).toThrow();
});
it("generates ordered TLS allows and role-specific rejects, including the retained-slot rejection", () => {
  expect(buildPgHbaRules([{ database: "moving_return", role: "moving" }]).rules).toEqual([
    "hostssl moving_return moving all scram-sha-256",
    "host all moving all reject",
    "host all all all reject",
  ]);
  expect(validatePgHbaRule("host moving moving all reject")).toBe("host moving moving all reject");
  expect(validatePgHbaRule("hostssl geo geo_ro 10.0.0.0/24 scram-sha-256")).toContain("/24");
  expect(validatePgHbaRule("hostssl geo geo_ro 2001:db8::/64 scram-sha-256")).toContain("/64");
});
it.each([
  "host moving moving all all reject",
  "host all moving reject",
  "host moving moving all",
  "hostname geo app all reject",
  "hostssl all app all scram-sha-256",
  "hostssl replication app all scram-sha-256",
  "hostssl geo all all scram-sha-256",
  "hostssl geo app all trust",
  "host geo app all scram-sha-256",
  "host geo app invalid reject",
  "host geo app 192.0.2.0/33 reject",
  "host geo app ::1/129 reject",
  "host geo +admin all reject",
  "host geo app all reject\nhost all all all trust",
])("rejects malformed or unsupported pg_hba rule %s", (line) =>
  expect(() => validatePgHbaRule(line)).toThrow(),
);
it("validates generated HBA fields before handing them to PostgreSQL", () => {
  expect(() => buildPgHbaRules([{ database: "moving all", role: "moving" }])).toThrow();
  expect(() => buildPgHbaRules([{ database: "moving", role: "moving\nother" }])).toThrow();
});
it("plans native commands with a mounted password file and a scrubbed environment", () => {
  const archive = "/work/db.dump",
    list = "/work/list";
  const { dump, list: inspect } = planDump(connection, archive, seal);
  const { filteredToc, restore, analyze } = planRestore(
    { ...connection, role: "geo_owner" },
    archive,
    list,
    evidence,
  );
  expect(filteredToc).toBe(filterToc(toc, ["postgis"]));
  expect(dump).toMatchObject({ executable: "pg_dump", argv: ["-w", "-Fc", "-f", archive] });
  expect(inspect).toEqual({ executable: "pg_restore", argv: ["-l", archive], env: { LC_ALL: "C" } });
  expect(restore.argv).toEqual(["-w", "--exit-on-error", "--no-owner", "-L", list, "-d", "geo", archive]);
  expect(analyze).toMatchObject({ executable: "vacuumdb", argv: ["-w", "--analyze-only"] });
  for (const cmd of [dump, inspect, restore, analyze]) {
    expect(JSON.stringify(cmd)).not.toContain(connection.password);
    expect(cmd.argv.join(" ")).not.toMatch(/pgpass|PGPASSWORD|postgres:\/\//i);
    expect(cmd.env).not.toHaveProperty("PGPASSWORD");
  }
  expect(dump.env.PGPASSFILE).toBe(connection.passfile);
  expect(restore.env.PGUSER).toBe("geo_owner");
});
it("refuses connection strings, unsafe paths, incomplete fences and unverified spatial exclusions", () => {
  const dsn = "postgresql://user:CREDENTIAL_CANARY@server/db";
  for (const field of ["database", "role", "host", "passfile"])
    expect(() => planDump({ ...connection, [field]: dsn }, "/work/dump", seal)).toThrow();
  expect(() => planDump(connection, "-f", seal)).toThrow();
  expect(() => planDump(connection, "/work/dump", { ...seal, writers: 1 })).toThrow();
  expect(() => planDump(connection, "/work/dump", seal, { sourceHash: "a", targetHash: "b" })).toThrow();
  expect(
    planDump(connection, "/work/dump", seal, { sourceHash: contentDigest, targetHash: contentDigest }).dump
      .argv,
  ).toContain("--exclude-table-data=public.spatial_ref_sys");
});
it.each([
  { targetSchemaToc: "9; 1259 29 TABLE public previous_copy app" },
  { targetSchemaToc: "" },
  { targetSchemaToc: "6; 3079 12 EXTENSION - unexpected" },
  { targetSuperuser: true },
  { spatialCatalog: undefined },
  { spatialCatalog: { sourceHash: contentDigest, targetHash: "b".repeat(64) } },
  { observedDigest: contentDigest },
  { expectedDigest: "", observedDigest: "" },
])("refuses an unsafe restore %j", (change) =>
  expect(() => planRestore(connection, "/work/dump", "/work/list", { ...evidence, ...change })).toThrow(),
);
it.each(["checkBackupFreshness", "dump"] as const)(
  "renders a digest-pinned %s CronJob with non-root 0600 credential staging",
  (task) => {
    const cron = renderTenantCronJob({
      name: "geo-" + task.toLowerCase(),
      namespace: "geo-preprod",
      image: "ghcr.io/cloudnative-pg/postgresql@sha256:" + "a".repeat(64),
      secretName: "app-geo-ro",
      task,
      schedule: "15 */6 * * *",
      command: ["pg_isready", "-h", "geo-rw"],
    });
    expect(cron).toMatchObject({
      apiVersion: "batch/v1",
      kind: "CronJob",
      metadata: { name: "geo-" + task.toLowerCase(), namespace: "geo-preprod", labels: { "sentbase.io/task": task } },
      spec: {
        schedule: "15 */6 * * *",
        timeZone: "Etc/UTC",
        concurrencyPolicy: "Forbid",
      },
    });
    const pod = cron.spec.jobTemplate.spec.template.spec;
    expect(pod.containers[0]!.securityContext).toMatchObject({ runAsNonRoot: true, runAsUser: 65532 });
    expect(pod.initContainers[0]!.securityContext).toEqual(pod.containers[0]!.securityContext);
    expect(pod.volumes.find((v) => v.name === "pgpass")?.emptyDir).toEqual({ medium: "Memory", sizeLimit: "1Mi" });
  },
);
it("labels job pods so scoped egress can select move/dump pods", () => {
  const base = {
    name: "geo-dump",
    namespace: "geo-preprod",
    image: "ghcr.io/cloudnative-pg/postgresql@sha256:" + "a".repeat(64),
    secretName: "app-geo-ro",
    task: "dump" as const,
    schedule: "0 */4 * * *",
    command: ["pg_dump"] as const,
  };
  const cron = renderTenantCronJob({ ...base, labels: { "sentbase.io/task": "geo-dump" } });
  expect(cron.metadata.labels).toMatchObject({ "sentbase.io/task": "dump" });
  expect(cron.spec.jobTemplate.spec.template.metadata.labels).toEqual({ "sentbase.io/task": "geo-dump" });
  expect(() => renderTenantCronJob({ ...base, labels: { "bad key!": "v" } })).toThrow(/label/);
  expect(() => renderTenantCronJob({ ...base, labels: { "sentbase.io/task": "has space" } })).toThrow(/label/);
});
it("refuses six-field or malformed CronJob schedules, overlong names and credential argv", () => {
  const base = {
    name: "geo-freshness",
    namespace: "geo-preprod",
    image: "ghcr.io/cloudnative-pg/postgresql@sha256:" + "a".repeat(64),
    secretName: "app-geo-ro",
    task: "checkBackupFreshness" as const,
    schedule: "0 */4 * * *",
    command: ["pg_isready"] as const,
  };
  expect(() => renderTenantCronJob({ ...base, schedule: "0 0 * * * *" })).toThrow(/five-field/);
  expect(() => renderTenantCronJob({ ...base, name: "a".repeat(53) })).toThrow(/five-field/);
  expect(() => renderTenantCronJob({ ...base, command: ["psql", "postgresql://user:pass@host/db"] })).toThrow();
});
