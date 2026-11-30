import { buildPgHbaRules, renderTenantJob } from "@sentropic/sentbase-cloudnative/tenant";
import { randomBytes } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { atomic, dir, exclusive, fail, pins, preflight } from "./common.js";
import { explicitTarget, runLabKubectl } from "./guard.js";
import { imageRef, tenants } from "./render.js";

async function main() {
  const [action, ...args] = process.argv.slice(2);
  const target = explicitTarget(args);
  async function kube(...cmd: string[]) {
    return runLabKubectl(target, ["-n", "lab-pool", ...cmd]);
  }
  if (action === "credentials") {
    for (const t of tenants) {
      const scratch = await mkdtemp(join(dir, "credential-"));
      try {
        const role = "role_" + t;
        const password = randomBytes(32).toString("hex");
        const files = { username: role, password, pgpass: "*:*:*:" + role + ":" + password + "\n" };
        for (const [key, value] of Object.entries(files))
          await writeFile(join(scratch, key), value, { mode: 0o600, flag: "wx" });
        console.log(
          await kube(
            "create",
            "secret",
            "generic",
            "role-" + t,
            "--type=kubernetes.io/basic-auth",
            ...Object.keys(files).map((key) => "--from-file=" + key + "=" + join(scratch, key)),
          ),
        );
      } finally {
        await rm(scratch, { recursive: true, force: true });
      }
    }
    return;
  }
  if (action !== "probe") throw new Error("Expected credentials or probe");
  const host = await kube("get", "service", "pool-rw", "-o", "jsonpath={.spec.clusterIP}");
  const image = imageRef(await pins(), "docker.io/library/postgres", "17-alpine");
  const allowed = tenants.map((t) => ({ database: "db_" + t, role: "role_" + t }));
  const { refusalProbes } = buildPgHbaRules(allowed);
  for (const { role, database } of allowed) {
    const name = "pool-login-" + role.replaceAll("_", "-");
    const denied = refusalProbes.filter((p) => p.role === role).map((p) => p.database);
    const job = renderTenantJob({
      name,
      namespace: "lab-pool",
      image,
      secretName: role.replaceAll("_", "-"),
      command: [
        "sh",
        "-ec",
        [
          'export PGHOST="$1" PGUSER="$2" PGSSLMODE=require PGCONNECT_TIMEOUT=5 LC_ALL=C',
          'test "$(stat -c %u:%a "$PGPASSFILE")" = "$(id -u):600"',
          'test "$(psql -XAtw -d "$3" -c "SELECT current_user,current_database()")" = "$2|$3"; shift 3',
          'for db do if msg=$(psql -XAtw -d "$db" -c "SELECT 1" 2>&1); then exit 1; fi',
          'case "$msg" in *"pg_hba.conf rejects connection"*) ;; *) exit 1 ;; esac; done',
        ].join("\n"),
        "login-probe",
        host,
        role,
        database,
        ...denied,
      ],
    });
    const manifest = join(dir, name + ".json");
    await atomic(manifest, JSON.stringify(job));
    await preflight();
    await kube("create", "-f", manifest);
    try {
      await kube("wait", "--for=condition=complete", "job/" + name, "--timeout=180s");
      console.log(role, "connected to", database, "and refused on", denied);
    } finally {
      await kube("delete", "job", name, "--cascade=foreground", "--wait=true");
    }
  }
}
exclusive(main).catch(fail);
