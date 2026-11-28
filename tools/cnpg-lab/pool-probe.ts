import { randomBytes } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { atomic, dir, exclusive, fail, pins, preflight, run } from "./common.js";
import { explicitTarget, readGuard } from "./guard.js";
import { imageRef, tenants } from "./render.js";

async function main() {
  const [action, ...args] = process.argv.slice(2);
  const target = explicitTarget(args);
  async function kube(...cmd: string[]) {
    await readGuard(target);
    return run("kubectl", [...target, "-n", "lab-pool", ...cmd]);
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
  const pod = "pool-login-client";
  const manifest = join(dir, pod + ".json");
  await atomic(
    manifest,
    JSON.stringify({
      apiVersion: "v1",
      kind: "Pod",
      metadata: { name: pod, namespace: "lab-pool" },
      spec: {
        restartPolicy: "Never",
        automountServiceAccountToken: false,
        volumes: tenants.map((t) => ({
          name: t,
          secret: { secretName: "role-" + t, defaultMode: 0o600, items: [{ key: "pgpass", path: "pgpass" }] },
        })),
        containers: [
          {
            name: "client",
            image: imageRef(await pins(), "docker.io/library/postgres", "17-alpine"),
            command: ["sleep", "900"],
            securityContext: {
              allowPrivilegeEscalation: false,
              readOnlyRootFilesystem: true,
              capabilities: { drop: ["ALL"] },
            },
            volumeMounts: tenants.map((t) => ({ name: t, mountPath: "/auth/" + t, readOnly: true })),
          },
        ],
      },
    }),
  );
  await preflight();
  await kube("create", "-f", manifest);
  try {
    await kube("wait", "--for=condition=Ready", "pod/" + pod, "--timeout=180s");
    for (const t of tenants) {
      const passfile = "/auth/" + t + "/pgpass";
      if ((await kube("exec", pod, "--", "stat", "-Lc", "%a", passfile)) !== "600")
        throw new Error("Unexpected password file permissions");
      for (const db of tenants) {
        // The client captures libpq errors and emits only a classified result.
        const result = await kube(
          "exec",
          pod,
          "--",
          "env",
          "PGPASSFILE=" + passfile,
          "PGCONNECT_TIMEOUT=5",
          "PGSSLMODE=require",
          "LC_ALL=C",
          "sh",
          "-c",
          [
            'if msg=$(psql -XAtw -h "$1" -U "$2" -d "$3" -c "SELECT current_user, current_database()" 2>&1); then',
            '  test "$msg" = "$2|$3" && echo connected',
            'else case "$msg" in *"pg_hba.conf rejects connection"* ) echo hba-reject ;; *) exit 1 ;; esac; fi',
          ].join("\n"),
          "login",
          host,
          "role_" + t,
          "db_" + db,
        );
        if (result !== (t === db ? "connected" : "hba-reject")) throw new Error("Unexpected login outcome");
        console.log("role_" + t, "db_" + db, result);
      }
    }
  } finally {
    await kube("delete", "pod", pod, "--wait=true");
  }
}
exclusive(main).catch(fail);
