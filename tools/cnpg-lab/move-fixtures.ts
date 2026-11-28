// Platform and legacy DBA fixtures, separate from tenant-side move.ts.
import { randomBytes } from "node:crypto";
import { join } from "node:path";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { atomic, context, dir, disk, pins, preflight, run } from "./common.js";
import { imageRef } from "./render.js";
import { labKube, namespace, ops, reader, type Endpoint } from "./move.js";

const node = context + "-agent-0";
const cnpg = "postgresql.cnpg.io/v1";
const rolesFor = (owner: string) => [owner, owner + "_ops", owner + "_ro"];
const accounts = [...["atlas", "carto", "moving", "merging"].flatMap(rolesFor), "sibling", "legacy_admin"];
const secret = (role: string) => role.replaceAll("_", "-");
const meta = (name: string) => ({ name, namespace });
export function fixtures(args: string[]) {
  const kube = labKube(args);
  async function apply(obj: object, workload = false) {
    const path = join(dir, "move-object.json");
    await atomic(path, JSON.stringify(obj));
    if (workload) await preflight();
    await kube("apply", "--server-side", "-f", path);
  }
  async function init() {
    await kube("create", "namespace", namespace);
    for (const role of accounts) {
      const tmp = await mkdtemp(join(dir, "move-credential-"));
      try {
        const password = randomBytes(32).toString("hex");
        const files = { username: role, password, pgpass: "*:*:*:" + role + ":" + password + "\n" };
        for (const [key, value] of Object.entries(files))
          await writeFile(join(tmp, key), value, { mode: 0o600, flag: "wx" });
        await kube(
          "create",
          "secret",
          "generic",
          secret(role),
          "--type=kubernetes.io/basic-auth",
          ...Object.keys(files).map((k) => "--from-file=" + k + "=" + join(tmp, k)),
        );
      } finally {
        await rm(tmp, { recursive: true, force: true });
      }
    }
  }
  function mounts(roles: string[], key: string) {
    return {
      volumes: roles.map((role) => ({
        name: secret(role),
        secret: { secretName: secret(role), defaultMode: 0o600, items: [{ key, path: key }] },
      })),
      volumeMounts: roles.map((role) => ({ name: secret(role), mountPath: "/auth/" + role, readOnly: true })),
    };
  }
  async function client(major: number) {
    const pod = "move-client-" + major;
    const { volumes, volumeMounts } = mounts(
      accounts.filter((r) => r !== "legacy_admin"),
      "pgpass",
    );
    const image =
      major === 16
        ? imageRef(await pins(), "docker.io/library/postgres", "16-alpine")
        : imageRef(await pins(), "ghcr.io/cloudnative-pg/postgresql", "17-standard-bookworm");
    await apply(
      {
        apiVersion: "v1",
        kind: "Pod",
        metadata: meta(pod),
        spec: {
          nodeName: node,
          automountServiceAccountToken: false,
          volumes: [...volumes, { name: "work", emptyDir: { sizeLimit: "128Mi" } }],
          containers: [
            {
              name: "client",
              image,
              command: ["sleep", "infinity"],
              volumeMounts: [...volumeMounts, { name: "work", mountPath: "/work" }],
              securityContext: {
                runAsUser: 0,
                allowPrivilegeEscalation: false,
                readOnlyRootFilesystem: true,
                capabilities: { drop: ["ALL"] },
              },
            },
          ],
        },
      },
      true,
    );
    await kube("wait", "--for=condition=Ready", "pod/" + pod, "--timeout=240s");
    await kube(
      "exec",
      pod,
      "--",
      "sh",
      "-ec",
      'for f in /auth/*/pgpass; do test -f "$f" && test "$(stat -Lc %a:%u "$f")" = "600:$(id -u)"; done',
    );
  }
  async function legacy(e: Endpoint) {
    const image = imageRef(
      await pins(),
      e.spatial ? "docker.io/postgis/postgis" : "docker.io/library/postgres",
      e.spatial ? "16-3.4" : "16-alpine",
    );
    const { volumes, volumeMounts } = mounts([...rolesFor(e.owner), "legacy_admin"], "password");
    const labels = { app: e.host };
    await apply({
      apiVersion: "v1",
      kind: "Service",
      metadata: meta(e.host),
      spec: { selector: labels, ports: [{ port: 5432 }] },
    });
    await apply(
      {
        apiVersion: "v1",
        kind: "Pod",
        metadata: { ...meta(e.host), labels },
        spec: {
          nodeName: node,
          automountServiceAccountToken: false,
          volumes: [...volumes, { name: "data", emptyDir: {} }],
          containers: [
            {
              name: "postgres",
              image,
              env: [{ name: "POSTGRES_PASSWORD_FILE", value: "/auth/legacy_admin/password" }],
              readinessProbe: {
                exec: { command: ["pg_isready", "-h", "127.0.0.1", "-U", "postgres"] },
                periodSeconds: 2,
              },
              volumeMounts: [...volumeMounts, { name: "data", mountPath: "/var/lib/postgresql/data" }],
            },
          ],
        },
      },
      true,
    );
    await kube("wait", "--for=condition=Ready", "pod/" + e.host, "--timeout=240s");
    const admin = (db: string, q: string) =>
      kube(
        "exec",
        e.host,
        "--",
        "psql",
        "-Xqw",
        "-v",
        "ON_ERROR_STOP=1",
        "-U",
        "postgres",
        "-d",
        db,
        "-c",
        q,
      );
    for (const role of rolesFor(e.owner)) {
      await admin("postgres", "CREATE ROLE " + role + " LOGIN");
      await kube(
        "exec",
        e.host,
        "--",
        "sh",
        "-ec",
        'p=/auth/$1/password; test "$(stat -Lc %a "$p")" = 600; { cat "$p"; echo; cat "$p"; echo; } | psql -Xqw -v ON_ERROR_STOP=1 -U postgres -d postgres -c "\\password $1"',
        "set-credential",
        role,
      );
    }
    await admin("postgres", "GRANT " + e.owner + " TO " + ops(e));
    await admin("postgres", "CREATE DATABASE " + e.db + " OWNER " + e.owner + " TEMPLATE template0");
    if (e.spatial) await admin(e.db, "CREATE EXTENSION postgis");
  }
  function roles(names: string[]) {
    return names.map((name) => ({
      name,
      login: true,
      connectionLimit: -1,
      passwordSecret: { name: secret(name) },
      ...(name.endsWith("_ops") && { inRoles: [name.slice(0, -4)] }),
    }));
  }
  async function verifyNode() {
    const id = (await readFile(join(dir, "cluster-id"), "utf8")).trim();
    if (
      !/^[a-f0-9-]{36}$/.test(id) ||
      (await run("docker", [
        "inspect",
        "--format",
        '{{index .Config.Labels "opendb.cnpg-lab.id"}}',
        node,
      ])) !== id
    )
      throw Error("Storage node ownership mismatch");
  }
  async function releaseLegacy() {
    const runId = (await readFile(join(dir, "cluster-id"), "utf8")).trim();
    for (const id of ["alpine", "gis"]) {
      const proof = JSON.parse(await readFile(join(dir, "move-" + id + ".json"), "utf8"));
      if (proof.runId !== runId || proof.id !== id || proof.digestAfterRestore !== proof.after.content)
        throw Error("Missing legacy move receipt");
    }
    for (const name of ["plain", "spatial"])
      await kube("delete", "cluster", name, "--wait=true", "--ignore-not-found");
    await kube(
      "delete",
      "pod",
      "legacy-alpine",
      "legacy-gis",
      "move-client-16",
      "--wait=true",
      "--ignore-not-found",
    );
    for (const name of ["plain-1", "spatial-1"])
      await kube("wait", "--for=delete", "pod/" + name, "--timeout=180s");
    const p = await pins();
    await verifyNode();
    for (const [repo, tag] of [
      ["docker.io/library/postgres", "16-alpine"],
      ["docker.io/postgis/postgis", "16-3.4"],
      ["ghcr.io/cloudnative-pg/postgis", "16-3.4"],
      ["ghcr.io/cloudnative-pg/postgresql", "16-standard-bookworm"],
    ] as const) {
      const ref = imageRef(p, repo, tag);
      const digestRef = repo + "@" + ref.split("@")[1];
      const cri = JSON.parse(await run("docker", ["exec", node, "crictl", "images", "-o", "json"]));
      const image = cri.images.find((i: { repoDigests: string[] }) => i.repoDigests.includes(digestRef));
      if (image) await run("docker", ["exec", node, "crictl", "--timeout=120s", "rmi", image.id]);
    }
  }
  async function cluster(name: string, major: number, owners: string[], spatial = false) {
    await verifyNode();
    // The PG17 move rehearsal uses the disposable worker's /run tmpfs.
    const path = (major === 17 ? "/run/cnpg-lab/" : "/var/lib/cnpg-lab/") + name;
    await run("docker", ["exec", node, "mkdir", "-p", path]);
    await run("docker", ["exec", node, "chown", "26:26", path]);
    await apply({
      apiVersion: "v1",
      kind: "PersistentVolume",
      metadata: { name: "moves-" + name },
      spec: {
        storageClassName: "lab-local",
        capacity: { storage: "1Gi" },
        accessModes: ["ReadWriteOnce"],
        persistentVolumeReclaimPolicy: "Retain",
        local: { path },
        claimRef: { namespace, name: name + "-1" },
        nodeAffinity: {
          required: {
            nodeSelectorTerms: [
              { matchExpressions: [{ key: "kubernetes.io/hostname", operator: "In", values: [node] }] },
            ],
          },
        },
      },
    });
    const image = imageRef(
      await pins(),
      "ghcr.io/cloudnative-pg/" + (spatial ? "postgis" : "postgresql"),
      spatial ? "16-3.4" : major + "-standard-bookworm",
    );
    const cachedOnly = major === 17 && name !== "shared";
    if (cachedOnly) {
      const p = await pins();
      const manager = p.images.find((i) => i.repository === "ghcr.io/cloudnative-pg/cloudnative-pg")!;
      const operand = p.images.find((i) => image.endsWith("@" + i.digest))!;
      const images: { images: { repoDigests: string[] }[] } = JSON.parse(
        await run("docker", ["exec", node, "crictl", "--timeout=60s", "images", "-o", "json"]),
      );
      for (const pin of [manager, operand])
        if (!images.images.some((i) => i.repoDigests.includes(pin.repository + "@" + pin.digest)))
          throw Error("Offline target image missing");
      console.log("Cached-only target, pull policy Never", name, await disk());
    }
    const names = owners.flatMap((o) => (o === "sibling" ? [o] : rolesFor(o)));
    await apply(
      {
        apiVersion: cnpg,
        kind: "Cluster",
        metadata: meta(name),
        spec: {
          instances: 1,
          imageName: image,
          ...(cachedOnly && { imagePullPolicy: "Never" }),
          enableSuperuserAccess: false,
          storage: { size: "1Gi", storageClass: "lab-local" },
          resources: { requests: { cpu: "100m", memory: "256Mi" } },
          managed: { roles: roles(names) },
          postgresql: {
            pg_hba: names.flatMap((role) => [
              "hostssl " + role.split("_")[0] + " " + role + " all scram-sha-256",
              "host all " + role + " all reject",
            ]),
          },
        },
      },
      true,
    );
    await kube("wait", "--for=condition=Ready", "cluster/" + name, "--timeout=540s");
  }
  async function database(e: Endpoint) {
    await apply({
      apiVersion: cnpg,
      kind: "Database",
      metadata: meta(e.host + "-" + secret(e.db)),
      spec: {
        cluster: { name: e.host.replace(/-rw$/, "") },
        name: e.db,
        owner: e.owner,
        ...(e.spatial && { extensions: [{ name: "postgis" }] }),
      },
    });
    await kube(
      "wait",
      "--for=jsonpath={.status.applied}=true",
      "database/" + e.host + "-" + secret(e.db),
      "--timeout=180s",
    );
  }
  async function fence(e: Endpoint, limit: number) {
    if (e.host.startsWith("legacy-")) {
      await kube(
        "exec",
        e.host,
        "--",
        "psql",
        "-Xqw",
        "-v",
        "ON_ERROR_STOP=1",
        "-U",
        "postgres",
        "-c",
        "ALTER ROLE " + e.owner + " CONNECTION LIMIT " + limit,
      );
    } else {
      const cl = e.host.replace(/-rw$/, "");
      const spec = JSON.parse(await kube("get", "cluster", cl, "-o", "jsonpath={.spec.managed.roles}")) as {
        name: string;
      }[];
      const index = spec.findIndex((r) => r.name === e.owner);
      if (index < 0) throw Error("Missing managed writer");
      const path = "/spec/managed/roles/" + index;
      await kube(
        "patch",
        "cluster",
        cl,
        "--type=json",
        "-p",
        JSON.stringify([
          { op: "test", path: path + "/name", value: e.owner },
          { op: "replace", path: path + "/connectionLimit", value: limit },
        ]),
      );
    }
  }
  async function hba(cluster: string, lines: string[]) {
    const before = JSON.parse(
      await kube("get", "cluster", cluster, "-o", "jsonpath={.spec.postgresql.pg_hba}"),
    ) as string[];
    // New explicit rules precede the existing deny for each login.
    await kube(
      "patch",
      "cluster",
      cluster,
      "--type=json",
      "-p",
      JSON.stringify([
        { op: "test", path: "/spec/postgresql/pg_hba", value: before },
        { op: "replace", path: "/spec/postgresql/pg_hba", value: [...lines, ...before] },
      ]),
    );
  }
  async function addMergeRoles() {
    const cl = "shared";
    const current = JSON.parse(await kube("get", "cluster", cl, "-o", "jsonpath={.spec.managed.roles}"));
    await kube(
      "patch",
      "cluster",
      cl,
      "--type=json",
      "-p",
      JSON.stringify([
        { op: "test", path: "/spec/managed/roles", value: current },
        ...roles(rolesFor("merging")).map((value) => ({ op: "add", path: "/spec/managed/roles/-", value })),
      ]),
    );
    await hba(
      cl,
      rolesFor("merging").flatMap((r) => [
        "hostssl merging " + r + " all scram-sha-256",
        "host all " + r + " all reject",
      ]),
    );
  }
  return { kube, releaseLegacy, init, client, legacy, cluster, database, fence, hba, addMergeRoles };
}
