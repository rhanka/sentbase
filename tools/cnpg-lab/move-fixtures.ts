// Platform and legacy DBA fixtures, separate from tenant-side move.ts.
import { guardKubectlCommand, renderJobEgress, type SqlEgressPeer } from "@sentropic/sentbase-cloudnative/platform";
import {
  buildPgHbaRules,
  finalHostReject,
  renderTenantJob,
  tenantWork,
  validatePgHbaRule,
} from "@sentropic/sentbase-cloudnative/tenant";
import { randomBytes, randomUUID } from "node:crypto";
import { join } from "node:path";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { isDeepStrictEqual } from "node:util";
import { buildActorKubeconfig } from "./admission-lab.js";
import { catalog, catalogName } from "./admission.js";
import { atomic, config, context, dir, disk, pins, preflight, run } from "./common.js";
import { explicitTarget, readGuard } from "./guard.js";
import { liveIdentity } from "./identity.js";
import { imageRef } from "./render.js";
import { labKube, namespace, ops, reader, sharedNamespace, sites, type Endpoint, type Kube } from "./move-endpoints.js";
export type { Kube } from "./move-endpoints.js";

const node = context + "-agent-0";
const cnpg = "postgresql.cnpg.io/v1";
const rolesFor = (owner: string) => [owner, owner + "_ops", owner + "_ro", owner + "_drain"];
const accounts = [...["atlas", "carto", "moving", "merging"].flatMap(rolesFor), "sibling", "legacy_admin"];
const secret = (role: string) => role.replaceAll("_", "-");
const meta = (name: string, targetNamespace = namespace) => ({ name, namespace: targetNamespace });

function roles(e: Endpoint) {
  const names = e.owner === "sibling" ? [e.owner] : rolesFor(e.owner);
  return names.map((name) => ({
    name,
    login: true,
    connectionLimit: -1,
    passwordSecret: { name: secret(name) },
    ...(name === ops(e) && { inherit: false, inRoles: [e.owner] }),
    ...(name === e.owner + "_drain" && { inRoles: ["pg_signal_backend"] }),
  }));
}

export function renderMoveCluster(name: string, major: number, endpoints: Endpoint[], image: string, cachedOnly: boolean) {
  const shared = name === "shared";
  const pairs = endpoints.flatMap(e => roles(e).map(role => ({ database: e.db, role: role.name })));
  return {
    apiVersion: cnpg,
    kind: "Cluster",
    metadata: shared ? { ...meta(name, sharedNamespace), labels: { "sentbase.io/request": "req-move-shared" } } : meta(name),
    spec: {
      instances: 1,
      ...(shared ? { imageCatalogRef: { apiGroup: "postgresql.cnpg.io", kind: "ClusterImageCatalog", name: catalogName, major } }
        : { imageName: image }),
      ...(cachedOnly && { imagePullPolicy: "Never" }),
      enableSuperuserAccess: false,
      storage: { size: "1Gi", storageClass: "lab-local" },
      resources: { requests: { cpu: "100m", memory: "256Mi" } },
      managed: { roles: endpoints.flatMap(roles) },
      postgresql: { pg_hba: buildPgHbaRules(pairs).rules },
    },
  };
}
export interface MovePod {
  name: string;
  uid: string;
  jobName: string;
  jobUid: string;
}
type MovePodAccess = <T>(pod: MovePod, action: (tenant: Kube) => Promise<T>) => Promise<T>;
const jobOwner = (name: string, uid: string) => [{ apiVersion: "batch/v1", kind: "Job", name, uid }];

export function renderMovePodGrant(pod: MovePod) {
  const apiGroup = "rbac.authorization.k8s.io";
  const apiVersion = apiGroup + "/v1";
  const metadata = {
    ...meta(pod.jobName), ownerReferences: jobOwner(pod.jobName, pod.jobUid),
  };
  return [
    { apiVersion, kind: "Role", metadata, rules: [
      { apiGroups: [""], resources: ["pods"], resourceNames: [pod.name], verbs: ["get"] },
      { apiGroups: [""], resources: ["pods/exec"], resourceNames: [pod.name], verbs: ["create", "get"] },
    ] },
    { apiVersion, kind: "RoleBinding", metadata,
      roleRef: { apiGroup, kind: "Role", name: pod.jobName },
      subjects: [{ kind: "ServiceAccount", name: pod.jobName, namespace }],
    },
  ] as const;
}

export function movePodTokenRequest(pod: MovePod) {
  return ["create", "token", pod.jobName, "--duration=30m", "--bound-object-kind=Pod",
    "--bound-object-name=" + pod.name, "--bound-object-uid=" + pod.uid];
}

export async function authorizeMovePod(pod: MovePod, installer: Kube, manifest: string) {
  await atomic(manifest, JSON.stringify({ apiVersion: "v1", kind: "List", items: renderMovePodGrant(pod) }));
  await installer("create", "-f", manifest);
  return installer(...movePodTokenRequest(pod));
}

export function grantMovePod(flags: string[], installer: Kube): MovePodAccess {
  const target = explicitTarget(flags);
  return async (pod, action) => {
    await readGuard(target);
    const scratch = await mkdtemp(join(dir, "move-tenant-"));
    try {
      const token = await authorizeMovePod(pod, installer, join(scratch, "grant.json"));
      const path = join(scratch, "kubeconfig");
      await atomic(path, buildActorKubeconfig(await readFile(config, "utf8"), path, token));
      return await action(async (...args) => {
        guardKubectlCommand(args);
        await liveIdentity();
        return run("kubectl", ["--kubeconfig", path, "--context", context, "-n", namespace, ...args]);
      });
    } finally {
      await rm(scratch, { recursive: true, force: true });
    }
  };
}
export interface ClientSession {
  exec: Kube;
  upload(localFile: string, remoteFile: string): Promise<string>;
  download(remoteFile: string, localFile: string): Promise<string>;
}
export type WithClient = <T>(role: string, action: (session: ClientSession) => Promise<T>, endpoints: readonly Endpoint[]) => Promise<T>;
export function renderMoveClient(name: string, role: string, image: string, sqlPeers: readonly SqlEgressPeer[]) {
  const labels = { "sentbase.io/task": name };
  const job = renderTenantJob({
    name,
    namespace,
    image,
    labels,
    secretName: secret(role),
    command: ["sh", "-ec", "while [ ! -f done ]; do sleep 1; done"],
  });
  return {
    policy: renderJobEgress({ namespace, name, podSelector: labels, sqlPeers }),
    account: { apiVersion: "v1", kind: "ServiceAccount", metadata: meta(name), automountServiceAccountToken: false },
    job: {
      ...job,
      spec: {
        ...job.spec,
        activeDeadlineSeconds: 1800,
        ttlSecondsAfterFinished: 60,
        template: { ...job.spec.template, spec: { ...job.spec.template.spec, nodeName: node, serviceAccountName: name } },
      },
    },
  };
}

// The server adds defaults to stored objects. Match every submitted field and
// require the same number and order of entries in credential-bearing arrays.
function matchesManifest(expected: unknown, observed: unknown): boolean {
  if (Array.isArray(expected)) return Array.isArray(observed) && expected.length === observed.length &&
    expected.every((entry, index) => matchesManifest(entry, observed[index]));
  if (expected && typeof expected === "object")
    return !!observed && typeof observed === "object" && Object.entries(expected).every(([key, value]) =>
      matchesManifest(value, (observed as Record<string, unknown>)[key]));
  return expected === observed;
}

export function moveClients(installer: Kube, grant: MovePodAccess, major: 16 | 17,
  approvedEndpoints: readonly Endpoint[], artifactDirectory = dir): WithClient {
  const move = structuredClone(approvedEndpoints);
  return async (role, action, endpoints) => {
    const approved = new Map<string, SqlEgressPeer>();
    for (const { host, owner, peer } of endpoints) {
      const site = move.find(e => e.host === host && e.owner === owner && isDeepStrictEqual(e.peer, peer));
      if (!site || !roles(site).some(login => login.name === role)) throw Error("Credential or endpoint outside the approved move");
      approved.set(host, site.peer);
    }
    if (!approved.size) throw Error("Expected an approved move endpoint");
    const p = await pins();
    const image =
      major === 16
        ? imageRef(p, "docker.io/library/postgres", "16-alpine")
        : imageRef(p, "ghcr.io/cloudnative-pg/postgresql", "17-standard-bookworm");
    const name = "move-client-" + randomUUID(),
      path = join(artifactDirectory, name + ".json");
    const sqlPeers = [...approved.values()];
    const bundle = renderMoveClient(name, role, image, sqlPeers);
    await preflight();
    let unattachedAccountUid: string | undefined;
    try {
      await atomic(path, JSON.stringify(bundle.policy));
      const receipt = JSON.parse(await installer("create", "-f", path, "-o", "json"));
      const { uid, resourceVersion } = receipt.metadata ?? {};
      if (receipt.kind !== "NetworkPolicy" || receipt.metadata?.name !== bundle.policy.metadata.name ||
          receipt.metadata.namespace !== namespace || !uid || !resourceVersion || receipt.metadata.deletionTimestamp ||
          !isDeepStrictEqual(receipt.spec, bundle.policy.spec)) throw Error("Invalid move egress policy receipt");
      await atomic(path, JSON.stringify(bundle.account));
      const account = JSON.parse(await installer("create", "-f", path, "-o", "json"));
      if (!matchesManifest(bundle.account, account) || !account.metadata.uid || account.metadata.deletionTimestamp)
        throw Error("Invalid move ServiceAccount receipt");
      unattachedAccountUid = account.metadata.uid;
      const job = {
        ...bundle.job, metadata: { ...bundle.job.metadata, annotations: {
          "sentbase.io/move-operation": randomUUID(), "sentbase.io/move-egress-uid": uid,
        } },
      };
      const ownedUid = (raw: string): string => {
        const live = JSON.parse(raw);
        if (!matchesManifest(job, live) || typeof live.metadata.uid !== "string" || !live.metadata.uid)
          throw Error("Invalid move Job receipt; retaining egress policy");
        return live.metadata.uid;
      };
      let jobUid: string | undefined;
      try {
        await atomic(path, JSON.stringify(job));
        try {
          jobUid = ownedUid(await installer("create", "-f", path, "-o", "json"));
        } catch (error) {
          // A rejected or lost response proves nothing about ownership.
          const live = await installer("get", "job", name, "--ignore-not-found", "-o", "json");
          if (live) {
            try { jobUid = ownedUid(live); } catch { /* Keep the policy when ownership is uncertain. */ }
          }
          throw error;
        }
        await installer("patch", "serviceaccount", name, "--type=json", "-p", JSON.stringify([
          { op: "test", path: "/metadata/uid", value: unattachedAccountUid },
          { op: "add", path: "/metadata/ownerReferences", value: jobOwner(name, jobUid) },
        ]));
        unattachedAccountUid = undefined;
        await installer("wait", "--for=jsonpath={.status.ready}=1", "job/" + name, "--timeout=240s");
        const { items } = JSON.parse(await installer("get", "pods", "-l", "sentbase.io/task=" + name, "-o", "json"));
        const pods = items.filter(({ metadata, spec, status }: {
          metadata: { deletionTimestamp?: string; ownerReferences?: { kind: string; uid: string; name: string; controller: boolean }[] };
          spec?: { serviceAccountName?: string };
          status: { phase?: string };
        }) => status.phase === "Running" && !metadata.deletionTimestamp && spec?.serviceAccountName === name &&
          metadata.ownerReferences?.some(owner => owner.kind === "Job" && owner.controller && owner.uid === jobUid && owner.name === name));
        if (pods.length !== 1 || !pods[0].metadata.name.startsWith(name + "-") || !pods[0].metadata.uid)
          throw Error("Missing owned move client pod");
        const { name: pod, uid: podUid } = pods[0].metadata;
        const result = await grant({ name: pod, uid: podUid, jobName: name, jobUid }, tenant => runMoveClient(tenant, pod, action));
        await installer("wait", "--for=condition=complete", "job/" + name, "--timeout=60s");
        return result;
      } finally {
        if (jobUid) {
          await atomic(path, JSON.stringify({
            apiVersion: "v1", kind: "DeleteOptions", propagationPolicy: "Foreground", preconditions: { uid: jobUid },
          }));
          await installer("delete", "--raw", "/apis/batch/v1/namespaces/" + namespace + "/jobs/" + name, "-f", path);
          await installer("wait", "--for=delete", "job/" + name, "--timeout=120s");
          if (await installer("get", "pods", "-l", "sentbase.io/task=" + name, "-o", "name"))
            throw Error("Move client pods remain; retaining egress policy");
          await atomic(path, JSON.stringify({ apiVersion: "v1", kind: "DeleteOptions", preconditions: { uid, resourceVersion } }));
          await installer("delete", "--raw", "/apis/networking.k8s.io/v1/namespaces/" + namespace +
            "/networkpolicies/" + bundle.policy.metadata.name, "-f", path);
        }
      }
    } finally {
      try {
        if (unattachedAccountUid) {
          await atomic(path, JSON.stringify({
            apiVersion: "v1", kind: "DeleteOptions", preconditions: { uid: unattachedAccountUid },
          }));
          await installer("delete", "--raw", "/api/v1/namespaces/" + namespace + "/serviceaccounts/" + name, "-f", path);
        }
      } finally {
        await rm(path, { force: true });
      }
    }
  };
}

async function runMoveClient<T>(kube: Kube, pod: string, action: (session: ClientSession) => Promise<T>): Promise<T> {
  const exec: Kube = (...args) => kube("exec", pod, "-c", "client", "--", ...args);
  await exec(
    "sh",
    "-ec",
    'test "$(stat -c %u:%a "$PGPASSFILE")" = "$(id -u):600" && test "$(stat -c %a .)" = 700',
  );
  try {
    return await action({
      exec,
      upload: (local, remote) => kube("cp", "-c", "client", "--no-preserve", local, pod + ":" + remote),
      download: (remote, local) => kube("cp", "-c", "client", pod + ":" + remote, local),
    });
  } finally {
    await exec("touch", tenantWork + "/done");
  }
}
export function fixtures(args: string[]) {
  const kube = labKube(args);
  const poolKube = labKube(args, sharedNamespace);
  const forNamespace = (targetNamespace?: string) => targetNamespace === sharedNamespace ? poolKube : kube;
  const forEndpoint = (e: Endpoint) => forNamespace("namespace" in e.peer ? e.peer.namespace : undefined);
  async function apply<T extends { metadata: { name: string; namespace?: string } }>(obj: T, workload = false) {
    const path = join(dir, "move-object.json");
    await atomic(path, JSON.stringify(obj));
    if (workload) await preflight();
    await forNamespace(obj.metadata.namespace)("apply", "--server-side", "-f", path);
  }
  async function init() {
    await kube("create", "namespace", namespace);
    await kube("create", "namespace", sharedNamespace);
    const poolRoles = new Set([sites.pool, sites.sibling, sites.mergeTo].flatMap(roles).map(role => role.name));
    for (const role of accounts) {
      const tmp = await mkdtemp(join(dir, "move-credential-"));
      try {
        const password = randomBytes(32).toString("hex");
        const files = { username: role, password, pgpass: "*:*:*:" + role + ":" + password + "\n" };
        for (const [key, value] of Object.entries(files))
          await writeFile(join(tmp, key), value, { mode: 0o600, flag: "wx" });
        const create = [
          "create",
          "secret",
          "generic",
          secret(role),
          "--type=kubernetes.io/basic-auth",
          ...Object.keys(files).map((k) => "--from-file=" + k + "=" + join(tmp, k)),
        ];
        await kube(...create);
        if (poolRoles.has(role)) await poolKube(...create);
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
      await admin("postgres", "CREATE ROLE " + role + " LOGIN" + (role === ops(e) ? " NOINHERIT" : ""));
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
    await admin("postgres", "GRANT pg_signal_backend TO " + e.owner + "_drain");
    await admin("postgres", "GRANT " + e.owner + " TO " + ops(e));
    await admin("postgres", "CREATE DATABASE " + e.db + " OWNER " + e.owner + " TEMPLATE template0");
    if (e.spatial) await admin(e.db, "CREATE EXTENSION postgis");
  }
  async function verifyNode() {
    const id = (await readFile(join(dir, "cluster-id"), "utf8")).trim();
    if (
      !/^[a-f0-9-]{36}$/.test(id) ||
      (await run("docker", [
        "inspect",
        "--format",
        '{{index .Config.Labels "sentbase.cnpg-lab.id"}}',
        node,
      ])) !== id
    )
      throw Error("Storage node ownership mismatch");
  }
  async function releaseLegacy() {
    const runId = (await readFile(join(dir, "cluster-id"), "utf8")).trim();
    for (const id of ["alpine", "gis"]) {
      const proof = JSON.parse(await readFile(join(dir, "move-" + id + ".json"), "utf8"));
      const sourceDigest = proof.sourceContent ?? proof.after?.content;
      if (proof.runId !== runId || proof.id !== id || !/^[a-f0-9]{64}$/.test(sourceDigest) ||
          proof.digestAfterRestore !== sourceDigest)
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
  async function cluster(name: string, major: number, endpoints: Endpoint[], spatial = false) {
    const targetNamespace = name === "shared" ? sharedNamespace : namespace;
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
        claimRef: { namespace: targetNamespace, name: name + "-1" },
        nodeAffinity: {
          required: {
            nodeSelectorTerms: [
              { matchExpressions: [{ key: "kubernetes.io/hostname", operator: "In", values: [node] }] },
            ],
          },
        },
      },
    });
    const p = await pins();
    const image = imageRef(
      p,
      "ghcr.io/cloudnative-pg/" + (spatial ? "postgis" : "postgresql"),
      spatial ? "16-3.4" : major + "-standard-bookworm",
    );
    const cachedOnly = major === 17 && name !== "shared";
    if (cachedOnly) {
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
    if (targetNamespace === sharedNamespace) await apply(catalog(p));
    await apply(renderMoveCluster(name, major, endpoints, image, cachedOnly), true);
    await forNamespace(targetNamespace)("wait", "--for=condition=Ready", "cluster/" + name, "--timeout=540s");
  }
  async function database(e: Endpoint) {
    await apply({
      apiVersion: cnpg,
      kind: "Database",
      metadata: meta(e.host + "-" + secret(e.db), "namespace" in e.peer ? e.peer.namespace : undefined),
      spec: {
        cluster: { name: e.host.replace(/-rw$/, "") },
        name: e.db,
        owner: e.owner,
        ...(e.spatial && { extensions: [{ name: "postgis" }] }),
      },
    });
    await forEndpoint(e)(
      "wait",
      "--for=jsonpath={.status.applied}=true",
      "database/" + e.host + "-" + secret(e.db),
      "--timeout=180s",
    );
  }
  async function fence(e: Endpoint, limit: 0 | -1, members: string[]) {
    if (!members.includes(e.owner) || members.some((r) => !/^[a-z][a-z0-9_]{0,62}$/.test(r)))
      throw Error("Invalid writer inventory");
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
        members.map((role) => "ALTER ROLE " + role + " CONNECTION LIMIT " + limit).join("; "),
      );
    } else {
      const endpointKube = forEndpoint(e);
      const cl = e.host.replace(/-rw$/, "");
      const spec = JSON.parse(await endpointKube("get", "cluster", cl, "-o", "jsonpath={.spec.managed.roles}")) as {
        name: string;
      }[];
      const patch = members.flatMap((role) => {
        const index = spec.findIndex((r) => r.name === role);
        if (index < 0) throw Error("Missing managed writer " + role);
        const path = "/spec/managed/roles/" + index;
        return [
          { op: "test", path: path + "/name", value: role },
          { op: "add", path: path + "/connectionLimit", value: limit },
        ];
      });
      await endpointKube("patch", "cluster", cl, "--type=json", "-p", JSON.stringify(patch));
    }
  }
  async function hba(cluster: string, lines: string[]) {
    const clusterKube = cluster === "shared" ? poolKube : kube;
    const checked = lines.map(validatePgHbaRule);
    const before = JSON.parse(
      await clusterKube("get", "cluster", cluster, "-o", "jsonpath={.spec.postgresql.pg_hba}"),
    ) as string[];
    // New explicit rules precede the existing deny for each login.
    await clusterKube(
      "patch",
      "cluster",
      cluster,
      "--type=json",
      "-p",
      JSON.stringify([
        { op: "test", path: "/spec/postgresql/pg_hba", value: before },
        { op: "replace", path: "/spec/postgresql/pg_hba",
          value: [...checked, ...before].filter((line) => line !== finalHostReject).concat(finalHostReject) },
      ]),
    );
  }
  async function addMergeRoles(e: Endpoint) {
    const cl = "shared";
    const current = JSON.parse(await poolKube("get", "cluster", cl, "-o", "jsonpath={.spec.managed.roles}"));
    await poolKube(
      "patch",
      "cluster",
      cl,
      "--type=json",
      "-p",
      JSON.stringify([
        { op: "test", path: "/spec/managed/roles", value: current },
        ...roles(e).map((value) => ({ op: "add", path: "/spec/managed/roles/-", value })),
      ]),
    );
    await hba(cl, buildPgHbaRules(roles(e).map((r) => ({ database: e.db, role: r.name }))).rules);
  }
  return { kube, releaseLegacy, init, legacy, cluster, database, fence, hba, addMergeRoles };
}
