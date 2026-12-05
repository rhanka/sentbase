import { copyFile, link, mkdir, mkdtemp, readFile, readdir, rename, rm, stat, symlink, writeFile } from "node:fs/promises";
import { existsSync } from "node:fs";
import { homedir, tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parse } from "yaml";
import { expect, it, vi } from "vitest";
import { guardKubectlCommand, pinWorkloadImages } from "@sentropic/sentbase-cloudnative/platform";
import { admission, actors } from "../../tools/cnpg-lab/admission.js";
import { backupFixtures } from "../../tools/cnpg-lab/backup-fixtures.js";
import { context, guardFilesystems, name, pins } from "../../tools/cnpg-lab/common.js";
import { explicitTarget, runLabKubectl } from "../../tools/cnpg-lab/guard.js";
import { removeLabResources, runLabel, validateMembers } from "../../tools/cnpg-lab/identity.js";
import { withDefaultConfigStamp } from "../../tools/cnpg-lab/k3d.js";
import { prepareRelease } from "../../tools/cnpg-lab/install.js";
import * as moveFixtures from "../../tools/cnpg-lab/move-fixtures.js";
import * as lab from "../../tools/cnpg-lab/common.js";
import * as moveLab from "../../tools/cnpg-lab/move-lab.js";
import { runScopedTenantMove, sites, TenantMove, type TenantOperation } from "../../tools/cnpg-lab/move.js";

it.each(["precheck", "drain", "transfer", "postcheck"])(
  "runs the tenant %s entry point with only scoped session files", async operation => {
    const scratch = await mkdtemp(join(tmpdir(), "scoped-move-"));
    const kubeconfig = join(scratch, "scoped");
    const sessions = join(scratch, "sessions.json");
    const pod = "move-client-123-pod";
    const run = vi.spyOn(lab, "runScoped").mockResolvedValue("0|0");
    const installer = vi.spyOn(moveFixtures, "fixtures").mockImplementation(() => { throw Error("Installer unavailable"); });
    const from = sites.alpine, to = sites.pg16;
    const read = vi.spyOn(TenantMove.prototype, "routed").mockResolvedValue(from);
    const drain = vi.spyOn(TenantMove.prototype, "drain").mockResolvedValue(0);
    const empty = vi.spyOn(TenantMove.prototype, "empty").mockResolvedValue(undefined);
    const transfer = vi.spyOn(TenantMove.prototype, "withDump").mockResolvedValue(undefined);
    const postcheck = vi.spyOn(TenantMove.prototype, "snapshot").mockResolvedValue("content-digest");
    try {
      await writeFile(kubeconfig, JSON.stringify({
        apiVersion: "v1", kind: "Config", "current-context": context,
        clusters: [{ name: context, cluster: { server: lab.server, "certificate-authority-data": "Y2E=" } }],
        contexts: [{ name: context, context: { cluster: context, user: context } }],
        users: [{ name: context, user: { token: "scoped-token" } }],
      }));
      await writeFile(sessions, JSON.stringify([
        { endpoint: from, role: "atlas_ro", kubeconfig, pod },
        { endpoint: to, role: "atlas", kubeconfig, pod },
      ]));
      await runScopedTenantMove([operation, "alpine", "--sessions", sessions]);
      if (operation === "precheck" || operation === "drain" || operation === "transfer") {
        expect(run).toHaveBeenCalledWith("kubectl", expect.arrayContaining([
          "--kubeconfig", kubeconfig, "-n", "lab-moves", "exec", pod, "psql",
        ]), { KUBECONFIG: kubeconfig });
      }
      if (operation === "drain") expect(drain).toHaveBeenCalledWith(from);
      if (operation === "transfer") expect(transfer).toHaveBeenCalledWith(from, to, expect.any(Function));
      if (operation === "postcheck") expect(postcheck).toHaveBeenCalledWith(from);
      expect(installer).not.toHaveBeenCalled();
      expect(run.mock.calls.every(([, args]) => !args.includes(lab.config))).toBe(true);
    } finally {
      vi.restoreAllMocks();
      await rm(scratch, { recursive: true, force: true });
    }
  },
);

interface SandboxCapture {
  binary?: string;
  args?: string[];
  sessions?: { kubeconfig: string; pod: string; role: string; endpoint: unknown }[];
  credentials?: string[];
  modes?: number[];
  copiedInRoute?: string;
  copiedInEntries?: string[];
}

// The move CLI rewrites the active route in its own home; the sandbox double records that
// accepted copy-back so the host conductor can publish it.
function writeMovedRoute(home: string) {
  return writeFile(join(home, "atlas-route.json"), JSON.stringify(sites.alpine));
}

async function swapRoute(home: string, plant: (target: string) => Promise<unknown>) {
  const target = join(home, "atlas-route.json");
  const aside = join(home, "atlas-route.aside.json");
  await rename(target, aside);
  await plant(target);
  await rm(aside, { force: true });
}

const argvValue = (args: string[], variable: string) => {
  const index = args.findIndex((argument, offset) => argument === variable && args[offset - 1] === "--setenv");
  if (index < 0) throw Error("Missing sandbox variable: " + variable);
  return args[index + 1]!;
};

it.each(["precheck", "drain", "transfer", "postcheck"])(
  "runs the tenant %s phase in an isolated sandbox with only the scoped session and route",
  async operation => {
    const scratch = await mkdtemp(join(tmpdir(), "sandbox-move-"));
    const tools = join(scratch, "bin");
    await mkdir(tools);
    for (const tool of ["bwrap", "kubectl"])
      await writeFile(join(tools, tool), "#!/bin/sh\nexit 0\n", { mode: 0o755 });
    const kubeconfig = join(scratch, "scoped.json");
    const scopedCredential = JSON.stringify({
      apiVersion: "v1", kind: "Config", "current-context": context,
      clusters: [{ name: context, cluster: { server: lab.server } }],
      contexts: [{ name: context, context: { cluster: context, user: context } }],
      users: [{ name: context, user: { token: "scoped-token" } }],
    });
    await writeFile(kubeconfig, scopedCredential);
    await mkdir(lab.dir, { recursive: true });
    await writeFile(join(lab.dir, "atlas-route.json"), JSON.stringify(sites.alpine));
    const expectedSessions = { precheck: 1, drain: 4, transfer: 3, postcheck: 2 }[operation]!;
    const path = process.env.PATH;
    process.env.PATH = tools + ":" + path;
    const capture: SandboxCapture = {};
    const run = vi.spyOn(lab, "run").mockImplementation(async (binary, args) => {
      capture.binary = binary as string;
      capture.args = [...args] as string[];
      const manifest = JSON.parse(await readFile(capture.args[capture.args.indexOf("--sessions") + 1]!, "utf8"));
      capture.sessions = manifest;
      capture.credentials = await Promise.all(
        manifest.map((session: { kubeconfig: string }) => readFile(session.kubeconfig, "utf8")),
      );
      capture.modes = await Promise.all(
        manifest.map((session: { kubeconfig: string }) => stat(session.kubeconfig).then(s => s.mode & 0o777)),
      );
      const home = argvValue(capture.args!, "HOME");
      expect(home.startsWith(join(lab.root, "tmp", "cnpg-tenant-"))).toBe(true);
      capture.copiedInEntries = (await readdir(home)).sort();
      capture.copiedInRoute = await readFile(join(home, "atlas-route.json"), "utf8");
      await writeMovedRoute(home);
      return "0|0";
    });
    const withClient: moveFixtures.WithClient = (_role, action) =>
      action({
        access: { kubeconfig, pod: "move-client-123-pod" },
        exec: async () => "",
        upload: async () => "",
        download: async () => "",
      });
    try {
      await moveLab.runTenantPhase(withClient, operation as TenantOperation, "alpine");
      const args = capture.args!;
      // The sandbox binary is spawned by name, so no host PATH directory is an argument.
      expect(capture.binary).toBe("bwrap");
      expect(args[0]).toBe("bwrap");
      expect(args).toEqual(expect.arrayContaining([
        "--unshare-user", "--uid", "65534", "--gid", "65534", "--unshare-pid", "--clearenv",
      ]));
      const home = argvValue(args, "HOME");
      expect(home.startsWith(join(lab.root, "tmp", "cnpg-tenant-"))).toBe(true);
      expect(home.startsWith(lab.dir)).toBe(false);
      // The installer's home, the lab scratch and the Docker socket stay invisible to the tenant.
      expect(args[args.indexOf(homedir()) - 1]).toBe("--tmpfs");
      expect(args.indexOf(homedir())).toBeLessThan(args.indexOf(lab.root));
      expect(args[args.indexOf(lab.root) - 1]).toBe("--ro-bind");
      expect(args[args.indexOf(join(lab.root, "tmp")) - 1]).toBe("--tmpfs");
      expect(args.indexOf(join(lab.root, "tmp"))).toBeLessThan(args.indexOf(home));
      // The checkout's scratch tree is readable, so when it exists it is mounted empty: the tenant
      // TMPDIR and the conductor notes beside the sources stay on the host. A checkout without it
      // (CI) has nothing to mask, and the read-only bind exposes no such path.
      if (existsSync(join(lab.root, ".h2a"))) {
        expect(args[args.indexOf(join(lab.root, ".h2a")) - 1]).toBe("--tmpfs");
        expect(args.indexOf(join(lab.root, ".h2a"))).toBeGreaterThan(args.indexOf(lab.root));
        expect(args.indexOf(join(lab.root, ".h2a"))).toBeLessThan(args.indexOf(home));
      } else {
        expect(args).not.toContain(join(lab.root, ".h2a"));
      }
      // Repository metadata never reaches the tenant, as a directory or as a worktree file:
      // under the read-only checkout it is only ever a masked mountpoint, never a plain path.
      const git = args
        .map((argument, index) => (resolve(argument) === resolve(join(lab.root, ".git")) ? index : -1))
        .filter(index => index >= 0);
      expect(git.length).toBeGreaterThan(0);
      for (const index of git)
        expect(["--tmpfs", "--ro-bind-try"]).toContain(args[index - 1] === "/dev/null" ? args[index - 2] : args[index - 1]);
      expect(args[args.indexOf(home) - 1]).toBe("--bind");
      expect(args).toContain("--tmpfs");
      expect(args).toContain("/run");
      expect(args.filter(argument => argument.includes("docker.sock"))).toEqual([]);
      expect(args.includes(lab.dir)).toBe(false);
      expect(args.includes(lab.config)).toBe(false);
      expect(args.includes(kubeconfig)).toBe(false);
      // The sandbox environment carries the tenant home and only its scoped credential.
      expect(argvValue(args, "HOME")).toBe(home);
      expect(argvValue(args, "TMPDIR")).toBe(home);
      expect(argvValue(args, "KUBECONFIG")).toBe(join(home, "session-0.json"));
      // kubectl crosses as a bare name; the host never joins a PATH directory for it.
      expect(argvValue(args, "PATH")).toBe("/usr/bin:/bin:.");
      expect(args).toEqual(expect.arrayContaining(["--ro-bind", "kubectl", "kubectl"]));
      expect(args.some(argument => argument.startsWith(tools))).toBe(false);
      const manifest = args[args.indexOf("--sessions") + 1]!;
      expect(manifest).toBe(join(home, "sessions.json"));
      const separator = args.indexOf("--");
      expect(args.slice(separator + 1)).toEqual([
        process.execPath, ...process.execArgv,
        fileURLToPath(new URL("../../tools/cnpg-lab/move.ts", import.meta.url)),
        operation, "alpine", "--sessions", manifest,
      ]);
      // Only the scoped credential and the current route cross the boundary.
      expect(capture.sessions).toHaveLength(expectedSessions);
      for (const [index, session] of capture.sessions!.entries()) {
        expect(session.kubeconfig).toBe(join(home, "session-" + index + ".json"));
        expect(session.pod).toBe("move-client-123-pod");
        expect(capture.credentials![index]).toBe(scopedCredential);
        expect(capture.modes![index]).toBe(0o600);
      }
      expect(capture.copiedInRoute).toBe(JSON.stringify(sites.alpine));
      // Only the active move's route crosses the boundary, in both directions.
      expect(capture.copiedInEntries!.filter(entry => entry.endsWith("-route.json"))).toEqual(["atlas-route.json"]);
      const movedRoute = await readFile(join(lab.dir, "atlas-route.json"), "utf8");
      expect(movedRoute).toBe(JSON.stringify(sites.alpine));
      expect((await readdir(lab.dir)).filter(entry => entry.endsWith("-route.json"))).toEqual(["atlas-route.json"]);
      await expect(readFile(join(home, "sessions.json"))).rejects.toThrow();
    } finally {
      process.env.PATH = path;
      vi.restoreAllMocks();
      await rm(scratch, { recursive: true, force: true });
      await rm(join(lab.dir, "atlas-route.json"), { force: true });
    }
  },
);

it.each(["symlink", "hard link", "unexpected route"] as const)(
  "refuses a %s the tenant plants in the sandbox home instead of re-ingesting it",
  async defect => {
    const scratch = await mkdtemp(join(tmpdir(), "sandbox-leak-"));
    const tools = join(scratch, "bin");
    await mkdir(tools);
    for (const tool of ["bwrap", "kubectl"])
      await writeFile(join(tools, tool), "#!/bin/sh\nexit 0\n", { mode: 0o755 });
    const kubeconfig = join(scratch, "scoped.json");
    await writeFile(kubeconfig, JSON.stringify({
      apiVersion: "v1", kind: "Config", "current-context": context,
      clusters: [{ name: context, cluster: { server: lab.server } }],
      contexts: [{ name: context, context: { cluster: context, user: context } }],
      users: [{ name: context, user: { token: "scoped-token" } }],
    }));
    const installerSecret = JSON.stringify({ users: [{ name: "installer", user: { token: "installer-token" } }] });
    await mkdir(lab.dir, { recursive: true });
    await writeFile(join(lab.dir, "atlas-route.json"), JSON.stringify(sites.alpine));
    // A sibling tenant's route in the lab directory must never be copied in or republished.
    await writeFile(join(lab.dir, "other-route.json"), JSON.stringify(sites.pg16));
    const path = process.env.PATH;
    process.env.PATH = tools + ":" + path;
    let staged: string[] = [];
    const run = vi.spyOn(lab, "run").mockImplementation(async (_binary, args) => {
      const argv = args as string[];
      const home = argvValue(argv, "HOME");
      staged = (await readdir(home)).sort();
      if (defect === "symlink") {
        // A host readFile of this name would dereference the installer's lab config.
        await writeFile(join(lab.dir, "installer-config"), installerSecret);
        await swapRoute(home, planted => symlink(join(lab.dir, "installer-config"), planted));
      }
      if (defect === "hard link") {
        await writeFile(join(lab.dir, "installer-config"), installerSecret);
        await swapRoute(home, planted => link(join(lab.dir, "installer-config"), planted));
      }
      if (defect === "unexpected route") {
        await writeFile(join(home, "admin-route.json"), installerSecret);
      }
      return "0|0";
    });
    const withClient: moveFixtures.WithClient = (_role, action) =>
      action({
        access: { kubeconfig, pod: "move-client-123-pod" },
        exec: async () => "",
        upload: async () => "",
        download: async () => "",
      });
    try {
      if (defect === "unexpected route") await moveLab.runTenantPhase(withClient, "precheck", "alpine");
      else await expect(moveLab.runTenantPhase(withClient, "precheck", "alpine"))
        .rejects.toThrow(/^Refused a sandbox route/);
      // Only the active move's route and the scoped session cross the boundary inward.
      expect(staged).toEqual(["atlas-route.json", "session-0.json", "sessions.json"]);
      // Nothing the sandbox home produced is read or republished into the lab directory.
      expect(await readFile(join(lab.dir, "atlas-route.json"), "utf8")).toBe(JSON.stringify(sites.alpine));
      expect(await readFile(join(lab.dir, "other-route.json"), "utf8")).toBe(JSON.stringify(sites.pg16));
      expect((await readdir(lab.dir)).filter(entry => entry.endsWith("-route.json")).sort())
        .toEqual(["atlas-route.json", "other-route.json"]);
    } finally {
      process.env.PATH = path;
      vi.restoreAllMocks();
      await rm(scratch, { recursive: true, force: true });
      await rm(join(lab.dir, "atlas-route.json"), { force: true });
      await rm(join(lab.dir, "other-route.json"), { force: true });
      await rm(join(lab.dir, "installer-config"), { force: true });
    }
  },
);

it("re-binds the Node prefix when the interpreter lives under the masked home", async () => {
  // The prefix is derived from the running interpreter, so the mask path is driven by moving
  // a copy of the interpreter under a stand-in home instead of depending on this host's node.
  const scratch = await mkdtemp(join(tmpdir(), "node-prefix-"));
  const home = join(scratch, "home");
  const bin = join(home, "tools", "node", "bin");
  await mkdir(bin, { recursive: true });
  await copyFile(process.execPath, join(bin, "node"));
  const execPath = vi.spyOn(process, "execPath", "get").mockReturnValue(join(bin, "node"));
  try {
    expect(moveLab.nodePrefix(scratch)).toBe(join(home, "tools", "node"));
    // A trailing separator and an unrelated home both resolve to the same answer.
    expect(moveLab.nodePrefix(scratch + "/")).toBe(join(home, "tools", "node"));
    expect(moveLab.nodePrefix(join(scratch, "elsewhere"))).toBeUndefined();
  } finally {
    execPath.mockRestore();
    await rm(scratch, { recursive: true, force: true });
  }
});

it("fails closed when the tenant sandbox tool is unavailable", async () => {
  const path = process.env.PATH;
  process.env.PATH = "/nonexistent";
  const withClient: moveFixtures.WithClient = () => {
    throw Error("The sandbox must be resolved before collecting sessions");
  };
  try {
    await expect(moveLab.runTenantPhase(withClient, "precheck", "alpine")).rejects.toThrow(/bwrap/);
  } finally {
    process.env.PATH = path;
    vi.restoreAllMocks();
  }
});

it("refuses a second concurrent standalone move before its first mutation", async () => {
  const scratch = await mkdtemp(join(tmpdir(), "move-lock-test-"));
  const kubeconfig = join(scratch, "scoped");
  const sessions = join(scratch, "sessions.json");
  const run = vi.spyOn(lab, "runScoped").mockResolvedValue("0|0");
  const installer = vi.spyOn(moveFixtures, "fixtures").mockImplementation(() => { throw Error("Installer unavailable"); });
  const read = vi.spyOn(TenantMove.prototype, "routed").mockResolvedValue(sites.alpine);
  const empty = vi.spyOn(TenantMove.prototype, "empty").mockResolvedValue(undefined);
  const transfer = vi.spyOn(TenantMove.prototype, "withDump").mockResolvedValue(undefined);
  try {
    await writeFile(kubeconfig, JSON.stringify({
      apiVersion: "v1", kind: "Config", "current-context": context,
      clusters: [{ name: context, cluster: { server: lab.server, "certificate-authority-data": "Y2E=" } }],
      contexts: [{ name: context, context: { cluster: context, user: context } }],
      users: [{ name: context, user: { token: "scoped-token" } }],
    }));
    await writeFile(sessions, JSON.stringify([
      { endpoint: sites.alpine, role: "atlas_ro", kubeconfig, pod: "move-client-123-pod" },
      { endpoint: sites.pg16, role: "atlas", kubeconfig, pod: "move-client-123-pod" },
      { endpoint: sites.pg16, role: "atlas_ro", kubeconfig, pod: "move-client-123-pod" },
    ]));
    // While another move for the same route holds the lock, the standalone CLI is refused
    // before it even reads its approved sessions, route or any pod file.
    await lab.exclusiveLock("sentbase-cnpg-move-" + sites.alpine.owner, async () => {
      await expect(runScopedTenantMove(["transfer", "alpine", "--sessions", join(scratch, "absent.json")]))
        .rejects.toThrow(/another CNPG lab move/i);
      expect(read).not.toHaveBeenCalled();
      expect(run).not.toHaveBeenCalled();
    });
    await runScopedTenantMove(["transfer", "alpine", "--sessions", sessions]);
    expect(read).toHaveBeenCalledWith(sites.alpine.owner);
    expect(run).toHaveBeenCalled();
    expect(installer).not.toHaveBeenCalled();
  } finally {
    vi.restoreAllMocks();
    await rm(scratch, { recursive: true, force: true });
  }
});

it.each(["warn", "deny"] as const)(
  "renders the lab %s writer, source, parameter and job policies",
  async (stage) => {
    const { items } = admission(await pins(), stage);
    const policies = items.filter((i) => i.kind === "ValidatingAdmissionPolicy");
    expect(policies).toHaveLength(3);
    for (const item of policies)
      expect(items).toContainEqual(
        expect.objectContaining({
          kind: "ValidatingAdmissionPolicyBinding",
          metadata: item.metadata,
          spec: expect.objectContaining({
            policyName: item.metadata.name,
            validationActions: [stage === "warn" ? "Warn" : "Deny", "Audit"],
          }),
        }),
      );
    const [writer, shape] = policies;
    expect(writer?.spec).toMatchObject({
      failurePolicy: "Fail",
      matchConstraints: {
        resourceRules: [
          { apiGroups: ["postgresql.cnpg.io"] },
          { apiGroups: [""], resources: ["configmaps"] },
          { apiGroups: ["barmancloud.cnpg.io"], resources: ["objectstores"] },
        ],
      },
      matchConditions: [{ expression: expect.stringContaining("cnpg-lab-policy") }],
      validations: expect.arrayContaining([
        expect.objectContaining({ expression: expect.stringContaining(actors.gatekeeper) }),
      ]),
    });
    expect(items).toContainEqual(
      expect.objectContaining({
        kind: "ValidatingAdmissionPolicyBinding",
        metadata: shape?.metadata,
        spec: expect.objectContaining({
          paramRef: { name: "cnpg-lab-policy", parameterNotFoundAction: "Deny" },
        }),
      }),
    );
    expect(JSON.stringify(shape?.spec)).toContain("bootstrap.recovery.source");
    expect(JSON.stringify(shape?.spec)).toContain("!has(object.spec.configuration.serverName)");
    const jobs = policies.find(p => p.metadata.name.endsWith("-job-images"))!;
    expect(jobs.spec.matchConstraints.namespaceSelector?.matchExpressions[0]?.values).toContain("lab-moves");
    expect(JSON.stringify(jobs.spec)).toContain("variables.pod.initContainers.all");
  },
);
it("renders two matching trusted stores, isolated archive/recovery credentials and both lab catalogs", async () => {
  const p = await pins(),
    { items } = backupFixtures(p, "10.43.0.9");
  expect(items).toHaveLength(6);
  expect(items.slice(0, 2)).toMatchObject([
    { kind: "ClusterImageCatalog", metadata: { name: "lab-standard" } },
    { kind: "ClusterImageCatalog", metadata: { name: "lab-postgis" } },
  ]);
  for (const [offset, ns, credential, physical] of [
    [2, "lab-dedicated", "archive-auth", "true"],
    [4, "lab-recovery", "restore-auth", "false"],
  ] as const) {
    const prefix = "s3://cnpg-lab/tenant-a";
    expect(items[offset]).toMatchObject({
      kind: "ConfigMap",
      metadata: { name: "cnpg-lab-policy", namespace: ns },
      data: { assignedStore: "tenant-a", assignedBackupPrefix: prefix, requirePhysicalBackup: physical },
    });
    expect(items[offset + 1]).toMatchObject({
      kind: "ObjectStore",
      metadata: { name: "tenant-a", namespace: ns },
      spec: {
        configuration: {
          destinationPath: prefix,
          endpointURL: "http://10.43.0.9:9000",
          s3AddressingStyle: "path",
          s3Credentials: {
            accessKeyId: { name: credential, key: "accessKeyId" },
            secretAccessKey: { name: credential, key: "secretAccessKey" },
          },
        },
      },
    });
  }
  expect(() => backupFixtures(p, "not-an-address")).toThrow();
});
it("uses a distinct, non-root job and a single projected passfile for each move role", () => {
  for (const role of ["db_owner", "db_owner_ops", "db_owner_ro"]) {
    const { job } = moveFixtures.renderMoveClient("move-client", role, "client@sha256:" + "f".repeat(64), [
      { namespace: "lab-moves", podSelector: { app: "legacy-alpine" } },
    ]);
    const spec = job.spec.template.spec;
    expect(spec).toMatchObject({ serviceAccountName: job.metadata.name, automountServiceAccountToken: false });
    expect(spec.volumes.flatMap((v) => (v.secret ? [v.secret.secretName] : []))).toEqual([
      role.replaceAll("_", "-"),
    ]);
    expect(spec.containers[0]!.securityContext).toMatchObject({ runAsNonRoot: true, runAsUser: 65532 });
    expect(spec.initContainers[0]!.securityContext).toEqual(spec.containers[0]!.securityContext);
    expect(spec.volumes.find((v) => v.emptyDir)?.emptyDir?.medium).toBe("Memory");
  }
});
it("renders move egress selecting exactly the Job's task label", () => {
  const bundle = moveFixtures.renderMoveClient("move-client", "atlas", "client@sha256:" + "f".repeat(64), [
    { namespace: "lab-moves", podSelector: { app: "legacy-alpine" } },
    { namespace: "pg-shared-lab", podSelector: { "cnpg.io/cluster": "shared" } },
  ]);
  expect(bundle.job.spec.template.metadata.labels).toEqual({ "sentbase.io/task": "move-client" });
  expect(bundle.policy.spec.podSelector.matchLabels).toEqual(bundle.job.spec.template.metadata.labels);
  expect(bundle.policy.spec.egress.flatMap(rule => rule.ports.map(p => p.port))).toEqual([53, 53, 5432]);
});
it.each([false, true])("runs a tenant move with installer egress to the shared pool (pod survives: %s)", async survives => {
  expect(sites.pool).toMatchObject({ peer: { namespace: "pg-shared-lab" } });
  const scratch = await mkdtemp(join(tmpdir(), "move-pool-test-"));
  const preflight = vi.spyOn(lab, "preflight").mockResolvedValue(undefined);
  try {
    const submitted: { kind: string; metadata: { name: string } }[] = [];
    let account: string | undefined;
    let podAccount: string | undefined;
    let attached = false;
    const cleanup: string[] = [];
    const installer = vi.fn(async (...args: string[]) => {
      if (args[0] === "create") {
        if (args[1] === "token") {
          expect(attached).toBe(true);
          expect(args[2]).toBe(podAccount);
          expect(args).toContain("--bound-object-uid=pod-uid");
          return "scoped-token";
        }
        const object = JSON.parse(await readFile(args[2]!, "utf8"));
        if (object.kind === "ServiceAccount") {
          account = object.metadata.name;
          return JSON.stringify({ ...object, metadata: { ...object.metadata, uid: "account-uid" } });
        }
        if (object.kind === "List") {
          expect(object.items.map((item: {kind: string}) => item.kind)).toEqual(["Role", "RoleBinding"]);
          return "";
        }
        if (object.kind === "Job") {
          podAccount = object.spec.template.spec.serviceAccountName;
          expect(podAccount).toBe(account);
          expect(podAccount).toBe(object.metadata.name);
        }
        submitted.push(object);
        return JSON.stringify({ ...object, metadata: { ...object.metadata, uid: object.kind === "Job" ? "client-uid" : "uid", resourceVersion: "42" } });
      }
      if (args[0] === "patch") {
        expect(JSON.parse(args.at(-1)!)).toEqual([
          { op: "test", path: "/metadata/uid", value: "account-uid" },
          { op: "add", path: "/metadata/ownerReferences", value: [
            { apiVersion: "batch/v1", kind: "Job", name: submitted[1]!.metadata.name, uid: "client-uid" },
          ] },
        ]);
        attached = true;
        return "";
      }
      if (args[0] === "get") {
        if (args.at(-1) === "json") return JSON.stringify({ items: [{
          metadata: { name: submitted[1]!.metadata.name + "-pod", uid: "pod-uid",
            ownerReferences: [{ apiVersion: "batch/v1", kind: "Job", name: submitted[1]!.metadata.name, uid: "client-uid", controller: true }] },
          spec: { serviceAccountName: podAccount }, status: { phase: "Running" },
        }] });
        expect(args).toContain("sentbase.io/task=" + submitted[1]!.metadata.name);
        cleanup.push("list-pods");
        return survives ? "pod/still-running" : "";
      }
      if (args[0] === "wait") return "";
      if (args[2]?.includes("/networkpolicies/")) {
        cleanup.push("delete-policy");
        expect(JSON.parse(await readFile(args.at(-1)!, "utf8")).preconditions)
          .toEqual({ uid: "uid", resourceVersion: "42" });
      } else {
        expect(args[1]).toBe("--raw");
        expect(JSON.parse(await readFile(args.at(-1)!, "utf8")).preconditions).toEqual({ uid: "client-uid" });
        cleanup.push("delete-job");
      }
      return "";
    });
    const kube = vi.fn(async (...args: string[]) => {
      if (args.includes("psql")) return "1";
      return "";
    });
    const grant = async <T>(pod: moveFixtures.MovePod, action: (port: moveFixtures.Kube) => Promise<T>) => {
      expect(pod).toMatchObject({ name: submitted[1]!.metadata.name + "-pod", uid: "pod-uid", jobUid: "client-uid" });
      expect(await moveFixtures.authorizeMovePod(pod, installer, join(scratch, "grant.json"))).toBe("scoped-token");
      return action(kube);
    };
    const tenant = new TenantMove(moveFixtures.moveClients(installer, grant, 17, [sites.pool], scratch));
    const query = tenant.sql(sites.pool, "moving", "SELECT 1");
    if (survives) await expect(query).rejects.toThrow(/pods.*remain/i);
    else expect(await query).toBe("1");
    expect(submitted.map(item => item.kind)).toEqual(["NetworkPolicy", "Job"]);
    expect(submitted[0]).toMatchObject({
      metadata: { namespace: "lab-moves" },
      spec: { egress: expect.arrayContaining([{ to: [{
        namespaceSelector: { matchLabels: { "kubernetes.io/metadata.name": "pg-shared-lab" } },
        podSelector: { matchLabels: { "cnpg.io/cluster": "shared" } },
      }], ports: [{ protocol: "TCP", port: 5432 }] }]) },
    });
    expect(kube.mock.calls.find(args => args.includes("psql"))).toContain("PGHOST=shared-rw.pg-shared-lab.svc");
    expect(kube.mock.calls.every(([verb, pod]) => verb === "exec" && pod === submitted[1]!.metadata.name + "-pod")).toBe(true);
    expect(cleanup).toEqual(survives ? ["delete-job", "list-pods"] : ["delete-job", "list-pods", "delete-policy"]);
    installer.mockResolvedValueOnce(JSON.stringify({ ...submitted[0], spec: { egress: [] } }));
    kube.mockClear();
    await expect(tenant.sql(sites.pool, "moving", "SELECT 1")).rejects.toThrow(/policy receipt/i);
    expect(kube).not.toHaveBeenCalled();
  } finally {
    preflight.mockRestore();
    await rm(scratch, { recursive: true, force: true });
  }
});
it("limits the move tenant to the observed pod and its named exec subresource", () => {
  const pod = { name: "approved-pod", uid: "pod-uid", jobName: "approved-job", jobUid: "job-uid" };
  const [role, binding] = moveFixtures.renderMovePodGrant(pod);
  expect(role.rules).toEqual([
    { apiGroups: [""], resources: ["pods"], resourceNames: [pod.name], verbs: ["get"] },
    { apiGroups: [""], resources: ["pods/exec"], resourceNames: [pod.name], verbs: ["create", "get"] },
  ]);
  expect(binding).toMatchObject({
    metadata: { namespace: "lab-moves", ownerReferences: [{ kind: "Job", name: pod.jobName, uid: pod.jobUid }] },
    subjects: [{ name: pod.jobName, namespace: "lab-moves" }],
  });
  expect(moveFixtures.movePodTokenRequest(pod)).toEqual([
    "create", "token", pod.jobName, "--duration=30m", "--bound-object-kind=Pod",
    "--bound-object-name=" + pod.name, "--bound-object-uid=" + pod.uid,
  ]);
});
it("refuses to broker a sibling credential or endpoint for a move approved only for moving", async () => {
  const scratch = await mkdtemp(join(tmpdir(), "move-scope-test-"));
  const preflight = vi.spyOn(lab, "preflight").mockResolvedValue(undefined);
  const installer = vi.fn(async () => { throw Error("unexpected API write"); });
  try {
    const client = moveFixtures.moveClients(installer, async (_pod, action) => action(async () => ""), 17, [sites.pool], scratch);
    await expect(client("sibling", async () => {}, [sites.pool])).rejects.toThrow(/outside.*approved move/i);
    await expect(client("moving", async () => {}, [sites.mergeFrom])).rejects.toThrow(/outside.*approved move/i);
    expect(installer).not.toHaveBeenCalled();
  } finally {
    preflight.mockRestore();
    await rm(scratch, { recursive: true, force: true });
  }
});
it("renders the shared move Cluster with the admitted catalog and a request label", () => {
  const cluster = moveFixtures.renderMoveCluster("shared", 17, [sites.pool, sites.sibling], "ignored", false);
  expect(cluster.metadata).toMatchObject({
    name: "shared", namespace: "pg-shared-lab", labels: { "sentbase.io/request": "req-move-shared" },
  });
  expect(cluster.spec).toMatchObject({ imageCatalogRef: { kind: "ClusterImageCatalog", name: "lab-standard", major: 17 } });
  expect(cluster.spec).not.toHaveProperty("imageName");
});
it.each(["conflict", "lost and absent", "lost and owned", "replacement"])(
  "uses only an owned Job UID for move cleanup (%s)", async outcome => {
    const scratch = await mkdtemp(join(tmpdir(), "move-cleanup-test-"));
    const preflight = vi.spyOn(lab, "preflight").mockResolvedValue(undefined);
    type Manifest = { kind: string; metadata: { name: string; annotations?: Record<string, string> } };
    let job: Manifest;
    const withRevision = (object: Manifest, uid: string) => ({
      ...object, metadata: { ...object.metadata, uid, resourceVersion: "42" },
    });
    const deleted: string[] = [];
    const installer = vi.fn(async (...args: string[]) => {
      if (args[0] === "create") {
        const object: Manifest = JSON.parse(await readFile(args[2]!, "utf8"));
        if (object.kind === "NetworkPolicy") return JSON.stringify(withRevision(object, "policy"));
        if (object.kind === "ServiceAccount") return JSON.stringify(withRevision(object, "account-uid"));
        job = object;
        if (outcome !== "replacement") throw Error("Job create response unavailable");
        return JSON.stringify(withRevision(job, "job-uid"));
      }
      if (args[0] === "get" && args[1] === "job") {
        if (outcome === "lost and absent") return "";
        const observed = withRevision(job, "job-uid");
        if (outcome === "conflict") observed.metadata.annotations = {};
        return JSON.stringify(observed);
      }
      if (args[0] === "get" && args.at(-1) === "json") return JSON.stringify({ items: [{
        metadata: { name: job.metadata.name + "-pod", uid: "pod-uid",
          ownerReferences: [{ kind: "Job", name: job.metadata.name, uid: "job-uid", controller: true }] },
        spec: { serviceAccountName: job.metadata.name }, status: { phase: "Running" },
      }] });
      if (args[0] === "delete") {
        deleted.push(args[2]!);
        expect(args[1]).toBe("--raw");
        if (args[2]?.includes("/jobs/")) {
          expect(JSON.parse(await readFile(args.at(-1)!, "utf8"))).toMatchObject({
            propagationPolicy: "Foreground", preconditions: { uid: "job-uid" },
          });
          if (outcome === "replacement") throw Error("UID precondition refused");
        }
        if (args[2]?.includes("/serviceaccounts/"))
          expect(JSON.parse(await readFile(args.at(-1)!, "utf8")).preconditions).toEqual({ uid: "account-uid" });
      }
      return "";
    });
    try {
      const client = moveFixtures.moveClients(installer, async (_pod, action) => action(async () => ""), 17, [sites.pool], scratch);
      await expect(client("moving", async () => {}, [sites.pool])).rejects.toThrow(
        outcome === "replacement" ? "UID precondition refused" : "Job create response unavailable",
      );
      expect(deleted.map(path => path.split("/").at(-2))).toEqual(
        outcome === "replacement" ? ["jobs"] :
          outcome === "lost and owned" ? ["jobs", "networkpolicies", "serviceaccounts"] : ["serviceaccounts"],
      );
    } finally {
      preflight.mockRestore();
      await rm(scratch, { recursive: true, force: true });
    }
  },
);
it.each([
  "--server",
  "--server=https://elsewhere",
  "--kubeconfig",
  "--kubeconfig=foreign",
  "--context",
  "--context=foreign",
  "--token",
  "--token=x",
  "--as=system:admin",
  "--as-group",
  "--as-uid=x",
  "--as-user-extra",
  "--proxy-url",
  "--proxy-url=https://elsewhere",
  "-s",
  "-s=https://elsewhere",
  "-shttps://elsewhere",
  "-As=elsewhere",
  "-its=elsewhere",
])("blocks connection override %s before opening any config", async (flag) => {
  expect(() => guardKubectlCommand(["get", "pods", flag])).toThrow(/override/);
  await expect(runLabKubectl([], ["get", "pods", flag])).rejects.toThrow(/override/);
});
it("permits server-side apply and treats arguments after the exec separator as remote arguments", () => {
  expect(() => guardKubectlCommand(["apply", "--server-side"])).not.toThrow();
  expect(() => guardKubectlCommand(["exec", "client", "--", "psql", "-s", "--context=x"])).not.toThrow();
  expect(() => explicitTarget([])).toThrow();
});
it("enforces the free-space floor independently for both filesystems", () => {
  const floor = 50_000_000_000;
  expect(() => guardFilesystems({ docker: floor, workspace: floor - 1 })).toThrow(/workspace/);
  expect(() => guardFilesystems({ docker: floor - 1, workspace: floor })).toThrow(/docker/);
  expect(() => guardFilesystems({ docker: floor, workspace: floor })).not.toThrow();
});
it.each([
  "Pod",
  "PodTemplate",
  "Deployment",
  "StatefulSet",
  "ReplicaSet",
  "DaemonSet",
  "ReplicationController",
  "Job",
  "CronJob",
  "CustomRunner",
])("pins both container lists for %s and refuses any image missing from the ledger", async (kind) => {
  const versions = await pins();
  const known = "ghcr.io/cloudnative-pg/postgresql:17-standard-bookworm";
  const pod = { containers: [{ image: known }], initContainers: [{ image: known }] };
  const template = { spec: pod };
  const object =
    kind === "Pod"
      ? { kind, spec: pod }
      : kind === "PodTemplate"
        ? { kind, template }
        : kind === "CronJob"
          ? { kind, spec: { jobTemplate: { spec: { template } } } }
          : { kind, spec: { template } };
  const pinned = pinWorkloadImages(versions.images, object);
  expect(JSON.stringify(pinned).match(/@sha256:[a-f0-9]{64}/g)).toHaveLength(2);
  expect(pinWorkloadImages(versions.images, pinned)).toEqual(pinned);
  for (const list of [pod.containers, pod.initContainers]) {
    list.push({ image: "example.test/unlisted:v1" });
    expect(() => pinWorkloadImages(versions.images, { kind: "List", items: [object] })).toThrow(/ledger/);
    list.pop();
    list.push({ image: "docker.io/library/postgres:17-alpine" });
    expect(() => pinWorkloadImages(versions.images, { kind: "List", items: [object] })).toThrow(/not admitted/);
    list.pop();
  }
  expect(pod.containers[0]?.image).toBe(known);
});
it("records both catalog kinds and Barman ObjectStore metadata in the audit policy", async () => {
  const policy = parse(await readFile(new URL("../../tools/cnpg-lab/audit.yaml", import.meta.url), "utf8"));
  expect(policy.rules[0]).toMatchObject({
    level: "Metadata",
    resources: [
      {
        group: "postgresql.cnpg.io",
        resources: expect.arrayContaining(["imagecatalogs", "clusterimagecatalogs"]),
      },
      { group: "barmancloud.cnpg.io", resources: ["objectstores"] },
    ],
  });
});
it("refuses the entire release when a later document contains an unknown init image", async () => {
  const versions = await pins(),
    image = "ghcr.io/cloudnative-pg/postgresql:17-standard-bookworm";
  const job = {
    kind: "Job",
    spec: { template: { spec: { containers: [{ image }], initContainers: [{ image }] } } },
  };
  const yaml = [JSON.stringify({ kind: "ConfigMap" }), JSON.stringify(job)].join("\n---\n");
  expect(JSON.stringify(prepareRelease(versions, yaml)).match(/@sha256:/g)).toHaveLength(2);
  expect(() =>
    prepareRelease(
      versions,
      yaml.replace('"initContainers":[{"image":"' + image, '"initContainers":[{"image":"other:test'),
    ),
  ).toThrow(/ledger/);
});

const id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
  other = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
const helper = "tools@sha256:" + "a".repeat(64);
function container(suffix: string, stamp: string | null = id) {
  return {
    Id: "immutable-" + suffix,
    Name: "/" + context + "-" + suffix,
    State: { Running: false },
    Config: {
      Labels: { "k3d.cluster": name, ...(stamp && { [runLabel]: stamp }) },
      Image: suffix === "tools" ? helper : "k3s",
    },
    NetworkSettings: { Networks: { [context]: {} }, Ports: { "6443/tcp": null } },
  };
}
it("accepts a partial, stopped run and its pinned helper, and rejects missing, mixed or foreign labels", () => {
  expect(validateMembers([container("agent-1"), container("tools", null)], id, helper)).toBe(id);
  expect(validateMembers([container("server-0")], undefined, helper)).toBe(id);
  const detached = { ...container("tools", null), NetworkSettings: { Networks: {}, Ports: {} } };
  expect(validateMembers([detached], id, helper)).toBe(id);
  for (const candidate of [
    container("server-0", other),
    container("agent-0", null),
    container("foreign"),
    { ...container("agent-0"), Config: { Labels: { "k3d.cluster": "foreign" }, Image: "k3s" } },
    { ...container("tools", null), Config: { Labels: { "k3d.cluster": name }, Image: "foreign" } },
  ])
    expect(() => validateMembers([candidate], id, helper)).toThrow();
});
it.each([true, false])(
  "removes only validated IDs and orphan resources with surviving node=%s",
  async (surviving) => {
    let nodes = surviving ? [container("agent-0")] : [];
    const removedAssets = new Set<string>();
    const exec = vi.fn(async (...cmd: string[]) => {
      if (cmd[0] === "ps") return nodes.map((n) => n.Id).join("\n");
      if (cmd[0] === "inspect") return nodes.map((n) => JSON.stringify(n)).join("\n");
      if (cmd[0] === "rm") {
        nodes = [];
        return "";
      }
      const asset = cmd[0] === "network" ? context : context + "-images";
      if (cmd[1] === "ls") return removedAssets.has(asset) ? "" : asset;
      if (cmd[1] === "inspect")
        return JSON.stringify([{ Id: "network-id", Name: asset, Labels: { app: "k3d" }, Containers: {} }]);
      if (cmd[1] === "rm") {
        removedAssets.add(asset);
        return "";
      }
      throw Error("Unexpected fixture call");
    });
    await removeLabResources(exec, id, helper);
    if (surviving) expect(exec).toHaveBeenCalledWith("rm", "-f", "-v", "immutable-agent-0");
    expect(exec).toHaveBeenCalledWith("network", "rm", "network-id");
    expect(exec).toHaveBeenCalledWith("volume", "rm", context + "-images");
  },
);
it("stops running nodes (agents before server-0), retries transient docker rm exit-event failures with backoff, and fails closed on leftover container, network or kubeconfig context", async () => {
  const srv = { ...container("server-0"), State: { Running: true } };
  const ag0 = { ...container("agent-0"), State: { Running: true } };
  let nodes = [srv, ag0];
  const removedAssets = new Set<string>();
  const backoffs: number[] = [];
  const callLog: string[] = [];
  let serverRmAttempts = 0;
  let kubeconfigRaw = "live-client-cert-context";
  const exec = vi.fn(async (...cmd: string[]) => {
    if (cmd[0] === "ps") return nodes.map((n) => n.Id).join("\n");
    if (cmd[0] === "inspect") return nodes.map((n) => JSON.stringify(n)).join("\n");
    if (cmd[0] === "stop") {
      callLog.push(`stop:${cmd[3]}`);
      return "";
    }
    if (cmd[0] === "rm") {
      const targetId = cmd[3]!;
      callLog.push(`rm:${targetId}`);
      if (targetId === srv.Id && serverRmAttempts++ === 0) {
        throw new Error("could not kill container: tried to kill container, but did not receive an exit event");
      }
      nodes = nodes.filter((n) => n.Id !== targetId);
      return "";
    }
    const asset = cmd[0] === "network" ? context : context + "-images";
    if (cmd[1] === "ls") return removedAssets.has(asset) ? "" : asset;
    if (cmd[1] === "inspect")
      return JSON.stringify([{ Id: "network-id", Name: asset, Labels: { app: "k3d" }, Containers: {} }]);
    if (cmd[1] === "rm") {
      removedAssets.add(asset);
      return "";
    }
    throw Error("Unexpected fixture call: " + cmd.join(" "));
  });
  await removeLabResources(exec, id, helper, {
    sleep: async (ms) => {
      backoffs.push(ms);
    },
    resetKubeconfig: async () => {
      kubeconfigRaw = undefined as unknown as string;
    },
    readKubeconfig: async () => kubeconfigRaw,
    readSavedId: async () => undefined,
  });
  expect(callLog).toEqual([
    "stop:immutable-agent-0",
    "stop:immutable-server-0",
    "rm:immutable-agent-0",
    "rm:immutable-server-0",
    "rm:immutable-server-0",
  ]);
  expect(backoffs).toEqual([2000]);

  // Fail closed when network remains after network rm:
  await expect(
    removeLabResources(
      async (...cmd: string[]) => {
        if (cmd[0] === "ps") return "";
        if (cmd[0] === "network" && cmd[1] === "ls") return context;
        if (cmd[0] === "network" && cmd[1] === "inspect")
          return JSON.stringify([{ Id: "network-id", Name: context, Labels: { app: "k3d" }, Containers: {} }]);
        if (cmd[0] === "network" && cmd[1] === "rm") return "";
        return "";
      },
      id,
      helper,
    ),
  ).rejects.toThrow(/network.*remains/i);

  // Fail closed when active lab kubeconfig context remains after reset:
  await expect(
    removeLabResources(
      async (...cmd: string[]) => (cmd[0] === "ps" || cmd[1] === "ls" ? "" : ""),
      id,
      helper,
      {
        resetKubeconfig: async () => {},
        readKubeconfig: async () => "still-has-live-cert-context",
        readSavedId: async () => undefined,
      },
    ),
  ).rejects.toThrow(/kubeconfig context remains/i);
});
it("checks the default-config stamp even when teardown fails", async () => {
  const stamp = vi
    .fn()
    .mockResolvedValueOnce(null)
    .mockResolvedValueOnce({ mtimeNs: "2", sha256: "changed" });
  await expect(
    withDefaultConfigStamp(async () => {
      throw Error("fixture removal failed");
    }, stamp),
  ).rejects.toThrow("Default kubeconfig changed");
  expect(stamp).toHaveBeenCalledTimes(2);
});
