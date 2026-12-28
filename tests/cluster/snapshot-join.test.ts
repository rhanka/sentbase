import { execFile, spawn, type ChildProcess } from "node:child_process";
import { EventEmitter } from "node:events";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import { basename, dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { Client } from "pg";
import { afterEach, describe, expect, it } from "vitest";

import {
  buildK3sSmokePlan,
  kubeContextIsAllowed,
  parseSmokeOptions
} from "../../tools/k3s-smoke.js";
import {
  LAB_CLEANUP_SIGNALS,
  LAB_CLUSTER_PREFIX,
  LAB_IMAGE_TAG,
  LAB_NAMESPACE,
  LAB_WIPE_POD_NAME,
  allocateEphemeralPort,
  assertDefaultKubeConfigUnchanged,
  assertIsolatedKubeconfigPath,
  buildDisposableK3dCreateArgs,
  buildIsolatedKubeEnv,
  buildK3dClusterCreateCommand,
  buildK3dClusterDeleteCommand,
  buildK3dImageImportCommand,
  buildK3dKubeconfigGetCommand,
  buildKubectlCommand,
  buildLabCleanupPlan,
  createIdempotentCleanupController,
  defaultKubeConfigStamp,
  isPvcGrowthBounded,
  pollUntil,
  registerLabSignalHandlers,
  renderLabManifests,
  renderWipeHelperPodManifest,
  type NodeStatusPayload
} from "../../tools/k3s-snapshot-lab.js";
import { preparePgwireRun } from "../../tools/pgwire-run.js";

const execFileAsync = promisify(execFile);
const repoRoot = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
const nodeBinary = join(repoRoot, "target", "debug", "opendb-node");

const spawnedChildren: ChildProcess[] = [];
const tempDirs: string[] = [];

afterEach(async () => {
  while (spawnedChildren.length > 0) {
    const child = spawnedChildren.pop()!;
    if (child.exitCode === null && child.signalCode === null) {
      child.kill("SIGTERM");
      await new Promise<void>((resolve) => {
        const timer = setTimeout(() => {
          child.kill("SIGKILL");
          resolve();
        }, 2_000);
        child.once("exit", () => {
          clearTimeout(timer);
          resolve();
        });
      });
    }
  }
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    await rm(dir, { recursive: true, force: true });
  }
});

function assertNodeBinaryExists(): void {
  if (!existsSync(nodeBinary)) {
    throw new Error(
      `missing ${nodeBinary}; build it first with \`make build\` (or run via \`make vitest\`)`
    );
  }
}

describe("09g k3s snapshot lab isolation and non-destructive smoke guards", () => {
  it("refuses any kubeconfig path outside the worktree or under ~/.kube while allowing ..foo inside worktree", () => {
    const fakeHome = "/home/tester";
    const fakeWorktree = "/home/tester/src/sentbase/tmp/raft09g";

    const ok = assertIsolatedKubeconfigPath(
      join(fakeWorktree, "tmp", "raft09g-lab", "kubeconfig"),
      fakeWorktree,
      fakeHome
    );
    expect(ok).toBe(join(fakeWorktree, "tmp", "raft09g-lab", "kubeconfig"));

    // A directory whose name starts with ".." inside the worktree is still inside the worktree.
    const dotDotDir = assertIsolatedKubeconfigPath(
      join(fakeWorktree, "..lab", "kubeconfig"),
      fakeWorktree,
      fakeHome
    );
    expect(dotDotDir).toBe(join(fakeWorktree, "..lab", "kubeconfig"));

    expect(() =>
      assertIsolatedKubeconfigPath(join(fakeHome, ".kube", "config"), fakeWorktree, fakeHome)
    ).toThrow(/never touch/u);
    expect(() =>
      assertIsolatedKubeconfigPath(join(fakeHome, ".kube"), fakeWorktree, fakeHome)
    ).toThrow(/never touch/u);
    expect(() =>
      assertIsolatedKubeconfigPath("/tmp/external-kubeconfig", fakeWorktree, fakeHome)
    ).toThrow(/must reside inside worktree/u);
    expect(() =>
      assertIsolatedKubeconfigPath(
        join(fakeWorktree, "..", "sibling-worktree", "kubeconfig"),
        fakeWorktree,
        fakeHome
      )
    ).toThrow(/must reside inside worktree/u);
    expect(() =>
      assertIsolatedKubeconfigPath(
        join(fakeWorktree, "..", "..", "..", "..", ".kube", "config"),
        fakeWorktree,
        fakeHome
      )
    ).toThrow(/never touch/u);
    expect(() => assertIsolatedKubeconfigPath("", fakeWorktree, fakeHome)).toThrow(/empty/u);
  });

  it("pins every k3d and kubectl invocation env and args to the isolated worktree KUBECONFIG and never ~/.kube", () => {
    const fakeHome = "/home/tester";
    const fakeWorktree = "/home/tester/src/sentbase/tmp/raft09g";
    const labKubeconfig = join(fakeWorktree, "tmp", "raft09g-lab-999", "kubeconfig");
    const cluster = `${LAB_CLUSTER_PREFIX}999`;
    const poisonedBaseEnv: NodeJS.ProcessEnv = {
      PATH: "/usr/bin",
      KUBECONFIG: join(fakeHome, ".kube", "config")
    };

    const isolatedEnv = buildIsolatedKubeEnv(labKubeconfig, poisonedBaseEnv, fakeWorktree, fakeHome);
    expect(isolatedEnv.KUBECONFIG).toBe(labKubeconfig);
    expect(isolatedEnv.KUBECONFIG).not.toContain(".kube");
    expect(() =>
      buildIsolatedKubeEnv(join(fakeHome, ".kube", "config"), poisonedBaseEnv, fakeWorktree, fakeHome)
    ).toThrow(/never touch/u);

    const k3dSpecs = [
      buildK3dClusterCreateCommand("k3d", cluster, 41234, labKubeconfig, poisonedBaseEnv, fakeWorktree, fakeHome),
      buildK3dKubeconfigGetCommand("k3d", cluster, labKubeconfig, poisonedBaseEnv, fakeWorktree, fakeHome),
      buildK3dImageImportCommand("k3d", join(fakeWorktree, "tmp", "img.tar"), cluster, labKubeconfig, poisonedBaseEnv, fakeWorktree, fakeHome),
      buildK3dClusterDeleteCommand("k3d", cluster, labKubeconfig, poisonedBaseEnv, fakeWorktree, fakeHome)
    ];

    for (const spec of k3dSpecs) {
      expect(spec.command).toBe("k3d");
      expect(spec.env.KUBECONFIG).toBe(labKubeconfig);
      expect(spec.env.KUBECONFIG?.startsWith(fakeWorktree)).toBe(true);
      expect(spec.env.KUBECONFIG).not.toContain(".kube");
      expect(spec.args.join(" ")).not.toContain(".kube");
    }

    expect(k3dSpecs[0]!.args).toContain("--kubeconfig-update-default=false");
    expect(k3dSpecs[0]!.args).toContain("--kubeconfig-switch-context=false");
    expect(k3dSpecs[0]!.args).toContain("127.0.0.1:41234");
    expect(kubeContextIsAllowed(`k3d-${cluster}`, false)).toBe(true);
    expect(kubeContextIsAllowed("prod-cluster-admin", false)).toBe(false);

    // Every cluster-scoped k3d command refuses non-lab cluster names.
    expect(() => buildDisposableK3dCreateArgs("prod-cluster", 41234)).toThrow(
      /disposable lab cluster name/u
    );
    expect(() =>
      buildK3dClusterDeleteCommand("k3d", "prod-cluster", labKubeconfig, poisonedBaseEnv, fakeWorktree, fakeHome)
    ).toThrow(/disposable lab cluster name/u);
    expect(() =>
      buildK3dKubeconfigGetCommand("k3d", LAB_CLUSTER_PREFIX, labKubeconfig, poisonedBaseEnv, fakeWorktree, fakeHome)
    ).toThrow(/disposable lab cluster name/u);
    expect(() =>
      buildK3dImageImportCommand("k3d", "img.tar", "other-cluster", labKubeconfig, poisonedBaseEnv, fakeWorktree, fakeHome)
    ).toThrow(/disposable lab cluster name/u);

    // Every kubectl command carries BOTH explicit `--kubeconfig` args AND isolated env.
    const kubectlCalls = [
      ["config", "current-context"],
      ["apply", "-f", "-"],
      ["get", "pods", "-n", LAB_NAMESPACE, "-o", "json"],
      ["port-forward", "pod/opendb-0", "18080:8080", "-n", LAB_NAMESPACE],
      ["scale", "statefulset/opendb", "--replicas=2", "-n", LAB_NAMESPACE],
      ["delete", "pod", LAB_WIPE_POD_NAME, "-n", LAB_NAMESPACE]
    ];
    for (const args of kubectlCalls) {
      const spec = buildKubectlCommand("kubectl", args, labKubeconfig, poisonedBaseEnv, fakeWorktree, fakeHome);
      expect(spec.command).toBe("kubectl");
      expect(spec.env.KUBECONFIG).toBe(labKubeconfig);
      expect(spec.env.KUBECONFIG).not.toContain(".kube");
      expect(spec.args.slice(0, 2)).toEqual(["--kubeconfig", labKubeconfig]);
      expect(spec.args.slice(2)).toEqual(args);
    }
  });

  it("enforces ~/.kube/config hash check as both precondition and postcondition", async () => {
    const fakeHome = await mkdtemp(join(os.tmpdir(), "opendb-kube-stamp-"));
    tempDirs.push(fakeHome);

    const absentStamp = await defaultKubeConfigStamp(fakeHome);
    expect(absentStamp.exists).toBe(false);
    await expect(
      assertDefaultKubeConfigUnchanged(absentStamp, "precondition", fakeHome)
    ).resolves.toEqual(absentStamp);

    const kubeDir = join(fakeHome, ".kube");
    const kubeFile = join(kubeDir, "config");
    await mkdir(kubeDir, { recursive: true });
    await writeFile(kubeFile, "apiVersion: v1\ncurrent-context: prod\n", "utf8");

    await expect(
      assertDefaultKubeConfigUnchanged(absentStamp, "postcondition", fakeHome)
    ).rejects.toThrow(/KUBE SAFETY VIOLATION/u);

    const existingStamp = await defaultKubeConfigStamp(fakeHome);
    expect(existingStamp.exists).toBe(true);
    await expect(
      assertDefaultKubeConfigUnchanged(existingStamp, "precondition", fakeHome)
    ).resolves.toEqual(existingStamp);

    await writeFile(kubeFile, "apiVersion: v1\ncurrent-context: mutated\n", "utf8");
    await expect(
      assertDefaultKubeConfigUnchanged(existingStamp, "postcondition", fakeHome)
    ).rejects.toThrow(/KUBE SAFETY VIOLATION/u);
  });

  it("builds a prefix-guarded cleanup plan with isolated KUBECONFIG and runs cleanup once across signals", async () => {
    const fakeHome = "/home/tester";
    const fakeWorktree = "/home/tester/src/sentbase/tmp/raft09g";
    const labDir = join(fakeWorktree, "tmp", "raft09g-lab-42");
    const labKubeconfig = join(labDir, "kubeconfig");
    const cluster = `${LAB_CLUSTER_PREFIX}42`;
    const poisonedEnv: NodeJS.ProcessEnv = { KUBECONFIG: join(fakeHome, ".kube", "config") };

    // When create is reserved (even if interrupted mid-create), cleanup always
    // runs prefix-guarded `k3d cluster delete` with the isolated KUBECONFIG.
    const interruptedPlan = buildLabCleanupPlan({
      k3d: "k3d",
      clusterName: cluster,
      clusterNameReserved: true,
      imageTag: LAB_IMAGE_TAG,
      imageBuildAttempted: true,
      labDir,
      kubeconfigPath: labKubeconfig,
      baseEnv: poisonedEnv,
      worktreeRoot: fakeWorktree,
      homeDir: fakeHome
    });
    expect(interruptedPlan.k3dDelete).not.toBeNull();
    expect(interruptedPlan.k3dDelete?.args).toEqual(["cluster", "delete", cluster]);
    expect(interruptedPlan.k3dDelete?.env.KUBECONFIG).toBe(labKubeconfig);
    expect(interruptedPlan.k3dDelete?.env.KUBECONFIG).not.toContain(".kube");
    expect(interruptedPlan.dockerRmi).toEqual({
      command: "docker",
      args: ["rmi", "-f", LAB_IMAGE_TAG]
    });
    expect(interruptedPlan.removeLabDir).toBe(labDir);

    // Before cluster name is reserved, cleanup skips k3d delete.
    const preCreatePlan = buildLabCleanupPlan({
      k3d: "k3d",
      clusterName: cluster,
      clusterNameReserved: false,
      imageTag: LAB_IMAGE_TAG,
      imageBuildAttempted: false,
      labDir,
      kubeconfigPath: labKubeconfig,
      baseEnv: poisonedEnv,
      worktreeRoot: fakeWorktree,
      homeDir: fakeHome
    });
    expect(preCreatePlan.k3dDelete).toBeNull();
    expect(preCreatePlan.dockerRmi).toBeNull();

    // Non-lab cluster name is always refused in cleanup plan.
    expect(() =>
      buildLabCleanupPlan({
        k3d: "k3d",
        clusterName: "prod-k3d-cluster",
        clusterNameReserved: true,
        imageTag: LAB_IMAGE_TAG,
        imageBuildAttempted: false,
        labDir,
        kubeconfigPath: labKubeconfig,
        baseEnv: poisonedEnv,
        worktreeRoot: fakeWorktree,
        homeDir: fakeHome
      })
    ).toThrow(/disposable lab cluster name/u);

    // Idempotent once-only controller + SIGINT/SIGTERM/SIGHUP handlers.
    const reasons: string[] = [];
    const controller = createIdempotentCleanupController(async (reason) => {
      reasons.push(reason);
      await new Promise((r) => setTimeout(r, 15));
    });
    const fakeProcess = new EventEmitter();
    const signalPromises: Promise<void>[] = [];
    const unregister = registerLabSignalHandlers(
      (sig) => {
        signalPromises.push(controller.runOnce(sig));
      },
      LAB_CLEANUP_SIGNALS,
      fakeProcess
    );
    expect(LAB_CLEANUP_SIGNALS).toEqual(["SIGINT", "SIGTERM", "SIGHUP"]);

    fakeProcess.emit("SIGINT");
    fakeProcess.emit("SIGTERM");
    fakeProcess.emit("SIGHUP");
    signalPromises.push(controller.runOnce("finally"));
    await Promise.all(signalPromises);

    expect(controller.hasStarted()).toBe(true);
    expect(reasons).toEqual(["SIGINT"]);

    unregister();
    expect(fakeProcess.listenerCount("SIGINT")).toBe(0);
    expect(fakeProcess.listenerCount("SIGTERM")).toBe(0);
    expect(fakeProcess.listenerCount("SIGHUP")).toBe(0);
  });

  it("keeps make smoke-k3s non-destructive by default", () => {
    const options = parseSmokeOptions([]);
    const plan = buildK3sSmokePlan(options);
    const rendered = plan
      .map((s) => (s.command ? `${s.description}: ${s.command.command} ${s.command.args.join(" ")}` : s.description))
      .join("\n");

    expect(rendered).toContain("non-destructive default");
    expect(rendered).not.toContain("rm -rf");

    // Exact whitelist, no argv parsing: the default plan is produced by
    // buildK3sSmokePlan in tools/k3s-smoke.ts, whose only explicit kubectl
    // deletion is the OnDelete recreation constructed below from the same
    // options — binary (options.kubectl), `delete pods`, namespace (options.namespace),
    // selector (the smoke pod selector for options.clusterName:
    // app.kubernetes.io/name=opendb, app.kubernetes.io/instance=<clusterName>),
    // and --ignore-not-found. Every rendered command carrying a `delete`
    // token must equal that command exactly, and every kubectl-binary
    // command is examined as a candidate, so any other deletion form —
    // comma-separated resource lists, aliases, grouped short flags, file
    // manifests, another namespace, or different selector values —
    // differs from the expected command by construction.
    const expectedRecreation = {
      command: options.kubectl,
      args: [
        "delete",
        "pods",
        "-n",
        options.namespace,
        "-l",
        `app.kubernetes.io/name=opendb,app.kubernetes.io/instance=${options.clusterName}`,
        "--ignore-not-found"
      ]
    };
    const deletionCommands: { command: string; args: string[] }[] = [];
    for (const step of plan) {
      if (step.command === undefined) {
        continue;
      }
      const binary = basename(step.command.command);
      const hasDeleteToken = binary === "delete" || step.command.args.includes("delete");
      const isKubectlCommand = binary === "kubectl" || step.command.command === options.kubectl;
      if (!hasDeleteToken && !isKubectlCommand) {
        continue;
      }
      if (!hasDeleteToken) {
        // A kubectl invocation with no delete token (config, apply, get,
        // wait, create, port-forward in the default plan) cannot delete.
        continue;
      }
      deletionCommands.push(step.command);
      expect(step.command).toEqual(expectedRecreation);
    }
    expect(deletionCommands).toEqual([expectedRecreation]);

    // Named fixture operation, counted explicitly instead of being filtered
    // out silently above: the default plan launches tools/pgwire-smoke.ts
    // exactly once via tsx. That helper currently creates its own parent
    // and child tables for the run, deletes one parent row, and verifies
    // the cascading deletion of the child row (tools/pgwire-smoke.ts:
    // `DELETE FROM ${parents} WHERE id = 1`); that fixture-internal deletion
    // is outside the plan's kubectl-deletion perimeter. Exact coverage is
    // therefore exactly one explicit kubectl deletion (the whitelisted
    // recreation asserted above) plus this single named pgwire fixture
    // operation. Collecting every tsx step and requiring exact equality
    // with the one expected launch means a missing, duplicated, or altered
    // pgwire invocation, or any other tsx helper added to the default plan,
    // fails here. This assertion compares only the executable and argv, so
    // it does not detect a deletion later added inside the helper itself.
    const expectedPgwireFixture = { command: "tsx", args: ["tools/pgwire-smoke.ts"] };
    const pgwireFixtureCommands: { command: string; args: string[] }[] = [];
    for (const step of plan) {
      if (step.command === undefined) {
        continue;
      }
      if (basename(step.command.command) === "tsx") {
        pgwireFixtureCommands.push(step.command);
      }
    }
    expect(pgwireFixtureCommands).toEqual([expectedPgwireFixture]);
  });

  it("renders a 3-node lab StatefulSet, stopped-pod wipe helper, and checks PVC growth bounds", () => {
    const yaml = renderLabManifests({
      namespace: LAB_NAMESPACE,
      image: LAB_IMAGE_TAG,
      replicas: 3,
      logThreshold: 8,
      keepLogs: 2,
      minFreeBytes: 1_048_576
    });

    expect(yaml).toContain("replicas: 3");
    expect(yaml).toContain("publishNotReadyAddresses: true");
    expect(yaml).toContain("OPENDB_TEST_RAFT_SNAPSHOTS");
    expect(yaml).toContain("OPENDB_RAFT_SNAPSHOTS");
    expect(yaml).toContain("storageClassName: local-path");

    const wipeYaml = renderWipeHelperPodManifest(LAB_NAMESPACE, LAB_IMAGE_TAG, "data-opendb-2");
    expect(wipeYaml).toContain(`name: ${LAB_WIPE_POD_NAME}`);
    expect(wipeYaml).toContain("restartPolicy: Never");
    expect(wipeYaml).toContain("claimName: data-opendb-2");
    expect(wipeYaml).toContain("rm -rf /var/lib/opendb/root-range");

    expect(
      isPvcGrowthBounded({
        baselineBytes: 100_000,
        afterCyclesBytes: 250_000,
        maxMultiplier: 4,
        overheadAllowanceBytes: 2 * 1024 * 1024
      })
    ).toBe(true);
    expect(
      isPvcGrowthBounded({
        baselineBytes: 100_000,
        afterCyclesBytes: 10 * 1024 * 1024,
        maxMultiplier: 4,
        overheadAllowanceBytes: 2 * 1024 * 1024
      })
    ).toBe(false);
  });
});

describe("09g opendb-node join mode and multi-node cluster validation", () => {
  it(
    "refuses --join without --initial-peers and refuses genesis without self before creating data dir",
    async () => {
      assertNodeBinaryExists();
      const pgRun = preparePgwireRun({ label: "join-cli" });
      const tmpRoot = await mkdtemp(join(os.tmpdir(), "opendb-join-cli-"));
      tempDirs.push(tmpRoot);
      try {
        const joinNoPeersDir = join(tmpRoot, "join-no-peers");
        await expect(
          execFileAsync(
            nodeBinary,
            [
              "--node-id=3",
              "--join",
              "--data-dir",
              joinNoPeersDir,
              "--pgwire-verifier-file",
              pgRun.verifierFile
            ],
            { timeout: 10_000 }
          )
        ).rejects.toMatchObject({
          stderr: expect.stringContaining("OPENDB_INITIAL_PEERS")
        });
        expect(existsSync(joinNoPeersDir)).toBe(false);

        const genesisMissingSelfDir = join(tmpRoot, "genesis-missing-self");
        await expect(
          execFileAsync(
            nodeBinary,
            [
              "--node-id=3",
              "--data-dir",
              genesisMissingSelfDir,
              "--initial-peers",
              "0=127.0.0.1:1,1=127.0.0.1:2,2=127.0.0.1:3",
              "--pgwire-verifier-file",
              pgRun.verifierFile
            ],
            { timeout: 10_000 }
          )
        ).rejects.toMatchObject({
          stderr: expect.stringContaining("missing from OPENDB_INITIAL_PEERS")
        });
        expect(existsSync(genesisMissingSelfDir)).toBe(false);

        // Snapshot gate (enablement design §2.3): master on in join mode is
        // refused on this non-fixture build while peer TLS is unset, naming
        // both variables and the modes found. With `strict` the same join
        // config passes the snapshot gate (Q8) and startup instead stops at
        // peer-TLS material validation, before creating the data dir.
        const gatedJoinDir = join(tmpRoot, "gated-join");
        const gatedJoin = await execFileAsync(
          nodeBinary,
          [
            "--node-id=3",
            "--join",
            "--data-dir",
            gatedJoinDir,
            "--initial-peers",
            "0=127.0.0.1:1,1=127.0.0.1:2,2=127.0.0.1:3",
            "--raft-snapshots=on",
            "--pgwire-verifier-file",
            pgRun.verifierFile
          ],
          { timeout: 10_000 }
        ).catch((error: unknown) => error);
        expect(gatedJoin).toMatchObject({ code: expect.any(Number) });
        const gatedStderr = String((gatedJoin as { stderr?: unknown }).stderr ?? "");
        expect(gatedStderr).toContain("OPENDB_RAFT_SNAPSHOTS=on");
        expect(gatedStderr).toContain("OPENDB_PEER_TLS_MODE=unset");
        expect(gatedStderr).toContain("node mode=raft (--join)");
        expect(existsSync(gatedJoinDir)).toBe(false);

        // Strict join (Q8): the snapshot gate accepts this cell, and startup
        // stops at the DOWNSTREAM peer-TLS validation with the intentionally
        // incomplete TLS material — the missing OPENDB_PEER_TLS_CERT error
        // under the main.rs "validate peer TLS configuration and startup
        // classification" context (peer_tls_config.rs require_same_dir_paths).
        // `--cluster-name` is supplied so classification passes and the
        // material check is the failure that surfaces; a pgwire verifier
        // error or any earlier rejection would not produce this context, so
        // the cell proves the snapshot gate was passed.
        const strictJoinDir = join(tmpRoot, "strict-join");
        const strictJoin = await execFileAsync(
          nodeBinary,
          [
            "--node-id=3",
            "--join",
            "--data-dir",
            strictJoinDir,
            "--initial-peers",
            "0=127.0.0.1:1,1=127.0.0.1:2,2=127.0.0.1:3",
            "--peer-tls-mode=strict",
            "--cluster-name",
            "prod",
            "--raft-snapshots=on",
            "--pgwire-verifier-file",
            pgRun.verifierFile
          ],
          { timeout: 10_000 }
        ).catch((error: unknown) => error);
        expect(strictJoin).toMatchObject({ code: expect.any(Number) });
        const strictStderr = String((strictJoin as { stderr?: unknown }).stderr ?? "");
        expect(strictStderr).not.toContain("OPENDB_RAFT_SNAPSHOTS=on is accepted only");
        expect(strictStderr).toContain(
          "validate peer TLS configuration and startup classification"
        );
        expect(strictStderr).toContain(
          "OPENDB_PEER_TLS_CERT is required when OPENDB_PEER_TLS_MODE is not off"
        );
        expect(existsSync(strictJoinDir)).toBe(false);
      } finally {
        pgRun.cleanup();
      }
    },
    45_000
  );

  it(
    "runs a 3-node genesis cluster with a 4th --join node on ephemeral ports without self-initializing the joiner",
    async () => {
      assertNodeBinaryExists();
      const pgRun = preparePgwireRun({ label: "join-cluster" });
      const tmpRoot = await mkdtemp(join(os.tmpdir(), "opendb-join-cluster-"));
      tempDirs.push(tmpRoot);

      try {
        // Allocate ephemeral ports for 3 genesis voters + 1 joining node (zero fixed ports).
        const nodes = await Promise.all(
          [0, 1, 2, 3].map(async (id) => ({
            id,
            pgwirePort: await allocateEphemeralPort(),
            healthPort: await allocateEphemeralPort(),
            adminPort: await allocateEphemeralPort(),
            internalPort: await allocateEphemeralPort(),
            dataDir: join(tmpRoot, `node-${id}`)
          }))
        );

        const genesisPeers = nodes
          .slice(0, 3)
          .map((n) => `${n.id}=127.0.0.1:${n.internalPort}`)
          .join(",");

        // Spawn the 3 genesis voters.
        for (const n of nodes.slice(0, 3)) {
          const child = spawn(
            nodeBinary,
            [
              `--node-id=${n.id}`,
              "--data-dir",
              n.dataDir,
              "--pgwire-addr",
              `127.0.0.1:${n.pgwirePort}`,
              "--health-addr",
              `127.0.0.1:${n.healthPort}`,
              "--admin-addr",
              `127.0.0.1:${n.adminPort}`,
              "--internal-addr",
              `127.0.0.1:${n.internalPort}`,
              "--advertise-addr",
              `127.0.0.1:${n.internalPort}`,
              "--initial-peers",
              genesisPeers,
              "--bootstrap-node-id=0",
              "--peer-tls-mode=off",
              "--pgwire-verifier-file",
              pgRun.verifierFile
            ],
            { cwd: repoRoot, stdio: ["ignore", "pipe", "pipe"] }
          );
          spawnedChildren.push(child);
        }

        // Helper: find the current Ready leader among the 3 genesis voters and
        // run a SQL statement list against it, tolerating leader changes under load.
        const findLeader = async () => {
          for (const n of nodes.slice(0, 3)) {
            try {
              const res = await fetch(`http://127.0.0.1:${n.healthPort}/ready`);
              if (res.status === 200) {
                return n;
              }
            } catch {
              // node starting up
            }
          }
          throw new Error("no genesis leader ready yet");
        };

        const runOnCurrentLeader = async (statements: string[]) => {
          const leader = await findLeader();
          const client = new Client({
            host: "127.0.0.1",
            port: leader.pgwirePort,
            user: pgRun.user,
            password: pgRun.password,
            database: "postgres",
            connectionTimeoutMillis: 5_000,
            query_timeout: 10_000
          });
          await client.connect();
          try {
            const outputs: Array<{ rows: Record<string, unknown>[] }> = [];
            for (const sql of statements) {
              try {
                const res = await client.query(sql);
                outputs.push({ rows: res.rows as Record<string, unknown>[] });
              } catch (err) {
                const msg = err instanceof Error ? err.message : String(err);
                if (msg.includes("already exists") || msg.includes("duplicate key")) {
                  outputs.push({ rows: [] });
                } else {
                  throw err;
                }
              }
            }
            return outputs;
          } finally {
            await client.end().catch(() => {});
          }
        };

        // Execute SQL writes through whichever genesis voter is currently leader.
        await pollUntil("genesis leader bootstrapped and serves SQL", 20_000, 100, async () => {
          await runOnCurrentLeader([
            "CREATE TABLE join_ts_check (id INT PRIMARY KEY, label TEXT)",
            "INSERT INTO join_ts_check VALUES (1, 'genesis-ok')"
          ]);
        });

        // Spawn the 4th node with `--join` and the existing 3-peer genesis list
        // (self id 3 is NOT in `--initial-peers`).
        const joiner = nodes[3]!;
        const joinChild = spawn(
          nodeBinary,
          [
            `--node-id=${joiner.id}`,
            "--join",
            "--data-dir",
            joiner.dataDir,
            "--pgwire-addr",
            `127.0.0.1:${joiner.pgwirePort}`,
            "--health-addr",
            `127.0.0.1:${joiner.healthPort}`,
            "--admin-addr",
            `127.0.0.1:${joiner.adminPort}`,
            "--internal-addr",
            `127.0.0.1:${joiner.internalPort}`,
            "--advertise-addr",
            `127.0.0.1:${joiner.internalPort}`,
            "--initial-peers",
            genesisPeers,
            "--peer-tls-mode=off",
            "--pgwire-verifier-file",
            pgRun.verifierFile
          ],
          { cwd: repoRoot, stdio: ["ignore", "pipe", "pipe"] }
        );
        spawnedChildren.push(joinChild);

        // Verify the joiner serves /healthz 200, /ready 503, and /status with
        // unfinalized empty membership and no raft-state.json / latch written.
        const joinStatus = await pollUntil("joiner /status responds", 15_000, 100, async () => {
          const healthz = await fetch(`http://127.0.0.1:${joiner.healthPort}/healthz`);
          if (healthz.status !== 200) {
            throw new Error(`/healthz returned ${healthz.status}`);
          }
          const statusRes = await fetch(`http://127.0.0.1:${joiner.healthPort}/status`);
          if (statusRes.status !== 200) {
            throw new Error(`/status returned ${statusRes.status}`);
          }
          return (await statusRes.json()) as NodeStatusPayload;
        });

        const readyRes = await fetch(`http://127.0.0.1:${joiner.healthPort}/ready`);
        expect(readyRes.status).toBe(503);
        expect(joinStatus.rootDescriptorKnown).toBe(false);
        expect(joinStatus.snapshotCluster?.finalized).toBe(false);
        expect(joinStatus.snapshotCluster?.buildActive).toBe(false);
        expect(joinStatus.snapshotCluster?.confirmedVoters).toEqual([]);
        expect(joinStatus.snapshotCluster?.peers).toEqual([]);
        expect(
          existsSync(join(joiner.dataDir, "root-range", "snapshot-cluster-version.json"))
        ).toBe(false);
        expect(existsSync(join(joiner.dataDir, "root-range", "raft-state.json"))).toBe(false);

        // Verify the 3-node genesis cluster still serves SQL cleanly.
        const selectRes = await pollUntil("genesis cluster serves SELECT", 15_000, 100, async () => {
          return await runOnCurrentLeader([
            "SELECT label FROM join_ts_check WHERE id = 1"
          ]);
        });
        expect(JSON.stringify(selectRes[0]?.rows ?? [])).toContain("genesis-ok");
      } finally {
        pgRun.cleanup();
      }
    },
    120_000
  );
});
