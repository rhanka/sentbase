import { execFile, spawn, type ChildProcess } from "node:child_process";
import { existsSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import { dirname, join } from "node:path";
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
  LAB_CLUSTER_PREFIX,
  LAB_IMAGE_TAG,
  LAB_NAMESPACE,
  allocateEphemeralPort,
  assertIsolatedKubeconfigPath,
  buildDisposableK3dCreateArgs,
  isPvcGrowthBounded,
  renderLabManifests,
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

async function pollUntil<T>(
  label: string,
  timeoutMs: number,
  probe: () => Promise<T>
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let lastError: unknown;
  while (Date.now() < deadline) {
    try {
      return await probe();
    } catch (error) {
      lastError = error;
      await new Promise((r) => setTimeout(r, 100));
    }
  }
  throw new Error(
    `timed out waiting for ${label}: ${lastError instanceof Error ? lastError.message : String(lastError)}`
  );
}

describe("09g k3s snapshot lab isolation and non-destructive smoke guards", () => {
  it("refuses any kubeconfig path outside the worktree or under ~/.kube", () => {
    const fakeHome = "/home/tester";
    const fakeWorktree = "/home/tester/src/sentbase/tmp/raft09g";

    const ok = assertIsolatedKubeconfigPath(
      join(fakeWorktree, "tmp", "raft09g-lab", "kubeconfig"),
      fakeWorktree,
      fakeHome
    );
    expect(ok).toBe(join(fakeWorktree, "tmp", "raft09g-lab", "kubeconfig"));

    expect(() =>
      assertIsolatedKubeconfigPath(join(fakeHome, ".kube", "config"), fakeWorktree, fakeHome)
    ).toThrow(/never touch/u);
    expect(() =>
      assertIsolatedKubeconfigPath("/tmp/external-kubeconfig", fakeWorktree, fakeHome)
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

  it("builds disposable k3d args that never mutate default kubeconfig or context", () => {
    const cluster = `${LAB_CLUSTER_PREFIX}12345`;
    const args = buildDisposableK3dCreateArgs(cluster, 41234);

    expect(args).toContain("--kubeconfig-update-default=false");
    expect(args).toContain("--kubeconfig-switch-context=false");
    expect(args).toContain("127.0.0.1:41234");
    expect(kubeContextIsAllowed(`k3d-${cluster}`, false)).toBe(true);
    expect(kubeContextIsAllowed("prod-cluster-admin", false)).toBe(false);
    expect(() => buildDisposableK3dCreateArgs("prod-cluster", 41234)).toThrow(
      /disposable lab cluster name/u
    );
  });

  it("keeps make smoke-k3s non-destructive by default", () => {
    const plan = buildK3sSmokePlan(parseSmokeOptions([]));
    const rendered = plan
      .map((s) => (s.command ? `${s.description}: ${s.command.command} ${s.command.args.join(" ")}` : s.description))
      .join("\n");

    expect(rendered).toContain("non-destructive default");
    expect(rendered).not.toContain("kubectl delete pod");
    expect(rendered).not.toContain("rm -rf");
  });

  it("renders a 3-node lab StatefulSet with snapshot knobs and checks PVC growth bounds", () => {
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
  it("refuses --join without --initial-peers and refuses genesis without self before creating data dir", async () => {
    expect(existsSync(nodeBinary)).toBe(true);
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

      // D-10 gate stays enforced in join mode on non-fixture builds.
      const gatedJoinDir = join(tmpRoot, "gated-join");
      await expect(
        execFileAsync(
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
        )
      ).rejects.toMatchObject({
        stderr: expect.stringContaining("OPENDB_RAFT_SNAPSHOTS=on")
      });
      expect(existsSync(gatedJoinDir)).toBe(false);
    } finally {
      pgRun.cleanup();
    }
  });

  it("runs a 3-node genesis cluster with a 4th --join node on ephemeral ports without self-initializing the joiner", async () => {
    expect(existsSync(nodeBinary)).toBe(true);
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
      await pollUntil("genesis leader bootstrapped and serves SQL", 20_000, async () => {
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
          "--pgwire-verifier-file",
          pgRun.verifierFile
        ],
        { cwd: repoRoot, stdio: ["ignore", "pipe", "pipe"] }
      );
      spawnedChildren.push(joinChild);

      // Verify the joiner serves /healthz 200, /ready 503, and /status with
      // unfinalized empty membership and no raft-state.json / latch written.
      const joinStatus = await pollUntil("joiner /status responds", 15_000, async () => {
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
      const selectRes = await pollUntil("genesis cluster serves SELECT", 15_000, async () => {
        return await runOnCurrentLeader([
          "SELECT label FROM join_ts_check WHERE id = 1"
        ]);
      });
      expect(JSON.stringify(selectRes[0]?.rows ?? [])).toContain("genesis-ok");
    } finally {
      pgRun.cleanup();
    }
  });
});
