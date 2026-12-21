import { execFile } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { afterEach, describe, expect, test } from "vitest";

const execFileAsync = promisify(execFile);
const repoRoot = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
const labPath = join(repoRoot, "tools", "peer-tls-lab", "lab.ts");
const tsxBin = join(repoRoot, "node_modules", ".bin", process.platform === "win32" ? "tsx.cmd" : "tsx");
// Review P2-6: scratch directories live under the worktree's own gitignored
// tmp/, never the shared OS /tmp.
const scratchRoot = join(repoRoot, "tmp", "peer-tls-lab-test");
const tempDirs: string[] = [];

function makeTempDir(prefix: string): string {
  mkdirSync(scratchRoot, { recursive: true });
  const dir = mkdtempSync(join(scratchRoot, prefix));
  tempDirs.push(dir);
  return dir;
}

afterEach(() => {
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

async function runLabStatus(env: Record<string, string>): Promise<{ code: number; stdout: string; stderr: string }> {
  try {
    const { stdout, stderr } = await execFileAsync(
      tsxBin,
      ["--conditions=@sentropic/source", labPath, "status"],
      {
        cwd: repoRoot,
        env: { ...process.env, ...env },
        timeout: 15_000
      }
    );
    return { code: 0, stdout, stderr };
  } catch (error) {
    const execError = error as { code?: number; stdout?: string; stderr?: string };
    return {
      code: execError.code ?? 1,
      stdout: execError.stdout ?? "",
      stderr: execError.stderr ?? ""
    };
  }
}

describe("peer TLS lab KUBECONFIG safety guards", () => {
  test("refuses when KUBECONFIG is unset", async () => {
    const env = { ...process.env };
    delete env.KUBECONFIG;
    const result = await runLabStatus(env as Record<string, string>);
    expect(result.code).not.toBe(0);
    expect(result.stdout + result.stderr).toContain("KUBECONFIG is unset");
  });

  test("refuses when KUBECONFIG points outside the worktree", async () => {
    // This fixture genuinely needs an outside-worktree path (the guard
    // under test refuses exactly those); like the symlink-escape fixture
    // below it uses the OS temp dir by necessity — it is test fixture
    // data, not lab scratch or log output (P2-6 concerns the latter).
    const outsideDir = mkdtempSync(join(tmpdir(), "opendb-lab-outside-"));
    tempDirs.push(outsideDir);
    const outsideKubeconfig = join(outsideDir, "kubeconfig");
    writeFileSync(outsideKubeconfig, "apiVersion: v1\n");

    const result = await runLabStatus({ KUBECONFIG: outsideKubeconfig });
    expect(result.code).not.toBe(0);
    expect(result.stdout + result.stderr).toContain("outside this worktree");
  });

  test("refuses a symlink inside the worktree that points outside it (P2-1)", async () => {
    // resolve() alone would pass the containment check on the symlink's
    // own path; realpathSync must resolve the chain and refuse. The target
    // must genuinely live outside the worktree — this one fixture uses the
    // OS temp dir by necessity (a guard test for outside-worktree paths
    // needs an outside-worktree path); it is test fixture data, not lab
    // scratch or log output (P2-6 concerns the latter).
    const outsideDir = mkdtempSync(join(tmpdir(), "opendb-lab-outside-target-"));
    tempDirs.push(outsideDir);
    const outsideKubeconfig = join(outsideDir, "kubeconfig");
    writeFileSync(outsideKubeconfig, "apiVersion: v1\n");
    const insideDir = join(repoRoot, "tmp", "peer-tls-lab");
    mkdirSync(insideDir, { recursive: true });
    const linkPath = join(insideDir, "symlink-kubeconfig");
    rmSync(linkPath, { force: true });
    symlinkSync(outsideKubeconfig, linkPath);
    tempDirs.push(linkPath);

    const result = await runLabStatus({ KUBECONFIG: linkPath });
    expect(result.code).not.toBe(0);
    expect(result.stdout + result.stderr).toContain("outside this worktree");
  });

  test("refuses when KUBECONFIG points to a non-existent file inside the worktree", async () => {
    const result = await runLabStatus({
      KUBECONFIG: join(repoRoot, "tmp", "peer-tls-lab", "nonexistent-kubeconfig")
    });
    expect(result.code).not.toBe(0);
    expect(result.stdout + result.stderr).toContain("does not exist");
  });

  test("refuses when the current context does not match the lab cluster name", async () => {
    // Create a fake kubeconfig inside the worktree with a different context.
    const labDir = join(repoRoot, "tmp", "peer-tls-lab");
    mkdirSync(labDir, { recursive: true });
    const fakeKubeconfig = join(labDir, "test-kubeconfig");
    writeFileSync(
      fakeKubeconfig,
      [
        "apiVersion: v1",
        "kind: Config",
        "current-context: some-other-context",
        "contexts:",
        "  - name: some-other-context",
        "    context:",
        "      cluster: some-other-cluster",
        "      user: some-user",
        "clusters:",
        "  - name: some-other-cluster",
        "    cluster:",
        "      server: https://127.0.0.1:6443",
        "users:",
        "  - name: some-user",
        "    user: {}"
      ].join("\n")
    );
    tempDirs.push(labDir);

    const result = await runLabStatus({ KUBECONFIG: fakeKubeconfig });
    expect(result.code).not.toBe(0);
    expect(result.stdout + result.stderr).toContain("current context");
  });

  test("refuses to run 'up' when KUBECONFIG is unset", async () => {
    const env = { ...process.env };
    delete env.KUBECONFIG;
    try {
      await execFileAsync(
        tsxBin,
        ["--conditions=@sentropic/source", labPath, "run"],
        {
          cwd: repoRoot,
          env,
          timeout: 15_000
        }
      );
      expect.unreachable("should have refused");
    } catch (error) {
      const execError = error as { code?: number; stderr?: string; stdout?: string };
      expect(execError.code).not.toBe(0);
      const output = (execError.stdout ?? "") + (execError.stderr ?? "");
      expect(output).toContain("KUBECONFIG is unset");
    }
  });
});
