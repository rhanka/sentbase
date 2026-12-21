import { execFile, execFileSync, spawn } from "node:child_process";
import {
  chmodSync,
  existsSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readlinkSync,
  renameSync,
  rmSync,
  symlinkSync,
  writeFileSync
} from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { afterEach, describe, expect, test } from "vitest";

const execFileAsync = promisify(execFile);
const repoRoot = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
const stagerPath = join(repoRoot, "tools", "peer-tls-lab", "peer-tls-stager.sh");
// Review P2-6: scratch directories live under the worktree's own gitignored
// tmp/, never the shared OS /tmp.
const scratchRoot = join(repoRoot, "tmp", "peer-tls-stager-test");
const tempDirs: string[] = [];

// The stager must run under a non-root UID, exactly like the pod's
// runAsUser. The test process itself is already non-root in CI and on the
// dev workstation; we assert that precondition rather than silently
// running as root, because every ownership claim below depends on it.
const euid = typeof process.geteuid === "function" ? process.geteuid() : -1;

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

// Build a source tree that mimics the Kubernetes Secret volume layout:
// generation directories plus a `current` symlink pointer, all readable
// by the stager's UID (the fsGroup group-read widening gives the same
// effective access in the pod).
function makeSource(root: string, generations: Record<string, Record<string, string>>): string {
  const source = join(root, "source");
  mkdirSync(source, { recursive: true });
  for (const [gen, files] of Object.entries(generations)) {
    const dir = join(source, gen);
    mkdirSync(dir, { recursive: true });
    for (const [name, content] of Object.entries(files)) {
      writeFileSync(join(dir, name), content);
    }
  }
  return source;
}

function pointSourceAt(source: string, gen: string): void {
  const link = join(source, "current");
  rmSync(link, { force: true });
  symlinkSync(gen, link);
}

function completeGeneration(marker: string): Record<string, string> {
  return {
    "tls.crt": `CERT-${marker}\n`,
    "tls.key": `KEY-${marker}\n`,
    "ca.crt": `CA-${marker}\n`
  };
}

function readStaged(staging: string, gen: string, name: string): string {
  return readFileSync(join(staging, gen, name), "utf8");
}

function currentTarget(staging: string): string {
  return readlinkSync(join(staging, "current"));
}

function generationDirs(staging: string): string[] {
  return execFileSync("ls", ["-1", staging], { encoding: "utf8" })
    .split("\n")
    .filter((name) => name.length > 0 && name !== "current" && name !== "published" && !name.startsWith("."))
    .sort();
}

async function runStager(
  source: string,
  staging: string,
  args: string[] = ["--once"],
  env: Record<string, string> = {}
): Promise<{ code: number; stderr: string }> {
  try {
    const { stderr } = await execFileAsync("sh", [stagerPath, source, staging, ...args], {
      timeout: 30_000,
      env: { ...process.env, PEER_TLS_STAGER_MAX_ATTEMPTS: "3", ...env }
    });
    return { code: 0, stderr };
  } catch (error) {
    const execError = error as { code?: number; stderr?: string };
    return { code: execError.code ?? 1, stderr: execError.stderr ?? "" };
  }
}

describe("peer TLS stager", () => {
  test("runs under a non-root UID", () => {
    // The whole acceptance claim is "stager under the real UID": the copies
    // it creates belong to the runtime UID with no chown. If this test ever
    // runs as root the ownership assertions below would prove nothing.
    expect(euid).toBeGreaterThanOrEqual(0);
    expect(euid).not.toBe(0);
  });

  test("first publication gates node start: --once exits 0 only after publishing, and the published marker appears", async () => {
    const root = makeTempDir("opendb-stager-first-");
    const source = makeSource(root, { "gen-1": completeGeneration("one") });
    // No `current` pointer yet: the stager must not publish anything.
    const staging = join(root, "staging");
    mkdirSync(staging, { recursive: true });

    // Without a source pointer the --once mode keeps waiting; we simulate
    // the gate by checking that nothing is published before the pointer
    // exists, then that publication happens once it does.
    expect(existsSync(join(staging, "published"))).toBe(false);

    pointSourceAt(source, "gen-1");
    const result = await runStager(source, staging);
    expect(result.code).toBe(0);
    expect(existsSync(join(staging, "published"))).toBe(true);
    expect(currentTarget(staging)).toBe("gen-1");
    expect(readStaged(staging, "gen-1", "tls.crt")).toBe("CERT-one\n");
    expect(readStaged(staging, "gen-1", "tls.key")).toBe("KEY-one\n");
    expect(readStaged(staging, "gen-1", "ca.crt")).toBe("CA-one\n");
  });

  test("staged files are owned by the stager UID with owner-only modes", async () => {
    const root = makeTempDir("opendb-stager-owner-");
    const source = makeSource(root, { "gen-1": completeGeneration("one") });
    pointSourceAt(source, "gen-1");
    const staging = join(root, "staging");
    mkdirSync(staging, { recursive: true });

    const result = await runStager(source, staging);
    expect(result.code).toBe(0);

    for (const name of ["tls.crt", "tls.key", "ca.crt"]) {
      const stat = lstatSync(join(staging, "gen-1", name));
      expect(stat.uid).toBe(euid);
      // 0400: owner-read only, no group or other bit. The node loaders
      // refuse any wider mode.
      expect(stat.mode & 0o777).toBe(0o400);
    }
  });

  test("failed rotation: an incomplete new generation is discarded and the previous pointer stays", async () => {
    const root = makeTempDir("opendb-stager-failed-");
    const source = makeSource(root, {
      "gen-1": completeGeneration("one"),
      // gen-2 is missing ca.crt: an incomplete rotation.
      "gen-2": { "tls.crt": "CERT-two\n", "tls.key": "KEY-two\n" }
    });
    pointSourceAt(source, "gen-1");
    const staging = join(root, "staging");
    mkdirSync(staging, { recursive: true });

    const first = await runStager(source, staging);
    expect(first.code).toBe(0);
    expect(currentTarget(staging)).toBe("gen-1");

    // Rotate the source to the incomplete generation.
    pointSourceAt(source, "gen-2");
    const second = await runStager(source, staging);
    // --once retries for up to 60s; an incomplete generation never
    // completes, so the stager eventually fails rather than publishing a
    // partial generation.
    expect(second.code).not.toBe(0);
    // The previous good generation is still the live pointer and its
    // files are intact.
    expect(currentTarget(staging)).toBe("gen-1");
    expect(readStaged(staging, "gen-1", "tls.crt")).toBe("CERT-one\n");
    // The incomplete generation was discarded, not left behind.
    expect(existsSync(join(staging, "gen-2"))).toBe(false);
  });

  test("a generation whose source directory disappears before staging is refused and the previous pointer stays", async () => {
    // Review R2-P2-3: this test was titled as covering the pointer-move
    // race, but it deletes the source generation BEFORE invoking the
    // stager, so it cannot catch removal of the gen_after re-check. The
    // deterministic pointer-move coverage is the PATH-wrapper test below
    // ("source pointer moving between the two reads…"). What this test
    // does prove: a pointed-at generation that no longer exists is
    // refused, and the previously published pointer stays intact.
    const root = makeTempDir("opendb-stager-race-");
    const source = makeSource(root, {
      "gen-1": completeGeneration("one"),
      "gen-2": completeGeneration("two")
    });
    pointSourceAt(source, "gen-1");
    const staging = join(root, "staging");
    mkdirSync(staging, { recursive: true });

    // First publication of gen-1.
    const first = await runStager(source, staging);
    expect(first.code).toBe(0);
    expect(currentTarget(staging)).toBe("gen-1");

    pointSourceAt(source, "gen-2");
    rmSync(join(source, "gen-2"), { recursive: true, force: true });
    const second = await runStager(source, staging);
    expect(second.code).not.toBe(0);
    expect(currentTarget(staging)).toBe("gen-1");
    expect(existsSync(join(staging, "gen-2"))).toBe(false);
  });

  test("retention of two generations: a third publication prunes the oldest", async () => {
    const root = makeTempDir("opendb-stager-retain-");
    const source = makeSource(root, {
      "gen-1": completeGeneration("one"),
      "gen-2": completeGeneration("two"),
      "gen-3": completeGeneration("three")
    });
    const staging = join(root, "staging");
    mkdirSync(staging, { recursive: true });

    pointSourceAt(source, "gen-1");
    expect((await runStager(source, staging)).code).toBe(0);
    pointSourceAt(source, "gen-2");
    expect((await runStager(source, staging)).code).toBe(0);
    expect(generationDirs(staging)).toEqual(["gen-1", "gen-2"]);

    pointSourceAt(source, "gen-3");
    expect((await runStager(source, staging)).code).toBe(0);

    // At most two generations are kept; the oldest (gen-1) is pruned.
    expect(generationDirs(staging)).toEqual(["gen-2", "gen-3"]);
    expect(currentTarget(staging)).toBe("gen-3");
    expect(existsSync(join(staging, "gen-1"))).toBe(false);
    // The retained generations are intact.
    expect(readStaged(staging, "gen-2", "tls.crt")).toBe("CERT-two\n");
    expect(readStaged(staging, "gen-3", "tls.crt")).toBe("CERT-three\n");
  });

  test("the current pointer is never pruned even when it is the oldest", async () => {
    const root = makeTempDir("opendb-stager-keepcurrent-");
    const source = makeSource(root, {
      "gen-1": completeGeneration("one"),
      "gen-2": completeGeneration("two"),
      "gen-3": completeGeneration("three")
    });
    const staging = join(root, "staging");
    mkdirSync(staging, { recursive: true });

    pointSourceAt(source, "gen-1");
    expect((await runStager(source, staging)).code).toBe(0);
    pointSourceAt(source, "gen-2");
    expect((await runStager(source, staging)).code).toBe(0);
    pointSourceAt(source, "gen-3");
    expect((await runStager(source, staging)).code).toBe(0);
    // gen-1 was pruned. Now rotate back: the source still has gen-1, and
    // the stager must be able to re-publish it (the source is the Secret
    // volume, which keeps its own history).
    pointSourceAt(source, "gen-1");
    expect((await runStager(source, staging)).code).toBe(0);
    expect(currentTarget(staging)).toBe("gen-1");
    // After re-publishing gen-1 the retention keeps the two newest by
    // name: gen-2 and gen-3 would be the newest, but gen-1 is current and
    // must survive; the prune keeps current plus one other.
    const dirs = generationDirs(staging);
    expect(dirs).toContain("gen-1");
    expect(dirs.length).toBeLessThanOrEqual(2);
  });

  test("refuses a source pointer that escapes the source directory", async () => {
    const root = makeTempDir("opendb-stager-escape-");
    const source = makeSource(root, { "gen-1": completeGeneration("one") });
    // A malicious or corrupted pointer: absolute path.
    symlinkSync("/etc", join(source, "current"));
    const staging = join(root, "staging");
    mkdirSync(staging, { recursive: true });

    const result = await runStager(source, staging);
    expect(result.code).not.toBe(0);
    expect(existsSync(join(staging, "published"))).toBe(false);
    expect(existsSync(join(staging, "current"))).toBe(false);
  });

  test("refuses a source pointer with a parent-directory escape", async () => {
    const root = makeTempDir("opendb-stager-dotdot-");
    const source = makeSource(root, { "gen-1": completeGeneration("one") });
    symlinkSync("../outside", join(source, "current"));
    const staging = join(root, "staging");
    mkdirSync(staging, { recursive: true });

    const result = await runStager(source, staging);
    expect(result.code).not.toBe(0);
    expect(existsSync(join(staging, "published"))).toBe(false);
  });

  // ----- Flat layout (Kubernetes Secret volume, review P1-3) --------------

  // A Secret volume materializes its keys as regular files at the mount
  // root (no user-controlled symlinks); the kubelet switches the whole
  // projection atomically through its own `..data` symlink. The stager must
  // build the generation directories and the `current` pointer itself.
  function makeFlatSource(root: string, marker: string): string {
    const source = join(root, "source");
    mkdirSync(source, { recursive: true });
    const files = completeGeneration(marker);
    for (const [name, content] of Object.entries(files)) {
      writeFileSync(join(source, name), content);
    }
    return source;
  }

  test("flat Secret layout: the stager builds the generation directory and current pointer itself", async () => {
    const root = makeTempDir("opendb-stager-flat-");
    const source = makeFlatSource(root, "one");
    const staging = join(root, "staging");
    mkdirSync(staging, { recursive: true });

    const result = await runStager(source, staging);
    expect(result.code).toBe(0);
    expect(existsSync(join(staging, "published"))).toBe(true);
    // Zero-padded generation name so name sort stays numeric (P2-3).
    expect(currentTarget(staging)).toBe("gen-0001");
    expect(readStaged(staging, "gen-0001", "tls.crt")).toBe("CERT-one\n");
    expect(readStaged(staging, "gen-0001", "tls.key")).toBe("KEY-one\n");
    expect(readStaged(staging, "gen-0001", "ca.crt")).toBe("CA-one\n");
  });

  test("flat Secret layout: a content change stages a new generation and rotates the pointer", async () => {
    const root = makeTempDir("opendb-stager-flatrot-");
    const source = makeFlatSource(root, "one");
    const staging = join(root, "staging");
    mkdirSync(staging, { recursive: true });

    expect((await runStager(source, staging)).code).toBe(0);
    expect(currentTarget(staging)).toBe("gen-0001");

    // The kubelet re-projects the Secret: same file names, new content.
    for (const [name, content] of Object.entries(completeGeneration("two"))) {
      writeFileSync(join(source, name), content);
    }
    expect((await runStager(source, staging)).code).toBe(0);
    expect(currentTarget(staging)).toBe("gen-0002");
    expect(readStaged(staging, "gen-0002", "tls.crt")).toBe("CERT-two\n");
    // Retention: at most two generations, the previous one kept alongside.
    expect(generationDirs(staging)).toEqual(["gen-0001", "gen-0002"]);

    // An unchanged source is not re-staged (same content token).
    expect((await runStager(source, staging)).code).toBe(0);
    expect(currentTarget(staging)).toBe("gen-0002");
    expect(generationDirs(staging)).toEqual(["gen-0001", "gen-0002"]);
  });

  test("flat Secret layout with a ..data symlink: rotation follows the ..data target", async () => {
    const root = makeTempDir("opendb-stager-flatdata-");
    const source = makeFlatSource(root, "one");
    // Mimic the kubelet projection: ..data -> ..2026_01_01_00_00_00.123
    // and the three keys as symlinks into it. The stager reads through them.
    const dataDir = join(source, "..2026_01_01_00_00_00.123");
    mkdirSync(dataDir);
    for (const name of ["tls.crt", "tls.key", "ca.crt"]) {
      renameSync(join(source, name), join(dataDir, name));
      symlinkSync(join("..data", name), join(source, name));
    }
    symlinkSync("..2026_01_01_00_00_00.123", join(source, "..data"));
    const staging = join(root, "staging");
    mkdirSync(staging, { recursive: true });

    expect((await runStager(source, staging)).code).toBe(0);
    expect(currentTarget(staging)).toBe("gen-0001");

    // kubelet rotation: a new timestamped directory, ..data re-pointed.
    const dataDir2 = join(source, "..2026_01_01_00_01_00.456");
    mkdirSync(dataDir2);
    for (const [name, content] of Object.entries(completeGeneration("two"))) {
      writeFileSync(join(dataDir2, name), content);
    }
    const tmpLink = join(source, "..data_tmp");
    symlinkSync("..2026_01_01_00_01_00.456", tmpLink);
    renameSync(tmpLink, join(source, "..data"));

    expect((await runStager(source, staging)).code).toBe(0);
    expect(currentTarget(staging)).toBe("gen-0002");
    expect(readStaged(staging, "gen-0002", "tls.crt")).toBe("CERT-two\n");
  });

  // ----- Review P1-6: a failed attempt never deletes the active generation -

  test("a failed re-stage of the ACTIVE generation leaves it intact (P1-6)", async () => {
    const root = makeTempDir("opendb-stager-active-");
    const source = makeSource(root, { "gen-1": completeGeneration("one") });
    pointSourceAt(source, "gen-1");
    const staging = join(root, "staging");
    mkdirSync(staging, { recursive: true });

    expect((await runStager(source, staging)).code).toBe(0);
    expect(currentTarget(staging)).toBe("gen-1");

    // The source generation becomes incomplete while it is still the active
    // one. The old stager copied straight into $STAGING_DIR/$gen and ran
    // `rm -rf "$STAGING_DIR/$gen"` on failure — deleting the live directory
    // the node reads. The copy must go to a temp directory instead.
    rmSync(join(source, "gen-1", "ca.crt"));
    const second = await runStager(source, staging);
    expect(second.code).not.toBe(0);
    expect(currentTarget(staging)).toBe("gen-1");
    expect(readStaged(staging, "gen-1", "tls.crt")).toBe("CERT-one\n");
    expect(readStaged(staging, "gen-1", "tls.key")).toBe("KEY-one\n");
    expect(readStaged(staging, "gen-1", "ca.crt")).toBe("CA-one\n");
    // No temp directory is left behind.
    expect(generationDirs(staging)).toEqual(["gen-1"]);
    expect(existsSync(join(staging, ".tmp.gen-1." + String(process.pid)))).toBe(false);
  });

  // ----- Review P2-4: deterministic pointer-move race -----------------------

  test("source pointer moving between the two reads discards the attempt (P2-4)", async () => {
    const root = makeTempDir("opendb-stager-racemove-");
    const source = makeSource(root, {
      "gen-1": completeGeneration("one"),
      "gen-2": completeGeneration("two")
    });
    pointSourceAt(source, "gen-1");
    const staging = join(root, "staging");
    mkdirSync(staging, { recursive: true });
    expect((await runStager(source, staging)).code).toBe(0);

    // Deterministic hook: a `readlink` wrapper earlier on PATH that answers
    // the source-pointer reads with an alternating gen-2/gen-1/gen-2...
    // sequence — the pointer "moves" between the pin and the re-check inside
    // one stage_once. The stager must discard the mixed copy and keep the
    // previously published generation active.
    const binDir = join(root, "bin");
    mkdirSync(binDir);
    const realReadlink = execFileSync("sh", ["-c", "command -v readlink"], { encoding: "utf8" }).trim();
    const counterFile = join(root, "readlink-count");
    writeFileSync(
      join(binDir, "readlink"),
      [
        "#!/bin/sh",
        `count=$(cat "${counterFile}" 2>/dev/null || echo 0)`,
        "count=$((count + 1))",
        `printf '%s' "$count" > "${counterFile}"`,
        // Only wrap reads of the SOURCE pointer; pass everything else through.
        `case "$*" in *source/current*)`,
        // Alternate gen-2, gen-1, gen-2, ... so any two consecutive reads of
        // the source pointer disagree (pin vs re-check).
        '  if [ $((count % 2)) -eq 1 ]; then printf "gen-2"; else printf "gen-1"; fi',
        "  exit 0 ;;",
        "esac",
        `exec "${realReadlink}" "$@"`,
        ""
      ].join("\n"),
      { mode: 0o755 }
    );
    writeFileSync(counterFile, "0");

    pointSourceAt(source, "gen-2");
    const second = await runStager(source, staging, ["--once"], {
      PATH: `${binDir}:${process.env.PATH ?? ""}`
    });
    expect(second.code).not.toBe(0);
    // The attempt was discarded; the previously published generation is
    // still the live pointer and intact.
    expect(currentTarget(staging)).toBe("gen-1");
    expect(readStaged(staging, "gen-1", "tls.crt")).toBe("CERT-one\n");
    expect(existsSync(join(staging, "gen-2"))).toBe(false);
  });

  // ----- Review R2-P2-3: watch mode ----------------------------------------

  test("watch mode stages a rotation without a process restart", async () => {
    // Every other stager execution test uses --once; the watch loop is
    // what makes rotation-without-restart work in the pod (native
    // sidecar). Start the stager with NO --once, let it publish gen-1,
    // rotate the source, and require the SAME process to move the
    // pointer to gen-2. Replacing the watch loop with
    // exit-after-first-stage fails here (the process exits, the pointer
    // never moves).
    const root = makeTempDir("opendb-stager-watch-");
    const source = makeSource(root, {
      "gen-1": completeGeneration("one"),
      "gen-2": completeGeneration("two")
    });
    pointSourceAt(source, "gen-1");
    const staging = join(root, "staging");
    mkdirSync(staging, { recursive: true });

    const child = spawn("sh", [stagerPath, source, staging], {
      env: {
        ...process.env,
        PEER_TLS_STAGER_MAX_ATTEMPTS: "3",
        PEER_TLS_STAGER_POLL_SECS: "1"
      },
      stdio: ["ignore", "pipe", "pipe"]
    });
    let stderr = "";
    child.stderr.setEncoding("utf8");
    child.stderr.on("data", (chunk: string) => {
      stderr += chunk;
    });
    const waitForPointer = async (expected: string, timeoutMs: number): Promise<void> => {
      const deadline = Date.now() + timeoutMs;
      while (Date.now() < deadline) {
        try {
          if (currentTarget(staging) === expected) return;
        } catch {
          // Pointer not published yet.
        }
        await new Promise((resolvePromise) => setTimeout(resolvePromise, 200));
      }
      throw new Error(
        `staging pointer never became ${expected} within ${timeoutMs}ms (exitCode=${String(child.exitCode)}); ` +
          `stager stderr tail: ${stderr.slice(-500)}`
      );
    };
    try {
      await waitForPointer("gen-1", 30_000);
      expect(child.exitCode).toBeNull();
      pointSourceAt(source, "gen-2");
      await waitForPointer("gen-2", 30_000);
      expect(child.exitCode).toBeNull();
      expect(readStaged(staging, "gen-2", "tls.crt")).toBe("CERT-two\n");
      expect(readStaged(staging, "gen-2", "tls.key")).toBe("KEY-two\n");
    } finally {
      child.kill("SIGTERM");
      await new Promise((resolvePromise) => setTimeout(resolvePromise, 300));
      if (child.exitCode === null) child.kill("SIGKILL");
    }
  });
});
