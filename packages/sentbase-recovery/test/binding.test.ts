import { createHash } from "node:crypto";
import { mkdirSync, mkdtempSync, realpathSync, renameSync, rmSync, symlinkSync, writeFileSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import {
  BinaryBindingError,
  assertDockerTransportAllowed,
  bindOrRefuse,
  bindingFor,
  BindingRegistryError,
  FileBinaryResolver,
  hashFile,
  isIntegrityRefusal,
  NO_REGISTRY,
  parseMode,
  readBakedManifest,
  readBinaryRegistry,
  runningPlatform,
  type BinaryRegistry,
  mountOf,
  type ImmutabilityProbe,
} from "../src/binding.js";

/**
 * The runner executes exactly the bytes whose digest is pinned. These tests use real files under a
 * throw-away directory so the symlink, the in-place rewrite and the rename are the operating system's, not a
 * mock's: a mock cannot show that `realpath` was resolved before hashing.
 */

const workspaces: string[] = [];

function workspace(): string {
  const dir = mkdtempSync(join(tmpdir(), "sentbase-binding-"));
  workspaces.push(dir);
  return dir;
}

/** A fake executable: 2 MiB of deterministic bytes with the execute bit, so the stream is exercised. */
function fakeBinary(dir: string, name = "s5cmd", filler = 0x41): string {
  const path = join(dir, name);
  const bytes = Buffer.alloc(2 * 1024 * 1024 + 7, filler);
  writeFileSync(path, bytes, { mode: 0o755 });
  return path;
}

const digestOf = (path: string): string => createHash("sha256").update(readFileSync(path)).digest("hex");

afterEach(() => {
  for (const dir of workspaces.splice(0)) rmSync(dir, { recursive: true, force: true });
});

describe("hashFile", () => {
  it("streams the whole file and reports its byte count", async () => {
    const dir = workspace();
    const path = fakeBinary(dir);
    const result = await hashFile(path);
    expect(result.sha256).toMatch(/^[0-9a-f]{64}$/);
    expect(result.bytes).toBe(2 * 1024 * 1024 + 7);
  });
});

describe("readBinaryRegistry", () => {
  it("maps each release entry to its artefact digest and platform", () => {
    const dir = workspace();
    const path = join(dir, "binaries.json");
    writeFileSync(
      path,
      JSON.stringify({
        platform: "linux/amd64",
        binaries: [
          { id: "s5cmd", scope: "release", url: "https://example.test/s5cmd_2.3.0_Linux-64bit.tar.gz", sha256: "a".repeat(64) },
          { id: "labtool", scope: "lab-only", url: "https://example.test/labtool", sha256: "b".repeat(64) },
        ],
      }),
    );
    const registry = readBinaryRegistry(path);
    expect(registry.platform).toBe("linux/amd64");
    expect(registry.entries.map((entry) => entry.id)).toEqual(["s5cmd", "labtool"]);
    const s5cmd = registry.entries.find((entry) => entry.id === "s5cmd")!;
    expect(s5cmd.scope).toBe("release");
    // An archive digest is not an executable digest: the entry says so instead of pretending.
    expect(s5cmd.executableSha256).toBeNull();
  });

  it("keeps an executable digest when the artefact is not an archive", () => {
    const dir = workspace();
    const path = join(dir, "binaries.json");
    writeFileSync(
      path,
      JSON.stringify({
        platform: "linux/amd64",
        binaries: [{ id: "kubectl", scope: "release", url: "https://example.test/bin/linux/amd64/kubectl", sha256: "c".repeat(64) }],
      }),
    );
    const registry = readBinaryRegistry(path);
    expect(registry.entries[0]!.executableSha256).toBe("c".repeat(64));
  });

  it("refuses a malformed registry instead of reading it as empty", () => {
    const dir = workspace();
    const path = join(dir, "binaries.json");
    writeFileSync(path, JSON.stringify({ platform: "linux/amd64", binaries: [{ id: "s5cmd", scope: "release" }] }));
    expect(() => readBinaryRegistry(path)).toThrow(BindingRegistryError);
  });
});

const registryFor = (id: string, sha256: string): BinaryRegistry => ({
  platform: "linux/amd64",
  entries: [{ id, sha256, executableSha256: sha256, scope: "release", url: "https://example.test/x" }],
});

describe("bindingFor", () => {
  it("hashes the configured path and accepts the pinned bytes", async () => {
    const dir = workspace();
    const path = fakeBinary(dir);
    const pin = digestOf(path);
    const binding = bindingFor({ mode: "lab", name: "s5cmd", path, platform: "linux/amd64" }, registryFor("s5cmd", pin));
    const file = await binding.file();
    expect(file).toBe(realpathSync(path));
    expect(binding.bound()).toEqual({ name: "s5cmd", path: realpathSync(path), sha256: pin, bytes: 2 * 1024 * 1024 + 7 });
  });

  it("refuses a digest that is not the pin and names the binary, the path and both digests", async () => {
    const dir = workspace();
    const path = fakeBinary(dir);
    const pin = "0".repeat(64);
    const binding = bindingFor({ mode: "lab", name: "s5cmd", path, platform: "linux/amd64" }, registryFor("s5cmd", pin));
    const attempt = binding.file();
    await expect(attempt).rejects.toBeInstanceOf(BinaryBindingError);
    await expect(attempt).rejects.toThrow(/s5cmd/);
    await expect(attempt).rejects.toThrow(new RegExp(realpathSync(path).replace(/[.*+?^${}()|[\]\\]/g, "\\$&")));
    await expect(attempt).rejects.toThrow(new RegExp(`sha256:${pin}`));
    await expect(attempt).rejects.toThrow(/sha256:[0-9a-f]{64}/);
    expect(binding.bound()).toBeNull();
  });

  it("refuses when no pin covers the binary on the running platform", async () => {
    const dir = workspace();
    const path = fakeBinary(dir);
    // A missing pin is a configuration fact: the binding refuses when it is built, before any execution.
    expect(() =>
      bindingFor({ mode: "lab", name: "s5cmd", path, platform: "linux/arm64" }, registryFor("s5cmd", digestOf(path))),
    ).toThrow(/no pin for platform linux\/arm64/);
    expect(() =>
      bindingFor({ mode: "lab", name: "s5cmd", path, platform: "linux/arm64" }, registryFor("s5cmd", digestOf(path))),
    ).toThrow(/binaries\.s5cmd\.sha256/);
  });

  it("refuses when the registry is absent and the config carries no explicit digest", async () => {
    const dir = workspace();
    const path = fakeBinary(dir);
    expect(() => bindingFor({ mode: "lab", name: "kubectl", path, platform: "linux/amd64" }, NO_REGISTRY)).toThrow(
      /binary kubectl refused: no pin for platform linux\/amd64/,
    );
  });

  it("takes the config digest over the registry in lab mode, which is the only mode a config pin reaches", async () => {
    const dir = workspace();
    const path = fakeBinary(dir);
    const binding = bindingFor(
      { mode: "lab", name: "s5cmd", path, platform: "linux/amd64", sha256: digestOf(path) },
      registryFor("s5cmd", "1".repeat(64)),
    );
    await expect(binding.file()).resolves.toBe(realpathSync(path));
  });

  it("refuses a relative path, a missing file and a non-executable file", async () => {
    const dir = workspace();
    const path = fakeBinary(dir);
    const relative = bindingFor({ mode: "lab", name: "s5cmd", path: "s5cmd", platform: "linux/amd64", sha256: digestOf(path) }, NO_REGISTRY);
    await expect(relative.file()).rejects.toThrow(/must be an absolute path/);

    const absent = bindingFor({ mode: "lab", name: "s5cmd", path: join(dir, "absent"), platform: "linux/amd64", sha256: digestOf(path) }, NO_REGISTRY);
    await expect(absent.file()).rejects.toThrow(/cannot be read/);

    const plain = join(dir, "plain");
    writeFileSync(plain, "not executable", { mode: 0o644 });
    const notExecutable = bindingFor({ mode: "lab", name: "s5cmd", path: plain, platform: "linux/amd64", sha256: digestOf(plain) }, NO_REGISTRY);
    await expect(notExecutable.file()).rejects.toThrow(/is not executable/);
  });

  it("gives a missing, non-regular or non-executable bound file kind integrity, so terminal handlers see it", async () => {
    const dir = workspace();
    const path = fakeBinary(dir);
    const absent = bindingFor({ mode: "lab", name: "s5cmd", path: join(dir, "absent"), platform: "linux/amd64", sha256: digestOf(path) }, NO_REGISTRY);
    const absentAttempt = absent.file();
    await expect(absentAttempt).rejects.toMatchObject({ kind: "integrity" });
    await expect(
      absentAttempt.catch((error: unknown) => {
        if (!isIntegrityRefusal(error)) throw new Error("not an integrity refusal");
      }),
    ).resolves.toBeUndefined();

    const plain = join(dir, "plain");
    writeFileSync(plain, "not executable", { mode: 0o644 });
    const notExecutable = bindingFor({ mode: "lab", name: "s5cmd", path: plain, platform: "linux/amd64", sha256: digestOf(plain) }, NO_REGISTRY);
    await expect(notExecutable.file()).rejects.toMatchObject({ kind: "integrity" });

    const directory = bindingFor({ mode: "lab", name: "s5cmd", path: dir, platform: "linux/amd64", sha256: digestOf(path) }, NO_REGISTRY);
    const directoryAttempt = directory.file();
    await expect(directoryAttempt).rejects.toThrow(/not a regular file/);
    await expect(directoryAttempt).rejects.toMatchObject({ kind: "integrity" });
  });

  it("refuses a swapped target behind a symlink after the first binding", async () => {
    const dir = workspace();
    const good = fakeBinary(dir, "s5cmd-real");
    const bad = fakeBinary(dir, "s5cmd-evil", 0x42);
    const link = join(dir, "s5cmd");
    symlinkSync(good, link);
    const binding = bindingFor({ mode: "lab", name: "s5cmd", path: link, platform: "linux/amd64", sha256: digestOf(good) }, NO_REGISTRY);
    await expect(binding.file()).resolves.toBe(realpathSync(good));

    // The symlink now points at different bytes: the next execution must re-hash and refuse.
    rmSync(link);
    symlinkSync(bad, link);
    await expect(binding.file()).rejects.toThrow(/does not match the pinned/);
    await expect(binding.file()).rejects.toThrow(new RegExp(digestOf(bad)));
  });

  it("refuses an in-place rewrite that keeps the path and the size", async () => {
    const dir = workspace();
    const path = fakeBinary(dir);
    const binding = bindingFor({ mode: "lab", name: "s5cmd", path, platform: "linux/amd64", sha256: digestOf(path) }, NO_REGISTRY);
    await expect(binding.file()).resolves.toBe(realpathSync(path));

    // Same inode, same length, different bytes: only the hash or the ctime can see this.
    writeFileSync(path, Buffer.alloc(2 * 1024 * 1024 + 7, 0x42), { mode: 0o755 });
    await expect(binding.file()).rejects.toThrow(/does not match the pinned/);
  });

  it("refuses a different file moved onto the bound path", async () => {
    const dir = workspace();
    const path = fakeBinary(dir);
    const binding = bindingFor({ mode: "lab", name: "s5cmd", path, platform: "linux/amd64", sha256: digestOf(path) }, NO_REGISTRY);
    await expect(binding.file()).resolves.toBe(realpathSync(path));

    const replacement = fakeBinary(dir, "replacement", 0x43);
    renameSync(replacement, path);
    await expect(binding.file()).rejects.toThrow(/does not match the pinned/);
  });

  it("hashes before every execution, so no metadata cache can hide a rewrite", async () => {
    const dir = workspace();
    const path = fakeBinary(dir);
    let hashes = 0;
    const registry: BinaryRegistry = registryFor("s5cmd", digestOf(path));
    const binding = bindingFor({ mode: "lab", name: "s5cmd", path, platform: "linux/amd64" }, registry, {
      afterHash: () => {
        hashes += 1;
      },
    });
    // No metadata-only cache in either mode: the bytes are hashed before every execution, so a rewrite that keeps
    // the inode, the size and even the mtime cannot slip between two spawns.
    await binding.file();
    await binding.file();
    await binding.file();
    expect(hashes).toBe(3);
    writeFileSync(path, Buffer.alloc(2 * 1024 * 1024 + 7, 0x42), { mode: 0o755 });
    await expect(binding.file()).rejects.toThrow(/does not match the pinned/);
    expect(hashes).toBe(4);
  });
});

describe("FileBinaryResolver", () => {
  it("binds a config binary and defaults the platform to the running one", async () => {
    const dir = workspace();
    const path = fakeBinary(dir);
    const resolver = new FileBinaryResolver({
      mode: "lab",
      binaries: { s5cmd: { path, sha256: digestOf(path) } },
      registry: NO_REGISTRY,
      platform: undefined,
    });
    const binding = resolver.binding("s5cmd");
    await expect(binding.file()).resolves.toBe(realpathSync(path));
    expect(binding.platform).toMatch(/^linux\/|^darwin\/|^win32\//);
  });

  it("defaults the path to the binary name and refuses an unbound binary the caller asked for", () => {
    const resolver = new FileBinaryResolver({
      mode: "lab",
      binaries: { kubectl: { sha256: "d".repeat(64) } },
      registry: registryFor("kubectl", "d".repeat(64)),
      platform: "linux/amd64",
    });
    expect(resolver.configuredPath("kubectl")).toBe("kubectl");
    expect(() => resolver.binding("s5cmd")).toThrow(/no pin|not configured/);
  });

  it("reports a registry it could not read instead of silently unbinding every binary", async () => {
    const dir = workspace();
    const path = fakeBinary(dir);
    const resolver = new FileBinaryResolver({
      mode: "lab",
      binaries: { s5cmd: { path, sha256: digestOf(path) } },
      registry: NO_REGISTRY,
      registryError: "tools/admission/binaries.json: unexpected end of JSON input",
      platform: "linux/amd64",
    });
    // The explicit config digest still binds, and the unreadable registry is surfaced by doctor, not hidden.
    await expect(resolver.binding("s5cmd").file()).resolves.toBe(realpathSync(path));
    expect(resolver.registryError).toMatch(/unexpected end of JSON input/);
  });
});

/**
 * Two modes, and only two (BRANCH.md "Two modes, and only two"; cross review round 1, P0).
 *
 * `image` is the production contract: the pins come *only* from the manifest the image baked, at the fixed
 * absolute path, and the manifest must name exactly `s5cmd` and `kubectl` with canonical absolute paths and the
 * running platform. Config pins, the cwd-relative register and `PATH` are not a lower-priority source — they are
 * not a source. `lab` is the explicit development mode, the only one that accepts a config pin, a register file
 * and the `docker` client baseline.
 */
describe("FileBinaryResolver: image mode", () => {
  const s5cmdBytes = Buffer.from("s5cmd bytes", "utf8");
  const kubectlBytes = Buffer.from("kubectl bytes", "utf8");
  const digestOfBytes = (bytes: Buffer): string => createHash("sha256").update(bytes).digest("hex");

  /** A runner image as it is installed: `/usr/local/bin/<name>` and the manifest under `root`. */
  function imageLayout(withBinaries: readonly string[] = ["s5cmd", "kubectl"]): {
    root: string;
    bin: string;
    manifest: string;
    paths: Map<string, string>;
  } {
    const dir = workspace();
    const root = join(dir, "sentbase-recovery");
    const bin = join(root, "bin");
    mkdirSync(bin, { recursive: true, mode: 0o755 });
    const paths = new Map<string, string>();
    for (const [name, bytes] of [["s5cmd", s5cmdBytes], ["kubectl", kubectlBytes]] as const) {
      if (!withBinaries.includes(name)) continue;
      const path = join(bin, name);
      writeFileSync(path, bytes, { mode: 0o755 });
      paths.set(name, path);
    }
    return { root, bin, manifest: join(root, "baked-digests.json"), paths };
  }

  /** The manifest the image writes: two entries, canonical absolute paths, the running platform. */
  function writeManifest(
    layout: ReturnType<typeof imageLayout>,
    entries: Record<string, { sha256: string; path: string } | string>,
    platform = "linux/amd64",
  ): void {
    writeFileSync(layout.manifest, JSON.stringify({ platform, binaries: entries }, null, 2));
  }

  /**
   * A probe that satisfies the immutability preconditions, for the tests about the manifest and the pins: the
   * rules themselves are exercised in the "TOCTOU" suite below, with a probe that fails one rule at a time.
   */
  const writableProbe = (overrides: Partial<ImmutabilityProbe> = {}): ImmutabilityProbe => ({
    uid: () => 1000,
    stat: () => ({ mode: 0o555, uid: 0 }),
    mountinfo: () => ["1 0 0:1 / / ro,relatime - overlay overlay ro,lowerdir=/lower"],
    ...overrides,
  });

  const imageResolver = (
    layout: ReturnType<typeof imageLayout>,
    overrides: Partial<ConstructorParameters<typeof FileBinaryResolver>[0]> = {},
  ): FileBinaryResolver =>
    new FileBinaryResolver({
      mode: "image",
      binaries: {},
      registry: NO_REGISTRY,
      platform: "linux/amd64",
      manifestPath: layout.manifest,
      immutable: writableProbe(),
      ...overrides,
    });

  it("binds both binaries the manifest names, with no config and no register", async () => {
    const layout = imageLayout();
    writeManifest(layout, {
      s5cmd: { sha256: digestOfBytes(s5cmdBytes), path: layout.paths.get("s5cmd")! },
      kubectl: { sha256: digestOfBytes(kubectlBytes), path: layout.paths.get("kubectl")! },
    });
    const resolver = imageResolver(layout);
    expect(resolver.mode).toBe("image");
    await expect(resolver.binding("s5cmd").file()).resolves.toBe(realpathSync(layout.paths.get("s5cmd")!));
    await expect(resolver.binding("kubectl").file()).resolves.toBe(realpathSync(layout.paths.get("kubectl")!));
    expect(resolver.binding("s5cmd").pin).toBe(digestOfBytes(s5cmdBytes));
  });

  it("ignores a config pin, so nothing a tenant writes re-points a baked binary", async () => {
    const layout = imageLayout();
    writeManifest(layout, {
      s5cmd: { sha256: digestOfBytes(s5cmdBytes), path: layout.paths.get("s5cmd")! },
      kubectl: { sha256: digestOfBytes(kubectlBytes), path: layout.paths.get("kubectl")! },
    });
    // The tenant names another file with its own, correct, digest: image mode does not read that block.
    const elsewhere = fakeBinary(workspace(), "s5cmd", 0x42);
    const resolver = imageResolver(layout, {
      binaries: { s5cmd: { path: elsewhere, sha256: digestOf(elsewhere) } },
    });
    expect(resolver.configuredPath("s5cmd")).toBe(layout.paths.get("s5cmd"));
    await expect(resolver.binding("s5cmd").file()).resolves.toBe(realpathSync(layout.paths.get("s5cmd")!));
  });

  it("ignores the register, even when it pins the binary for the running platform", async () => {
    const layout = imageLayout();
    writeManifest(layout, {
      s5cmd: { sha256: "0".repeat(64), path: layout.paths.get("s5cmd")! },
      kubectl: { sha256: digestOfBytes(kubectlBytes), path: layout.paths.get("kubectl")! },
    });
    // A register that would accept the file must not rescue the manifest's digest: the manifest is the source.
    const resolver = imageResolver(layout, { registry: registryFor("s5cmd", digestOfBytes(s5cmdBytes)) });
    await expect(resolver.binding("s5cmd").file()).rejects.toThrow(/does not match the pinned sha256:0{64}/);
  });

  it("never tries the bare name on PATH, so the candidates are the manifest's paths only", () => {
    const layout = imageLayout();
    writeManifest(layout, {
      s5cmd: { sha256: digestOfBytes(s5cmdBytes), path: layout.paths.get("s5cmd")! },
      kubectl: { sha256: digestOfBytes(kubectlBytes), path: layout.paths.get("kubectl")! },
    });
    expect(imageResolver(layout).binding("s5cmd").candidates()).toEqual([layout.paths.get("s5cmd")!]);
  });

  it("falls closed on a missing manifest", () => {
    const layout = imageLayout();
    const resolver = imageResolver(layout);
    expect(() => resolver.binding("s5cmd")).toThrow(BinaryBindingError);
    expect(() => resolver.binding("s5cmd")).toThrow(/no manifest/);
    expect(() => resolver.binding("s5cmd")).toThrow(/baked-digests\.json/);
  });

  it("falls closed on a manifest that omits one of the two binaries", () => {
    const layout = imageLayout();
    writeManifest(layout, { s5cmd: { sha256: digestOfBytes(s5cmdBytes), path: layout.paths.get("s5cmd")! } });
    const resolver = imageResolver(layout);
    expect(() => resolver.binding("kubectl")).toThrow(/lists .*s5cmd/);
  });

  it("falls closed on a manifest that names a binary the image does not bake", () => {
    const layout = imageLayout();
    writeManifest(layout, {
      s5cmd: { sha256: digestOfBytes(s5cmdBytes), path: layout.paths.get("s5cmd")! },
      kubectl: { sha256: digestOfBytes(kubectlBytes), path: layout.paths.get("kubectl")! },
      docker: { sha256: "a".repeat(64), path: "/usr/bin/docker" },
    });
    expect(() => imageResolver(layout).binding("s5cmd")).toThrow(/docker/);
  });

  it("falls closed on a manifest that trades a baked binary for another name", () => {
    // Two entries, so the count alone passes: only the names refuse this manifest.
    const layout = imageLayout();
    writeManifest(layout, {
      s5cmd: { sha256: digestOfBytes(s5cmdBytes), path: layout.paths.get("s5cmd")! },
      docker: { sha256: digestOfBytes(kubectlBytes), path: "/usr/bin/docker" },
    });
    const resolver = imageResolver(layout);
    expect(() => resolver.binding("s5cmd")).toThrow(/exactly kubectl,s5cmd/);
    expect(() => resolver.binding("kubectl")).toThrow(/exactly kubectl,s5cmd/);
  });

  it("falls closed on a relative path, a loose one and a digest that is not 64 hex digits", () => {
    const layout = imageLayout();
    writeManifest(layout, {
      s5cmd: { sha256: digestOfBytes(s5cmdBytes), path: "bin/s5cmd" },
      kubectl: { sha256: digestOfBytes(kubectlBytes), path: layout.paths.get("kubectl")! },
    });
    expect(() => imageResolver(layout).binding("s5cmd")).toThrow(/canonical absolute path/);

    writeManifest(layout, {
      s5cmd: { sha256: digestOfBytes(s5cmdBytes), path: `${layout.bin}/./s5cmd` },
      kubectl: { sha256: digestOfBytes(kubectlBytes), path: layout.paths.get("kubectl")! },
    });
    expect(() => imageResolver(layout).binding("s5cmd")).toThrow(/canonical absolute path/);

    writeManifest(layout, {
      s5cmd: { sha256: "not-a-digest", path: layout.paths.get("s5cmd")! },
      kubectl: { sha256: digestOfBytes(kubectlBytes), path: layout.paths.get("kubectl")! },
    });
    expect(() => imageResolver(layout).binding("s5cmd")).toThrow(/64 lowercase hex/);
  });

  it("falls closed on a manifest baked for another platform", () => {
    const layout = imageLayout();
    writeManifest(
      layout,
      {
        s5cmd: { sha256: digestOfBytes(s5cmdBytes), path: layout.paths.get("s5cmd")! },
        kubectl: { sha256: digestOfBytes(kubectlBytes), path: layout.paths.get("kubectl")! },
      },
      "linux/arm64",
    );
    expect(() => imageResolver(layout).binding("s5cmd")).toThrow(/linux\/arm64.*linux\/amd64|linux\/amd64.*linux\/arm64/);
  });

  it("defaults to the running platform, so a foreign manifest is refused without any injection", () => {
    const layout = imageLayout();
    writeManifest(
      layout,
      {
        s5cmd: { sha256: digestOfBytes(s5cmdBytes), path: layout.paths.get("s5cmd")! },
        kubectl: { sha256: digestOfBytes(kubectlBytes), path: layout.paths.get("kubectl")! },
      },
      "linux/s390x",
    );
    const resolver = new FileBinaryResolver({ mode: "image", binaries: {}, registry: NO_REGISTRY, manifestPath: layout.manifest });
    expect(() => resolver.binding("s5cmd")).toThrow(new RegExp(`linux/s390x.*${runningPlatform()}`));
  });

  it("refuses a manifest whose path holds different bytes, naming both digests", async () => {
    const layout = imageLayout();
    writeManifest(layout, {
      s5cmd: { sha256: "1".repeat(64), path: layout.paths.get("s5cmd")! },
      kubectl: { sha256: digestOfBytes(kubectlBytes), path: layout.paths.get("kubectl")! },
    });
    const attempt = imageResolver(layout).binding("s5cmd").file();
    await expect(attempt).rejects.toThrow(new RegExp(`sha256:${digestOfBytes(s5cmdBytes)}`));
    await expect(attempt).rejects.toThrow(`sha256:${"1".repeat(64)}`);
  });

  it("holds the manifest to the executables' storage contract before accepting any digest from it", () => {
    // ChatGPT review round 2, P0: the manifest is a pin source, so a writable, non-root-owned, symlinked or
    // writable-mounted manifest refuses exactly like a binary would.
    const layout = imageLayout();
    writeManifest(layout, {
      s5cmd: { sha256: digestOfBytes(s5cmdBytes), path: layout.paths.get("s5cmd")! },
      kubectl: { sha256: digestOfBytes(kubectlBytes), path: layout.paths.get("kubectl")! },
    });
    const isManifest = (path: string): boolean => path === layout.manifest;

    const writable = imageResolver(layout, {
      immutable: writableProbe({ stat: (path) => (isManifest(path) ? { mode: 0o575, uid: 0 } : { mode: 0o555, uid: 0 }) }),
    });
    expect(() => writable.binding("s5cmd")).toThrow(/baked-digests\.json.*writable by its group/);
    expect(() => writable.binding("s5cmd")).toThrow(BinaryBindingError);

    const foreignOwned = imageResolver(layout, {
      immutable: writableProbe({ stat: (path) => (isManifest(path) ? { mode: 0o555, uid: 1000 } : { mode: 0o555, uid: 0 }) }),
    });
    expect(() => foreignOwned.binding("s5cmd")).toThrow(/root-owned files, and this one is owned by uid 1000/);

    const symlinked = imageResolver(layout, {
      immutable: writableProbe({ stat: (path) => (isManifest(path) ? { mode: 0o120777, uid: 0 } : { mode: 0o555, uid: 0 }) }),
    });
    expect(() => symlinked.binding("s5cmd")).toThrow(/symbolic link/);

    const writableMount = imageResolver(layout, {
      immutable: writableProbe({
        mountinfo: () => ["1 0 0:1 / / rw,relatime - overlay overlay rw,upperdir=/upper,workdir=/work"],
      }),
    });
    expect(() => writableMount.binding("s5cmd")).toThrow(/read-only mount, and \/ is writable/);

    // The direct reader with a probe refuses the same storage before parsing a digest.
    expect(() =>
      readBakedManifest(
        layout.manifest,
        writableProbe({ stat: (path) => (isManifest(path) ? { mode: 0o575, uid: 0 } : { mode: 0o555, uid: 0 }) }),
      ),
    ).toThrow(/writable by its group/);
  });

  it("bindOrRefuse reports a manifest refusal without re-reading the manifest in its catch", async () => {
    // Review round 3, P2: the catch used to call `configuredPath`, which in image mode re-reads the baked
    // manifest and re-judges its storage, so a group-writable manifest threw again there and `doctor`
    // aborted on the first binary instead of reporting a level-3 finding. The path lookup still refuses
    // when asked directly; the reporting path must not ask in image mode.
    const layout = imageLayout();
    writeManifest(layout, {
      s5cmd: { sha256: digestOfBytes(s5cmdBytes), path: layout.paths.get("s5cmd")! },
      kubectl: { sha256: digestOfBytes(kubectlBytes), path: layout.paths.get("kubectl")! },
    });
    const isManifest = (path: string): boolean => path === layout.manifest;
    const resolver = imageResolver(layout, {
      immutable: writableProbe({ stat: (path) => (isManifest(path) ? { mode: 0o575, uid: 0 } : { mode: 0o555, uid: 0 }) }),
    });
    expect(() => resolver.configuredPath("s5cmd")).toThrow(/writable by its group/);
    const outcome = await bindOrRefuse(resolver, "s5cmd");
    expect(outcome.binding).toBeNull();
    expect(outcome.refusal?.name).toBe("s5cmd");
    expect(outcome.refusal?.kind).toBe("pin-missing");
    expect(outcome.refusal?.message).toMatch(/baked-digests\.json.*writable by its group/);
    expect(outcome.refusal?.paths).toEqual([]);
    const missing = await bindOrRefuse(imageResolver(imageLayout()), "s5cmd");
    expect(missing.binding).toBeNull();
    expect(missing.refusal?.message).toMatch(/no manifest|baked-digests\.json/);
  });
});

/**
 * `lab` is the explicit development mode: the only one that honours a config pin, the register file and the
 * `docker` client baseline. Everything it accepts is refused in `image` mode above.
 */
describe("FileBinaryResolver: lab mode", () => {
  it("binds a config pin before the register", async () => {
    const dir = workspace();
    const path = fakeBinary(dir);
    const resolver = new FileBinaryResolver({
      mode: "lab",
      binaries: { s5cmd: { path, sha256: digestOf(path) } },
      registry: registryFor("s5cmd", "2".repeat(64)),
      platform: "linux/amd64",
    });
    expect(resolver.mode).toBe("lab");
    await expect(resolver.binding("s5cmd").file()).resolves.toBe(realpathSync(path));
  });

  it("binds the register when the config names only a path", async () => {
    const dir = workspace();
    const path = fakeBinary(dir);
    const resolver = new FileBinaryResolver({
      mode: "lab",
      binaries: { s5cmd: { path } },
      registry: registryFor("s5cmd", digestOf(path)),
      platform: "linux/amd64",
    });
    await expect(resolver.binding("s5cmd").file()).resolves.toBe(realpathSync(path));
  });

  it("pins the docker client baseline the lab discovered", async () => {
    const dir = workspace();
    const path = fakeBinary(dir, "docker");
    const resolver = new FileBinaryResolver({
      mode: "lab",
      binaries: { docker: { path, sha256: digestOf(path) } },
      registry: NO_REGISTRY,
      platform: "linux/amd64",
    });
    await expect(resolver.binding("docker").file()).resolves.toBe(realpathSync(path));
  });

  it("needs no manifest: a lab runner has none", () => {
    const resolver = new FileBinaryResolver({ mode: "lab", binaries: {}, registry: NO_REGISTRY, platform: "linux/amd64" });
    expect(() => resolver.binding("s5cmd")).toThrow(/no pin for platform linux\/amd64/);
  });

  it("refuses a lab resolver constructed under the baked production marker", () => {
    expect(
      () =>
        new FileBinaryResolver({
          mode: "lab",
          binaries: {},
          registry: NO_REGISTRY,
          platform: "linux/amd64",
          productionMarkerPresent: () => true,
        }),
    ).toThrow(/lab mode is not available in the sentbase runner image/);
    try {
      new FileBinaryResolver({
        mode: "lab",
        binaries: {},
        registry: NO_REGISTRY,
        platform: "linux/amd64",
        productionMarkerPresent: () => true,
      });
      throw new Error("expected a refusal");
    } catch (error) {
      expect(error).toBeInstanceOf(BinaryBindingError);
      expect(isIntegrityRefusal(error)).toBe(true);
    }
  });
});

describe("parseMode", () => {
  it("reads the explicit flag, then the environment, and defaults to image", () => {
    expect(parseMode([], {})).toBe("image");
    expect(parseMode(["--lab"], {})).toBe("lab");
    expect(parseMode([], { SENTBASE_RECOVERY_MODE: "lab" })).toBe("lab");
    expect(parseMode([], { SENTBASE_RECOVERY_MODE: "image" })).toBe("image");
  });

  it("refuses a mode it does not know rather than falling back to a weaker one", () => {
    expect(() => parseMode([], { SENTBASE_RECOVERY_MODE: "prod" })).toThrow(/SENTBASE_RECOVERY_MODE/);
    expect(() => parseMode([], { SENTBASE_RECOVERY_MODE: "prod" })).toThrow(/image.*lab|lab.*image/);
  });

  it("refuses a flag and an environment that disagree", () => {
    expect(() => parseMode(["--lab"], { SENTBASE_RECOVERY_MODE: "image" })).toThrow(/--lab/);
  });

  it("refuses an explicit lab selection under the baked production marker, with kind integrity", () => {
    const marker = { productionMarkerPresent: () => true };
    expect(() => parseMode(["--lab"], {}, marker)).toThrow(/lab mode is not available in the sentbase runner image/);
    expect(() => parseMode([], { SENTBASE_RECOVERY_MODE: "lab" }, marker)).toThrow(/production marker/);
    try {
      parseMode(["--lab"], {}, marker);
      throw new Error("expected a refusal");
    } catch (error) {
      expect(error).toBeInstanceOf(BinaryBindingError);
      expect(isIntegrityRefusal(error)).toBe(true);
    }
    // No marker, no refusal: a checkout keeps its lab mode, and image mode is unaffected by the marker.
    expect(parseMode(["--lab"], {}, { productionMarkerPresent: () => false })).toBe("lab");
    expect(parseMode([], {}, marker)).toBe("image");
    expect(parseMode([], { SENTBASE_RECOVERY_MODE: "image" }, marker)).toBe("image");
  });

  it("refuses the docker transport in image mode with kind integrity, and allows it in lab mode", () => {
    expect(() => assertDockerTransportAllowed("image", "docker")).toThrow(/docker transport is refused in image mode/);
    try {
      assertDockerTransportAllowed("image", "docker");
      throw new Error("expected a refusal");
    } catch (error) {
      expect(isIntegrityRefusal(error)).toBe(true);
    }
    expect(() => assertDockerTransportAllowed("lab", "docker")).not.toThrow();
    expect(() => assertDockerTransportAllowed("image", "kubectl")).not.toThrow();
  });
});

/**
 * TOCTOU (BRANCH.md "TOCTOU"; cross review round 1, P0). Hashing a pathname and spawning it later does not bind
 * the bytes. Image mode therefore requires storage the running user cannot modify, and these tests fail one rule
 * at a time with an injected probe, so each refusal names the rule it broke. The last test runs the real probe
 * against this machine's `/proc/self/mountinfo`, which is the check the image test exercises in a container.
 */
describe("image mode: immutability preconditions", () => {
  const bytes = Buffer.from("immutable s5cmd", "utf8");
  const digest = createHash("sha256").update(bytes).digest("hex");

  /** The mountinfo lines of a container: `/` read-only, and a writable `/usr/local/bin` overlay for the counter. */
  const readOnlyRoot = ["1 0 0:1 / / ro,relatime - overlay overlay ro,lowerdir=/lower"];

  const probe = (overrides: Partial<ImmutabilityProbe> = {}): ImmutabilityProbe => ({
    uid: () => 1000,
    stat: () => ({ mode: 0o555, uid: 0 }),
    mountinfo: () => readOnlyRoot,
    ...overrides,
  });

  /** A binding over one real file, in image mode, with the probe under test. */
  function imageBinding(immutability: ImmutabilityProbe): ReturnType<typeof bindingFor> {
    const path = join(workspace(), "s5cmd");
    writeFileSync(path, bytes, { mode: 0o555 });
    return bindingFor({ name: "s5cmd", path, mode: "image", platform: "linux/amd64", sha256: digest, immutable: immutability }, NO_REGISTRY);
  }

  it("accepts a root-owned read-only file on a read-only mount", async () => {
    const binding = imageBinding(probe());
    await expect(binding.file()).resolves.toMatch(/s5cmd$/);
    expect(binding.mode).toBe("image");
  });

  // `/` is the one directory on the chain a container cannot have fixed at build time: the storage driver
  // materialises the root directory at run time and discards a `chmod 0555 /`, so it is always 0755 there. The
  // read-only mount is what makes it unwritable by its owner in a container, and the mount is what the rule
  // must ask about `/`; the file-system mode is asked of every other directory. Both halves are asserted here,
  // so making `/` unconditional, or dropping the mount check, fails.
  it("asks the mount, not the file-system mode, about `/`", async () => {
    const attempt = imageBinding(
      probe({ stat: (path) => (path === "/" ? { mode: 0o755, uid: 0 } : { mode: 0o555, uid: 0 }) }),
    ).file();
    await expect(attempt).resolves.toMatch(/s5cmd$/);
  });

  it("refuses `/` that carries a group or other write bit, whatever the mount says", async () => {
    const attempt = imageBinding(
      probe({ stat: (path) => (path === "/" ? { mode: 0o775, uid: 0 } : { mode: 0o555, uid: 0 }) }),
    ).file();
    await expect(attempt).rejects.toBeInstanceOf(BinaryBindingError);
    await expect(attempt).rejects.toThrow(/binary at \/ refused: image mode requires a file no one can write/);
    await expect(attempt).rejects.toMatchObject({ kind: "integrity" });
  });

  it("refuses a writable `/` even when its mode is read-only, because a mount can be remounted", async () => {
    const attempt = imageBinding(
      probe({
        stat: (path) => (path === "/" ? { mode: 0o555, uid: 0 } : { mode: 0o555, uid: 0 }),
        mountinfo: () => ["1 0 0:1 / / rw,relatime - overlay overlay rw,upperdir=/upper,workdir=/work"],
      }),
    ).file();
    await expect(attempt).rejects.toThrow(/image mode requires a read-only mount, and \/ is writable/);
    await expect(attempt).rejects.toMatchObject({ kind: "integrity" });
  });

  it("refuses a process that runs as root, because root could rewrite anything it hashed", async () => {
    const attempt = imageBinding(probe({ uid: () => 0 })).file();
    await expect(attempt).rejects.toBeInstanceOf(BinaryBindingError);
    await expect(attempt).rejects.toThrow(/non-root uid/);
    await expect(attempt).rejects.toMatchObject({ kind: "integrity" });
  });

  it("refuses a binary owned by any uid but root", async () => {
    const attempt = imageBinding(
      probe({
        stat: (path) => (path.endsWith("/s5cmd") ? { mode: 0o555, uid: 1000 } : { mode: 0o555, uid: 0 }),
      }),
    ).file();
    await expect(attempt).rejects.toThrow(/root-owned files, and this one is owned by uid 1000/);
  });

  it("refuses a binary, or any directory above it, that group, other or the owner can write", async () => {
    for (const [mode, who] of [[0o755, "its owner"], [0o575, "its group"], [0o557, "everyone"]] as const) {
      const attempt = imageBinding(
        probe({ stat: (path) => (path.endsWith("/s5cmd") ? { mode, uid: 0 } : { mode: 0o555, uid: 0 }) }),
      ).file();
      await expect(attempt).rejects.toThrow(new RegExp(`no one can write, and this one is writable by ${who}`));
    }
  });

  it("refuses when a directory above the binary is writable, even if the binary itself is not", async () => {
    // Every directory above the fixture file (wherever tmpdir() put it) reports writable; `/` and the
    // file itself report read-only, so the refusal must name a parent directory.
    const attempt = imageBinding(
      probe({
        stat: (path) =>
          path === "/" || path.endsWith("/s5cmd") ? { mode: 0o555, uid: 0 } : { mode: 0o1777, uid: 0 },
      }),
    ).file();
    await expect(attempt).rejects.toThrow(/refused.*writable by everyone/);
  });

  it("refuses a binary reached through a symlink component in image mode", async () => {
    const attempt = imageBinding(
      probe({
        stat: (path) => (path.endsWith("/s5cmd") ? { mode: 0o120777, uid: 0 } : { mode: 0o555, uid: 0 }),
      }),
    ).file();
    await expect(attempt).rejects.toThrow(/symbolic link/);
    await expect(attempt).rejects.toMatchObject({ kind: "integrity" });
  });

  it("refuses a binary on a writable mount", async () => {
    const attempt = imageBinding(
      probe({ mountinfo: () => ["1 0 0:1 / / rw,relatime - overlay overlay rw,upperdir=/upper,workdir=/work"] }),
    ).file();
    await expect(attempt).rejects.toThrow(/read-only mount, and \/ is writable/);
  });

  it("refuses a binary whose mount cannot be determined", async () => {
    const attempt = imageBinding(probe({ mountinfo: () => ["1 0 0:1 / /somewhere-else ro - overlay overlay ro"] })).file();
    await expect(attempt).rejects.toThrow(/no mount contains the path/);
  });

  it("reads the read-only flag of the longest mount that contains the binary", () => {
    const mountinfo = [
      "1 0 0:1 / / rw,relatime - overlay overlay rw,upperdir=/upper",
      "2 1 0:2 / /usr ro,relatime - ext4 /dev/sdb ro",
      "3 2 0:3 / /usr/local/bin rw,relatime - tmpfs tmpfs rw",
    ];
    expect(mountOf(mountinfo, "/usr/local/bin/s5cmd")).toEqual({ mount: "/usr/local/bin", readOnly: false });
    expect(mountOf(mountinfo, "/usr/lib/x86_64/libc.so.6")).toEqual({ mount: "/usr", readOnly: true });
    expect(mountOf(mountinfo, "/usr/local/binx/s5cmd")).toEqual({ mount: "/usr", readOnly: true });
  });

  it("fails closed on this machine's real probe, which is neither root-owned nor read-only here", async () => {
    // The real probe: no injection. A checkout under /tmp is writable by its owner and lives on a writable mount,
    // so image mode must refuse it — which is the guarantee, not a limitation of the test.
    const path = join(workspace(), "s5cmd");
    writeFileSync(path, bytes, { mode: 0o755 });
    const binding = bindingFor({ name: "s5cmd", path, mode: "image", platform: "linux/amd64", sha256: digest }, NO_REGISTRY);
    const attempt = binding.file();
    await expect(attempt).rejects.toBeInstanceOf(BinaryBindingError);
    await expect(attempt).rejects.toMatchObject({ kind: "integrity" });
    await expect(attempt).rejects.toThrow(/root-owned|no one can write|read-only mount|non-root uid/);
  });

  it("does not require immutability in lab mode, and says so in the mode it reports", async () => {
    // A lab run is a normal user on a writable checkout: the hash is checked, the storage guarantee is not claimed.
    const path = join(workspace(), "s5cmd");
    writeFileSync(path, bytes, { mode: 0o755 });
    const binding = bindingFor({ name: "s5cmd", path, mode: "lab", platform: "linux/amd64", sha256: digest }, NO_REGISTRY);
    await expect(binding.file()).resolves.toBe(realpathSync(path));
    expect(binding.mode).toBe("lab");
  });
});
