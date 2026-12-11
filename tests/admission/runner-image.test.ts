import { createHash } from "node:crypto";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { gzipSync } from "node:zlib";
import { describe, expect, it } from "vitest";
import { readBinaryRegistry, BINARIES_FILE } from "../../tools/admission/pins.js";
import {
  buildArgs,
  executableDigestOfArchive,
  manifestDocument,
  runnerImageInputs,
} from "../../tools/admission/runner-image-inputs.js";

// Lot 11 (finding group E, cross review round 1): the image build has to derive from the validated
// register, not from free build arguments, and the two checks that used to be textual have to read the
// instruction they claim to read. `runner-image-inputs.ts` is the one place that decides what the build
// gets, so every rule below is asked of it.

const SHA_ARCHIVE = "a".repeat(64);
const SHA_EXE = "b".repeat(64);
const RUNNING_PLATFORM = "linux/amd64";

const S5CMD_URL = "https://example.org/v2.3.0/s5cmd_2.3.0_Linux-64bit.tar.gz";
const KUBECTL_URL = "https://example.org/v1.37.3/bin/linux/amd64/kubectl";

const S5CMD = {
  id: "s5cmd",
  kind: "native-binary",
  scope: "release",
  version: "v2.3.0",
  url: S5CMD_URL,
  sha256: SHA_ARCHIVE,
  executableSha256: SHA_EXE,
  license: "MIT",
  checksumSource: "https://example.org/v2.3.0/s5cmd_checksums.txt",
  referencePatterns: ["\\bs5cmd\\b"],
};

const KUBECTL = {
  id: "kubectl",
  kind: "native-binary",
  scope: "release",
  version: "v1.37.3",
  url: KUBECTL_URL,
  sha256: SHA_EXE,
  executableSha256: SHA_EXE,
  license: "Apache-2.0",
  checksumSource: "https://example.org/v1.37.3/kubectl.sha256",
  referencePatterns: ["\\b[kK]ubectl\\b"],
};

/** A Dockerfile shaped like the one under test: two verified copies into one runtime stage. */
const DOCKERFILE = `FROM debian:bookworm-slim@sha256:${"0".repeat(64)} AS download-s5cmd
ADD ${S5CMD_URL} /out/
RUN sha256sum -c /out/s5cmd.sha256
FROM debian:bookworm-slim@sha256:${"1".repeat(64)} AS download-kubectl
ADD --checksum=sha256:${SHA_EXE} ${KUBECTL_URL} /out/
FROM debian:bookworm-slim@sha256:${"2".repeat(64)}
ARG SENTBASE_RUNNER_PLATFORM
COPY --from=download-s5cmd /out/s5cmd /usr/local/bin/s5cmd
COPY --from=download-kubectl /out/kubectl /usr/local/bin/kubectl
`;

function tree(options: { binaries?: unknown[]; platform?: string; dockerfile?: string } = {}): string {
  const root = mkdtempSync(join(tmpdir(), "sentbase-runner-image-"));
  mkdirSync(join(root, "tools/admission"), { recursive: true });
  writeFileSync(
    join(root, "tools/admission/binaries.json"),
    JSON.stringify(
      { platform: options.platform ?? RUNNING_PLATFORM, binaries: options.binaries ?? [S5CMD, KUBECTL] },
      null,
      2,
    ),
  );
  writeFileSync(join(root, "Dockerfile.recovery-runner"), options.dockerfile ?? DOCKERFILE);
  return root;
}

const drop = (root: string) => rmSync(root, { recursive: true, force: true });

describe("runner image inputs: instruction structure", () => {
  it("accepts a Dockerfile whose ADD lines download the registered URLs", () => {
    const root = tree();
    expect(runnerImageInputs(root).problems).toEqual([]);
    drop(root);
  });

  it("refuses a URL that only appears in a comment", () => {
    // The old check was `text.includes(url)`: a comment satisfied it, and the build downloaded nothing.
    const commented = DOCKERFILE.replace(`ADD ${S5CMD_URL} /out/`, `# ADD ${S5CMD_URL} /out/`);
    const root = tree({ dockerfile: commented });
    const problems = runnerImageInputs(root).problems;
    expect(problems).toHaveLength(1);
    expect(problems[0]).toContain("s5cmd");
    expect(problems[0]).toMatch(/ADD/);
    drop(root);
  });

  it("refuses a URL a RUN line mentions without downloading it", () => {
    const echoed = DOCKERFILE.replace(`ADD --checksum=sha256:${SHA_EXE} ${KUBECTL_URL} /out/`, `RUN echo ${KUBECTL_URL} /out/kubectl`);
    const root = tree({ dockerfile: echoed });
    expect(runnerImageInputs(root).problems.join(" ")).toMatch(/kubectl/);
    drop(root);
  });

  it("refuses an ADD that downloads another build of the registered release", () => {
    // Another arch of the same release: the file differs, the digest does not describe it.
    const arm = DOCKERFILE.replace(S5CMD_URL, S5CMD_URL.replace("Linux-64bit", "Linux-arm64"));
    const root = tree({ dockerfile: arm });
    expect(runnerImageInputs(root).problems.join(" ")).toMatch(/s5cmd/);
    drop(root);
  });

  it("refuses an ADD that downloads another version of a registered URL", () => {
    const bumped = DOCKERFILE.replace(S5CMD_URL, S5CMD_URL.replace("v2.3.0", "v2.4.0"));
    const root = tree({ dockerfile: bumped });
    expect(runnerImageInputs(root).problems.join(" ")).toMatch(/v2\.3\.0/);
    drop(root);
  });

  it("names the platform the ADDs download for, and refuses a build for another one", () => {
    const root = tree({ platform: "linux/arm64" });
    try {
      // The registry platform is the one the build is told to bake for; a build for another set of URLs
      // is refused with both platforms named.
      expect(() => manifestDocument(root, RUNNING_PLATFORM)).toThrow(/linux\/amd64/);
    } finally {
      drop(root);
    }
  });

  it("refuses a register entry whose scope is lab-only", () => {
    const root = tree({ binaries: [S5CMD, { ...KUBECTL, scope: "lab-only" }] });
    expect(() => runnerImageInputs(root)).toThrow(/kubectl.*lab-only|lab-only.*kubectl/);
    drop(root);
  });

  it("refuses a Dockerfile that never declares the platform it is passed", () => {
    // Review round 3, P2: `--build-arg=SENTBASE_RUNNER_PLATFORM=...` with no `ARG` declaration is silently
    // ignored by the builder, so the baked platform went unchecked.
    const root = tree({ dockerfile: DOCKERFILE.replace("ARG SENTBASE_RUNNER_PLATFORM\n", "") });
    expect(runnerImageInputs(root).problems.join(" ")).toMatch(/SENTBASE_RUNNER_PLATFORM.*ARG|ARG.*SENTBASE_RUNNER_PLATFORM/);
    drop(root);
  });

  it("refuses an ADD whose checksum pin is not the registered executable digest", () => {
    const wrong = DOCKERFILE.replace(`ADD --checksum=sha256:${SHA_EXE}`, `ADD --checksum=sha256:${"c".repeat(64)}`);
    const root = tree({ dockerfile: wrong });
    expect(runnerImageInputs(root).problems.join(" ")).toMatch(/kubectl/);
    drop(root);
  });
});

describe("runner image inputs: from the register", () => {
  it("derives the manifest the image bakes, platform included, from the registry", () => {
    const root = tree();
    const document = manifestDocument(root);
    expect(document).toEqual({
      platform: RUNNING_PLATFORM,
      binaries: {
        kubectl: { sha256: SHA_EXE, path: "/usr/local/bin/kubectl" },
        s5cmd: { sha256: SHA_EXE, path: "/usr/local/bin/s5cmd" },
      },
    });
    drop(root);
  });

  it("passes no digest as a free build argument, only the platform and an out-of-band checksum", () => {
    const inputs = runnerImageInputs(tree());
    const args = buildArgs(inputs.binaries, inputs.platform);
    // One argument per input, none of them the s5cmd archive digest: the archive is verified against the
    // register the build context carries, not against a value a caller could pass.
    expect(args).toEqual([
      `--build-arg=SENTBASE_RUNNER_PLATFORM=${RUNNING_PLATFORM}`,
      `--build-arg=S5CMD_CHECKSUM=${SHA_EXE}`,
      `--build-arg=KUBECTL_CHECKSUM=${SHA_EXE}`,
    ]);
    expect(args.some((arg) => arg.includes(SHA_ARCHIVE))).toBe(false);
    drop(tree());
  });

  it("keeps APT authentication on and bakes the production marker in the committed Dockerfile", () => {
    // ChatGPT review round 2, P1/P0: no insecure repository handling anywhere in the build, the CA bundle
    // travels from the digest-pinned Node stage, and the root-owned read-only production marker is baked.
    const dockerfile = readFileSync(join(process.cwd(), "Dockerfile.recovery-runner"), "utf8");
    expect(dockerfile).not.toMatch(/trusted=yes/);
    expect(dockerfile).not.toMatch(/AllowInsecureRepositories/);
    expect(dockerfile).not.toMatch(/allow-insecure/);
    expect(dockerfile).not.toMatch(/apt-get/);
    expect(dockerfile).toMatch(/COPY --from=nodedist \/nodedist\/etc\/ssl\/certs\/ca-certificates\.crt \/etc\/ssl\/certs\/ca-certificates\.crt/);
    // Round 3 build blocker: the pinned slim Node image has no bundle file to copy (the earlier `cp`
    // failed the build); the bundle is generated from the Node binary's built-in root store instead.
    expect(dockerfile).toMatch(/rootCertificates\.join/);
    expect(dockerfile).not.toMatch(/cp -p \/etc\/ssl\/certs\/ca-certificates\.crt/);
    expect(dockerfile).toMatch(/production\.json/);
    expect(dockerfile).toMatch(/chmod 0555 \/usr\/local\/lib\/sentbase-recovery\/production\.json/);
    expect(dockerfile).toMatch(/chown -R 0:0 \/usr\/local\/bin \/usr\/local\/lib\/sentbase-recovery \/opt\/sentbase-recovery/);
  });

  it("generates the baked manifest during the build from the register copy, and declares the platform argument", () => {
    // Review round 3, P2: the manifest used to be COPYed pre-generated into the context, so a stale context
    // manifest built a runner that refused its own binaries. The runtime stage now generates it from the
    // register copy it already receives, checks the declared platform against the register, and re-checks
    // both digests against the installed files with `sha256sum -c`; no pre-generated manifest is copied.
    // The image test then proves the baked manifest equals the register-derived one (`manifestDocument`).
    const dockerfile = readFileSync(join(process.cwd(), "Dockerfile.recovery-runner"), "utf8");
    expect(dockerfile).toMatch(/ARG SENTBASE_RUNNER_PLATFORM/);
    expect(dockerfile).toMatch(/COPY binaries\.verified\.json \/tmp\/binaries\.verified\.json/);
    expect(dockerfile).toMatch(/reg\.platform !== process\.argv\[2\]/);
    expect(dockerfile).toMatch(/baked-digests\.json/);
    expect(dockerfile).toMatch(/sha256sum -c --strict \/tmp\/manifest\.lines/);
    expect(dockerfile).not.toMatch(/runner-image-manifest\.json/);
    expect(dockerfile).not.toMatch(/COPY .*baked-digests\.json/);
  });

  it("reads the committed register, so the image under test is the one this repository pins", () => {
    const registry = readBinaryRegistry(process.cwd());
    expect(registry.problems).toEqual([]);
    const inputs = runnerImageInputs(process.cwd());
    expect(inputs.problems).toEqual([]);
    // The build argues for the platform the register pins, and only for it.
    expect(inputs.platform).toBe("linux/amd64");
    const document = manifestDocument(process.cwd());
    const registered = JSON.parse(readFileSync(join(process.cwd(), BINARIES_FILE), "utf8")) as {
      platform: string;
      binaries: { id: string; executableSha256: string }[];
    };
    expect(document.platform).toBe(registered.platform);
    for (const entry of registered.binaries) {
      expect(document.binaries[entry.id]).toEqual({
        sha256: entry.executableSha256,
        path: `/usr/local/bin/${entry.id}`,
      });
    }
  });
});

/**
 * An archive's digest covers the wrapper; the runner executes a file inside it. The register records both,
 * and a cross review asked for the executable digest to be derivable from the verified archive rather than
 * assumed published — which is also the only way to notice a register whose two fields drifted apart.
 */
describe("executable digest derived from a verified archive", () => {
  /** One-file tar, as `tar -cf - s5cmd` writes it. */
  function tar(entries: { name: string; contents: Buffer; mode?: number; type?: string }[]): Buffer {
    const parts: Buffer[] = [];
    for (const entry of entries) {
      const header = Buffer.alloc(512);
      header.write(entry.name, 0, 100);
      header.write((entry.mode ?? 0o755).toString(8).padStart(7, "0") + "\0", 100);
      header.write("00000000000\0", 124);
      header.write(entry.contents.length.toString(8).padStart(11, "0") + "\0", 124);
      header.fill(32, 148, 156);
      header.write(entry.type ?? "0", 156);
      header.write("ustar\0", 257);
      header.write("00", 263);
      const sum = header.reduce((total, byte) => total + byte, 0);
      header.write(`${sum.toString(8).padStart(6, "0")}\0 `, 148);
      parts.push(header, entry.contents, Buffer.alloc((512 - (entry.contents.length % 512)) % 512));
    }
    parts.push(Buffer.alloc(1024));
    return Buffer.concat(parts);
  }

  const payload = Buffer.from("#!/bin/sh\necho s5cmd\n", "utf8");
  const sha256 = (bytes: Buffer) => createHash("sha256").update(bytes).digest("hex");

  it("hashes the named member of a tar archive", () => {
    const archive = tar([
      { name: "LICENSE", contents: Buffer.from("MIT\n"), mode: 0o644 },
      { name: "s5cmd", contents: payload },
    ]);
    expect(executableDigestOfArchive(gzipSync(archive), "s5cmd")).toBe(sha256(payload));
  });

  it("refuses an archive that is not gzip, or that does not hold the named member", () => {
    const archive = gzipSync(tar([{ name: "s5cmd", contents: payload }]));
    expect(() => executableDigestOfArchive(Buffer.from("not gzip"), "s5cmd")).toThrow(/gzip/);
    expect(() => executableDigestOfArchive(archive, "kubectl")).toThrow(/kubectl/);
  });

  it("refuses an archive whose member is a directory or a link, not a file", () => {
    // typeflag 2 is a symbolic link: the entry has no bytes of its own, so hashing it would hash nothing.
    const linked = tar([{ name: "s5cmd", contents: Buffer.alloc(0), mode: 0o777, type: "2" }]);
    expect(() => executableDigestOfArchive(gzipSync(linked), "s5cmd")).toThrow(/regular file/);
  });
});
