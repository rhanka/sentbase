import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Readable } from "node:stream";
import { describe, expect, it } from "vitest";
import {
  evidencePath,
  loadManifestImages,
  resolvePlatformManifestDigest,
  scanArtifact,
  scanImage,
} from "../../tools/admission/scan.js";

describe("scan: evidence file names", () => {
  it("uses the bare 64-hex digest, never the sha256: prefix", () => {
    const digest = "sha256:" + "a".repeat(64);
    expect(evidencePath(digest, "images")).toMatch(/evidence\/images\/a{64}\.json$/);
    expect(evidencePath(digest, "artifacts")).toMatch(/evidence\/artifacts\/a{64}\.json$/);
  });

  it("rejects a malformed digest", () => {
    expect(() => evidencePath("sha256:short", "images")).toThrow(/invalid sha256/);
  });
});

describe("scan: manifest images", () => {
  it("extracts every image value, sorted and deduplicated", () => {
    const manifest = [
      "apiVersion: v1",
      "kind: List",
      "items:",
      "  - name: controller",
      "    image: ghcr.io/cloudnative-pg/cloudnative-pg:1.30.2",
      "  - name: again",
      '    image: "ghcr.io/cloudnative-pg/cloudnative-pg:1.30.2"',
      "  - name: sidecar",
      "    image: ghcr.io/cloudnative-pg/plugin-barman-cloud-sidecar:v0.16.0 # comment",
    ].join("\n");
    expect(loadManifestImages(manifest)).toEqual([
      "ghcr.io/cloudnative-pg/cloudnative-pg:1.30.2",
      "ghcr.io/cloudnative-pg/plugin-barman-cloud-sidecar:v0.16.0",
    ]);
  });

  it("returns nothing for a manifest without an image field", () => {
    expect(loadManifestImages("apiVersion: v1\nkind: ConfigMap\n")).toEqual([]);
    expect(loadManifestImages("  imagePullPolicy: IfNotPresent\n")).toEqual([]);
  });
});

describe("scan: inspect contract, platform manifest digest and artifact verification", () => {
  const emptyTar = () => Buffer.alloc(1024);

  it("parses both array and single-object docker image inspect output", async () => {
    const digest = `sha256:${"a".repeat(64)}`;
    const obj = {
      RootFS: { Layers: [`sha256:${"1".repeat(64)}`] },
      Config: { Labels: { "org.opencontainers.image.base.name": "debian:12" }, Env: ["NODE_VERSION=26.1.0"] },
    };
    const fromArray = await scanImage(JSON.stringify([obj]), Readable.from([emptyTar()]), {
      policy: {},
      digest,
    });
    expect(fromArray.config.diffIds).toEqual([`sha256:${"1".repeat(64)}`]);
    expect(fromArray.config.env.NODE_VERSION).toBe("26.1.0");

    const fromObject = await scanImage(JSON.stringify(obj), Readable.from([emptyTar()]), {
      policy: {},
      digest,
    });
    expect(fromObject.config.diffIds).toEqual([`sha256:${"1".repeat(64)}`]);
    expect(fromObject.config.env.NODE_VERSION).toBe("26.1.0");
  });

  it("resolves the linux/amd64 platform manifest digest from a multi-arch OCI index", () => {
    const indexDigest = `sha256:${"1".repeat(64)}`;
    const amd64Digest = `sha256:${"2".repeat(64)}`;
    const arm64Digest = `sha256:${"3".repeat(64)}`;
    const attestDigest = `sha256:${"4".repeat(64)}`;
    const index = JSON.stringify({
      mediaType: "application/vnd.oci.image.index.v1+json",
      manifests: [
        { digest: arm64Digest, platform: { os: "linux", architecture: "arm64" } },
        { digest: amd64Digest, platform: { os: "linux", architecture: "amd64" } },
        {
          digest: attestDigest,
          platform: { os: "unknown", architecture: "unknown" },
          annotations: { "vnd.docker.reference.type": "attestation-manifest", "vnd.docker.reference.digest": amd64Digest },
        },
      ],
    });
    expect(resolvePlatformManifestDigest(index, indexDigest)).toBe(amd64Digest);
    expect(resolvePlatformManifestDigest("", indexDigest)).toBe(indexDigest);
  });

  it("refuses to accept a downloaded artifact whose sha256 disagrees with the pin", () => {
    const bytes = Buffer.from("image: ghcr.io/x/y:1\n", "utf8");
    const goodSha = createHash("sha256").update(bytes).digest("hex");
    const badSha = "0".repeat(64);
    const ok = scanArtifact(bytes, { url: "https://example.org/op.yaml", kind: "k8s-manifest", expectedSha256: goodSha });
    expect(ok.sha256).toBe(goodSha);
    expect(ok.referencedImages).toEqual(["ghcr.io/x/y:1"]);
    expect(() =>
      scanArtifact(bytes, { url: "https://example.org/op.yaml", kind: "k8s-manifest", expectedSha256: badSha }),
    ).toThrow(/sha256 mismatch/i);
  });
});

describe("scan.sh: host orchestration, trap cleanup, KEEP=1 and Makefile wiring", () => {
  function runScanSh(envPatch: Record<string, string | undefined>, options: { failExport?: boolean } = {}): {
    calls: string[];
    exitCode: number;
  } {
    const work = mkdtempSync(join(tmpdir(), "sentbase-scansh-"));
    const bin = join(work, "bin");
    const log = join(work, "docker.log");
    mkdirSync(bin, { recursive: true });
    mkdirSync(join(work, "tools/cnpg-lab"), { recursive: true });
    const stubDocker = join(bin, "docker");
    writeFileSync(
      stubDocker,
      [
        "#!/bin/sh",
        `printf '%s\\n' "$*" >> "${log}"`,
        'case "$1" in',
        '  run)',
        '    case "$*" in',
        `      *"--list-images"*) printf 'ghcr.io/x/y sha256:${"a".repeat(64)}\\nghcr.io/x/z sha256:${"c".repeat(64)}\\n' ;;`,
        `      *"--list-artifacts"*) printf 'k8s-manifest operator ${"b".repeat(64)} https://example.invalid/operator.yaml\\nbinary k3d ${"d".repeat(64)} https://example.invalid/k3d\\n' ;;`,
        '      *) cat >/dev/null ;;',
        '    esac ;;',
        '  image) printf \'[{"RootFS":{"Layers":[]},"Config":{"Labels":{},"Env":[]}}]\\n\' ;;',
        '  buildx) printf \'{"manifests":[{"digest":"sha256:%s","platform":{"os":"linux","architecture":"amd64"}}]}\\n\' "' + "c".repeat(64) + '" ;;',
        '  create) printf \'stub-cid\\n\' ;;',
        options.failExport ? '  export) exit 1 ;;' : '  export) printf \'\' ;;',
        "esac",
      ].join("\n"),
    );
    chmodSync(stubDocker, 0o755);
    const stubCurl = join(bin, "curl");
    writeFileSync(stubCurl, '#!/bin/sh\nwhile [ $# -gt 0 ]; do if [ "$1" = "--output" ]; then : > "$2"; shift 2; else shift; fi; done\n');
    chmodSync(stubCurl, 0o755);
    let exitCode = 0;
    try {
      const env: NodeJS.ProcessEnv = {
        ...process.env,
        PATH: `${bin}:${process.env.PATH ?? ""}`,
        ADMISSION_WORK: work,
        TOOLCHAIN_IMAGE: "sentbase-toolchain:stub",
      };
      for (const [k, v] of Object.entries(envPatch)) {
        if (v === undefined) delete env[k];
        else env[k] = v;
      }
      try {
        execFileSync("sh", [join(process.cwd(), "tools/admission/scan.sh")], { cwd: work, env, stdio: "pipe" });
      } catch (err) {
        exitCode = (err as { status?: number }).status ?? 1;
      }
      const calls = existsSync(log) ? readFileSync(log, "utf8").trim().split("\n") : [];
      return { calls, exitCode };
    } finally {
      rmSync(work, { recursive: true, force: true });
    }
  }

  it("runs docker on the host, pipes export into docker run -i toolchain, passes dummy cmd and removes image unless KEEP=1", () => {
    const def = runScanSh({ KEEP: undefined });
    expect(def.exitCode).toBe(0);
    expect(def.calls.some((line) => line.startsWith("image inspect ghcr.io/x/y@sha256:"))).toBe(true);
    expect(def.calls.some((line) => line.startsWith("image inspect ghcr.io/x/z@sha256:"))).toBe(true);
    expect(def.calls.some((line) => line.includes("buildx imagetools inspect --raw"))).toBe(true);
    expect(def.calls.some((line) => line.includes("create ") && line.endsWith("/__inventory_only"))).toBe(true);
    expect(def.calls.filter((line) => line.startsWith("run ") && line.includes(" -i ") && line.includes("scan.ts --image-stdin"))).toHaveLength(2);
    expect(def.calls.some((line) => line.includes("scan.ts --artifact") && line.includes("b".repeat(64)))).toBe(true);
    expect(def.calls.some((line) => line.includes("scan.ts --artifact") && line.includes("d".repeat(64)))).toBe(true);
    expect(def.calls.filter((line) => line.startsWith("rmi --force ghcr.io/x/"))).toHaveLength(2);

    const kept = runScanSh({ KEEP: "1" });
    expect(kept.exitCode).toBe(0);
    expect(kept.calls.some((line) => line.startsWith("pull "))).toBe(true);
    expect(kept.calls.some((line) => line.startsWith("rmi "))).toBe(false);
  });

  it("removes the created container and pulled image via trap even if docker export fails", () => {
    const failed = runScanSh({}, { failExport: true });
    expect(failed.exitCode).not.toBe(0);
    expect(failed.calls.some((line) => line === "rm -v stub-cid")).toBe(true);
    expect(failed.calls.some((line) => line.startsWith("rmi --force ghcr.io/x/y@sha256:"))).toBe(true);
  });

  it("runs scan.sh on the host from the Makefile admission-scan target with TOOLCHAIN_IMAGE and exports documented Make variables", () => {
    const makefile = readFileSync(join(process.cwd(), "Makefile"), "utf8");
    const block = /^admission-scan:[\s\S]*?(?=\n[a-zA-Z0-9_.-]+:)/m.exec(makefile)?.[0] ?? "";
    expect(block).toContain("tools/admission/scan.sh");
    expect(block).toContain("TOOLCHAIN_IMAGE");
    expect(block).not.toContain("$(DOCKER_RUN)");

    const exported = new Set(
      [...makefile.matchAll(/^export\s+(.+)$/gm)]
        .flatMap((m) => m[1]!.split(/\s+/))
        .filter((tok) => /^[A-Z_][A-Z0-9_]*$/.test(tok)),
    );
    for (const v of [
      "IMAGES",
      "RESCAN",
      "KEEP",
      "PROVIDER",
      "REGION",
      "ENDPOINT",
      "BUCKET",
      "ROLE",
      "OUT",
      "REQUIRE_SSE",
      "ALLOW_RETAINED_WRITE",
    ]) {
      expect(exported.has(v), `Makefile must export ${v}`).toBe(true);
    }
    for (const secret of [
      "SENTBASE_PROBE_ACCESS_KEY_ID",
      "SENTBASE_PROBE_SECRET_ACCESS_KEY",
      "SENTBASE_PROBE_SESSION_TOKEN",
    ]) {
      expect(exported.has(secret), `Makefile must NOT export secret ${secret}`).toBe(false);
    }
  });
});
