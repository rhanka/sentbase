import { execFileSync } from "node:child_process";
import { chmodSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { evidencePath, loadManifestImages } from "../../tools/admission/scan.js";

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

describe("scan.sh: KEEP=1 and Makefile env forwarding", () => {
  function runScanSh(envPatch: Record<string, string | undefined>): string[] {
    const work = mkdtempSync(join(tmpdir(), "sentbase-scansh-"));
    const bin = join(work, "bin");
    const log = join(work, "docker.log");
    mkdirSync(bin, { recursive: true });
    mkdirSync(join(work, "tools/cnpg-lab"), { recursive: true });
    mkdirSync(join(work, "node_modules/.bin"), { recursive: true });
    writeFileSync(
      join(work, "tools/cnpg-lab/versions.json"),
      JSON.stringify({
        images: [{ repository: "ghcr.io/x/y", tag: "1", digest: `sha256:${"a".repeat(64)}` }],
        legacy: { k3s: { repository: "ghcr.io/x/y", tag: "1", digest: `sha256:${"a".repeat(64)}` } },
        operator: { url: "https://example.invalid/operator.yaml" },
        plugin: { url: "https://example.invalid/plugin.yaml" },
        certManager: { url: "https://example.invalid/cm.yaml" },
        k3d: { url: "https://example.invalid/k3d" },
      }),
    );
    const stubDocker = join(bin, "docker");
    writeFileSync(
      stubDocker,
      [
        "#!/bin/sh",
        `printf '%s\\n' "$*" >> "${log}"`,
        'case "$1" in',
        '  image) printf \'[{"RootFS":{"Layers":[]},"Config":{"Labels":{},"Env":[]}}]\\n\' ;;',
        '  create) printf \'stub-cid\\n\' ;;',
        '  export) printf \'\' ;;',
        "esac",
      ].join("\n"),
    );
    chmodSync(stubDocker, 0o755);
    const stubCurl = join(bin, "curl");
    writeFileSync(stubCurl, '#!/bin/sh\nwhile [ $# -gt 0 ]; do if [ "$1" = "--output" ]; then : > "$2"; shift 2; else shift; fi; done\n');
    chmodSync(stubCurl, 0o755);
    const stubTsx = join(work, "node_modules/.bin/tsx");
    writeFileSync(
      stubTsx,
      [
        "#!/bin/sh",
        'case "$2" in',
        `  --list-images) printf 'ghcr.io/x/y sha256:${"a".repeat(64)}\\n' ;;`,
        `  --list-artifacts) printf 'k8s-manifest operator ${"b".repeat(64)} https://example.invalid/operator.yaml\\n' ;;`,
        "  *) cat >/dev/null ;;",
        "esac",
      ].join("\n"),
    );
    chmodSync(stubTsx, 0o755);
    try {
      const env: NodeJS.ProcessEnv = {
        ...process.env,
        PATH: `${bin}:${process.env.PATH ?? ""}`,
        ADMISSION_WORK: work,
      };
      for (const [k, v] of Object.entries(envPatch)) {
        if (v === undefined) delete env[k];
        else env[k] = v;
      }
      execFileSync("sh", [join(process.cwd(), "tools/admission/scan.sh")], { cwd: work, env, stdio: "pipe" });
      return readFileSync(log, "utf8").trim().split("\n");
    } finally {
      rmSync(work, { recursive: true, force: true });
    }
  }

  it("removes the pulled image by default and keeps it when KEEP=1", () => {
    const defaultCalls = runScanSh({ KEEP: undefined });
    expect(defaultCalls.some((line) => line.startsWith("rmi --force "))).toBe(true);

    const keptCalls = runScanSh({ KEEP: "1" });
    expect(keptCalls.some((line) => line.startsWith("pull "))).toBe(true);
    expect(keptCalls.some((line) => line.startsWith("rmi "))).toBe(false);
  });

  it("forwards IMAGES, RESCAN and KEEP from the Makefile admission-scan target", () => {
    const makefile = readFileSync(join(process.cwd(), "Makefile"), "utf8");
    const block = /^admission-scan:[\s\S]*?(?=\n[a-zA-Z0-9_.-]+:)/m.exec(makefile)?.[0] ?? "";
    expect(block).toContain("-e IMAGES");
    expect(block).toContain("-e RESCAN");
    expect(block).toContain("-e KEEP");
  });
});
