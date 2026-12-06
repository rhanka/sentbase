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
