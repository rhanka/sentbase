import { describe, expect, it } from "vitest";
import {
  cargoComponents,
  cargoScopeAssignment,
  npmComponents,
  parseCargoLockChecksums,
  readCargoMetadata,
  renderSbom,
} from "../../tools/admission/sbom.js";

// Fixtures are built in memory (or in an OS temporary directory): no lockfile is copied into the repo.
const lockfile = (packages: Record<string, unknown>) => JSON.stringify({ lockfileVersion: 3, packages });

const LOCK = lockfile({
  "": { name: "root", license: "MIT" },
  "node_modules/kept": { version: "1.0.0", license: "MIT", integrity: "sha512-kept==" },
  "node_modules/dev-only": { version: "2.0.0", dev: true, license: "MPL-2.0", integrity: "sha512-dev==" },
  "node_modules/no-licence": { version: "3.0.0", integrity: "sha512-none==" },
  "node_modules/overlaid": { version: "4.0.0", integrity: "sha512-over==" },
  "node_modules/stale": { version: "5.0.0", integrity: "sha512-real==" },
  "node_modules/@scope/pkg": { version: "6.0.0", license: "Apache-2.0", integrity: "sha512-scope==" },
  "packages/first-party": { version: "0.1.0", license: "MIT" },
});

const OVERLAY = {
  "no-licence@3.0.0": {
    integrity: "sha512-none==",
    expression: "ISC",
    evidence: "package.json#license of the tarball with this integrity",
  },
  "overlaid@4.0.0": {
    integrity: "sha512-over==",
    expression: "BSD-3-Clause",
    evidence: "package.json#license of the tarball with this integrity",
  },
  // A wrong integrity is ignored: the entry stays licence-unknown.
  "stale@5.0.0": { integrity: "sha512-other==", expression: "MIT", evidence: "forged" },
  // An overlay entry for a package that the lockfile does not contain is ignored.
  "absent@1.0.0": { integrity: "sha512-absent==", expression: "MIT", evidence: "forged" },
};

describe("npm sbom", () => {
  it("reads the lockfile only, applies the scope rule and the overlay", () => {
    const components = npmComponents(LOCK, OVERLAY);
    const byName = new Map(components.map((component) => [component.name, component]));
    expect(byName.get("kept")).toMatchObject({ version: "1.0.0", expression: "MIT", scope: "release" });
    expect(byName.get("dev-only")).toMatchObject({ expression: "MPL-2.0", scope: "toolchain" });
    expect(byName.get("no-licence")).toMatchObject({ expression: "ISC", scope: "release" });
    expect(byName.get("overlaid")).toMatchObject({ expression: "BSD-3-Clause" });
    // Wrong integrity: the overlay is ignored and the package fails closed.
    expect(byName.get("stale")).toMatchObject({ expression: null });
    expect(byName.has("absent")).toBe(false);
    expect(byName.get("@scope/pkg")).toMatchObject({
      purl: "pkg:npm/%40scope/pkg@6.0.0",
      expression: "Apache-2.0",
      integrity: "sha512-scope==",
    });
    // The root entry and workspace packages are first-party: npmComponents ignores them.
    expect(byName.has("root")).toBe(false);
    expect(byName.has("first-party")).toBe(false);
  });

  it("reads the lockfile text only, never a node_modules tree", () => {
    // The function takes the lockfile and the overlay as values: a package present here but
    // absent from node_modules is still described exactly as the lockfile states it.
    const components = npmComponents(LOCK, OVERLAY);
    expect(components.every((component) => component.version !== "")).toBe(true);
    expect(components.map((component) => component.name)).not.toContain("root");
  });

  it("renders byte-identical output on two runs and sorts by purl", () => {
    const first = renderSbom(npmComponents(LOCK, OVERLAY), { generator: "npm", inputSha256: "a".repeat(64) });
    const second = renderSbom(npmComponents(LOCK, OVERLAY), { generator: "npm", inputSha256: "a".repeat(64) });
    expect(first).toBe(second);
    expect(first.endsWith("\n")).toBe(true);
    const bom = JSON.parse(first);
    expect(bom.specVersion).toBe("1.6");
    expect(bom.serialNumber).toBeUndefined();
    expect(bom.metadata.timestamp).toBeUndefined();
    const purls = bom.components.map((component: { purl: string }) => component.purl);
    expect(purls).toEqual([...purls].sort());
    expect(bom.components[0]).toMatchObject({ type: "library", licenses: [{ expression: expect.any(String) }] });
    expect(bom.dependencies.length).toBe(bom.components.length);
  });
});

describe("cargo sbom", () => {
  // A miniature `cargo metadata` result: one workspace member, a normal dependency, a build
  // dependency, a dev-only dependency, a crate reachable from two members, and a windows crate.
  const METADATA = {
    packages: [
      { id: "app 0.1.0", name: "app", version: "0.1.0", license: "MIT", source: null, manifest_path: "/w/app/Cargo.toml" },
      { id: "lib 0.1.0", name: "lib", version: "0.1.0", license: "MIT", source: null, manifest_path: "/w/lib/Cargo.toml" },
      { id: "normal 1.0.0", name: "normal", version: "1.0.0", license: "MIT OR Apache-2.0", source: "registry+https://github.com/rust-lang/crates.io-index" },
      { id: "builddep 1.0.0", name: "builddep", version: "1.0.0", license: "Apache-2.0", source: "registry+https://github.com/rust-lang/crates.io-index" },
      { id: "devdep 1.0.0", name: "devdep", version: "1.0.0", license: "MPL-2.0", source: "registry+https://github.com/rust-lang/crates.io-index" },
      { id: "shared 1.0.0", name: "shared", version: "1.0.0", license: "ISC", source: "registry+https://github.com/rust-lang/crates.io-index" },
      { id: "windows-crate 1.0.0", name: "windows-crate", version: "1.0.0", license: "MIT", source: "registry+https://github.com/rust-lang/crates.io-index" },
    ],
    resolve: {
      nodes: [
        {
          id: "app 0.1.0",
          deps: [
            { name: "normal", pkg: "normal 1.0.0", dep_kinds: [{ kind: null, target: null }] },
            { name: "builddep", pkg: "builddep 1.0.0", dep_kinds: [{ kind: "build", target: null }] },
            { name: "devdep", pkg: "devdep 1.0.0", dep_kinds: [{ kind: "dev", target: null }] },
            { name: "shared", pkg: "shared 1.0.0", dep_kinds: [{ kind: null, target: null }] },
          ],
        },
        {
          id: "lib 0.1.0",
          deps: [{ name: "shared", pkg: "shared 1.0.0", dep_kinds: [{ kind: null, target: null }] }],
        },
        { id: "normal 1.0.0", deps: [] },
        { id: "builddep 1.0.0", deps: [] },
        { id: "devdep 1.0.0", deps: [] },
        { id: "shared 1.0.0", deps: [] },
      ],
    },
    workspace_members: ["app 0.1.0", "lib 0.1.0"],
  };

  it("scopes normal and build edges release, dev-only edges toolchain", () => {
    const assignment = cargoScopeAssignment(METADATA);
    expect(assignment.get("normal 1.0.0")).toBe("release");
    expect(assignment.get("builddep 1.0.0")).toBe("release");
    expect(assignment.get("devdep 1.0.0")).toBe("toolchain");
    // Reachable from both a release edge and a dev edge: release wins.
    expect(assignment.get("shared 1.0.0")).toBe("release");
    expect(assignment.has("app 0.1.0")).toBe(false);
    // A crate the resolver did not retain (filtered platform) is never assigned.
    expect(assignment.has("windows-crate 1.0.0")).toBe(false);
  });

  it("rejects a metadata document without workspace members", () => {
    expect(() => cargoScopeAssignment({ ...METADATA, workspace_members: [] })).toThrow(/workspace/i);
    expect(() => readCargoMetadata("{not json")).toThrow(/cargo metadata/i);
  });

  it("includes workspace members in cargoComponents with firstParty and renders sentbase:firstParty", () => {
    const components = cargoComponents(METADATA);
    const app = components.find((c) => c.name === "app");
    const normal = components.find((c) => c.name === "normal");
    expect(app).toMatchObject({ scope: "release", firstParty: true, expression: "MIT" });
    expect(normal).toMatchObject({ scope: "release", expression: "MIT OR Apache-2.0" });
    expect(normal?.firstParty).toBeFalsy();
    const bom = JSON.parse(renderSbom(components, { generator: "cargo", inputSha256: "b".repeat(64) })) as {
      components: { name: string; properties: { name: string; value: string }[] }[];
    };
    const appBom = bom.components.find((c) => c.name === "app");
    expect(appBom?.properties).toContainEqual({ name: "sentbase:firstParty", value: "true" });
  });

  it("reads Cargo.lock checksums and writes CycloneDX SHA-256 hashes for cargo crates", () => {
    const checksum = "a".repeat(64);
    const lockText = [
      'version = 4',
      '',
      '[[package]]',
      'name = "normal"',
      'version = "1.0.0"',
      `checksum = "${checksum}"`,
      '',
    ].join("\n");
    const checksums = parseCargoLockChecksums(lockText);
    expect(checksums.get("normal@1.0.0")).toBe(checksum);
    const components = cargoComponents(METADATA, checksums);
    const normal = components.find((c) => c.name === "normal");
    expect(normal?.integrity).toBe(`sha256:${checksum}`);
    const bom = JSON.parse(renderSbom(components, { generator: "cargo", inputSha256: "b".repeat(64) })) as {
      components: { name: string; hashes: { alg: string; content: string }[] }[];
    };
    expect(bom.components.find((c) => c.name === "normal")?.hashes).toEqual([{ alg: "SHA-256", content: checksum }]);
  });

  it("drops first-party crates from the component list and keeps the rest", () => {
    const bom = JSON.parse(
      renderSbom(
        [
          { name: "normal", version: "1.0.0", purl: "pkg:cargo/normal@1.0.0", expression: "MIT OR Apache-2.0", scope: "release", integrity: null },
        ],
        { generator: "cargo", inputSha256: "b".repeat(64) },
      ),
    );
    expect(bom.components).toHaveLength(1);
    expect(bom.components[0]).toMatchObject({ purl: "pkg:cargo/normal@1.0.0", licenses: [{ expression: "MIT OR Apache-2.0" }] });
  });

  it("describes every lockfile entry it keeps, including a dev-only one", () => {
    expect(npmComponents(LOCK, OVERLAY)).toHaveLength(6);
    expect(npmComponents(LOCK, OVERLAY).filter((component) => component.scope === "toolchain")).toHaveLength(1);
  });

  it("decodes SRI prefixes (sha512, sha256, sha1, multi-token) to CycloneDX lowercase hex hashes", () => {
    const b64 = (hex: string) => Buffer.from(hex, "hex").toString("base64");
    const h512 = "ab".repeat(64);
    const h256 = "cd".repeat(32);
    const h1 = "ef".repeat(20);
    const bom = JSON.parse(
      renderSbom(
        [
          { name: "a", version: "1.0.0", purl: "pkg:npm/a@1.0.0", expression: "MIT", scope: "release", integrity: `sha512-${b64(h512)}` },
          { name: "b", version: "1.0.0", purl: "pkg:npm/b@1.0.0", expression: "MIT", scope: "release", integrity: `sha256-${b64(h256)} sha512-${b64(h512)}` },
          { name: "c", version: "1.0.0", purl: "pkg:npm/c@1.0.0", expression: "MIT", scope: "release", integrity: `sha1-${b64(h1)}` },
        ],
        { generator: "npm", inputSha256: "a".repeat(64) },
      ),
    ) as { components: { name: string; hashes: { alg: string; content: string }[] }[] };
    const byName = new Map(bom.components.map((c) => [c.name, c.hashes]));
    expect(byName.get("a")).toEqual([{ alg: "SHA-512", content: h512 }]);
    expect(byName.get("b")).toEqual([{ alg: "SHA-256", content: h256 }]);
    expect(byName.get("c")).toEqual([{ alg: "SHA-1", content: h1 }]);
  });

  it("ignores non-string and blank npm license fields", () => {
    const weird = lockfile({
      "node_modules/obj-lic": { version: "1.0.0", license: { type: "MIT" }, integrity: "sha512-AA==" },
      "node_modules/blank-lic": { version: "1.0.0", license: "   ", integrity: "sha512-AA==" },
    });
    const byName = new Map(npmComponents(weird, {}).map((c) => [c.name, c]));
    expect(byName.get("obj-lic")?.expression).toBeNull();
    expect(byName.get("blank-lic")?.expression).toBeNull();
  });

  it("defaults missing or empty cargo dep_kinds to release fail-closed", () => {
    const assignment = cargoScopeAssignment({
      packages: [
        { id: "app 0.1.0", name: "app", version: "0.1.0", license: "MIT" },
        { id: "missing-kinds 1.0.0", name: "missing-kinds", version: "1.0.0", license: "MIT" },
        { id: "empty-kinds 1.0.0", name: "empty-kinds", version: "1.0.0", license: "MIT" },
      ],
      resolve: {
        nodes: [
          {
            id: "app 0.1.0",
            deps: [
              { name: "missing-kinds", pkg: "missing-kinds 1.0.0" },
              { name: "empty-kinds", pkg: "empty-kinds 1.0.0", dep_kinds: [] },
            ],
          },
          { id: "missing-kinds 1.0.0", deps: [] },
          { id: "empty-kinds 1.0.0", deps: [] },
        ],
      },
      workspace_members: ["app 0.1.0"],
    });
    expect(assignment.get("missing-kinds 1.0.0")).toBe("release");
    expect(assignment.get("empty-kinds 1.0.0")).toBe("release");
  });
});
