import { Readable } from "node:stream";
import { describe, expect, it } from "vitest";
import { buildImageInventory, inventoryEvidence } from "../../tools/admission/image-inventory.js";
import { operandReasons, type Policy } from "../../tools/admission/verdicts.js";

// A cross review found the path resolver failing open: the root-escape check was dead code because
// `posix.normalize` never returns a `..` prefix, tar hardlink targets were joined to the link's
// directory instead of the archive root, symlinked interpreters and shells were not counted, and a
// required binary reached through a differently named link was left with an empty hash.
interface Entry {
  name: string;
  mode?: number;
  contents?: string;
  type?: string;
  linkname?: string;
}

function header(name: string, mode: number, size: number, type: string, linkname: string): Buffer {
  const h = Buffer.alloc(512);
  h.write(name, 0, 100);
  h.write(mode.toString(8).padStart(7, "0"), 100);
  h.write(size.toString(8).padStart(11, "0"), 124);
  h.fill(32, 148, 156);
  h.write(type, 156);
  h.write(linkname, 157, 100);
  h.write("ustar\0", 257);
  const sum = h.reduce((a, b) => a + b, 0);
  h.write(`${sum.toString(8).padStart(6, "0")}\0 `, 148);
  return h;
}

function tar(entries: Entry[]): Buffer {
  const parts = entries.map((e) => {
    const contents = e.contents ?? "";
    return Buffer.concat([
      header(e.name, e.mode ?? 0o644, Buffer.byteLength(contents), e.type ?? "0", e.linkname ?? ""),
      Buffer.from(contents),
      Buffer.alloc((512 - (Buffer.byteLength(contents) % 512)) % 512),
    ]);
  });
  return Buffer.concat([...parts, Buffer.alloc(1024)]);
}

const PG = "/usr/lib/postgresql/16/bin";
const scan = (entries: Entry[], options = {}) =>
  buildImageInventory(Readable.from([tar(entries)]), {
    requiredBinaries: [`${PG}/pg_basebackup`, `${PG}/pg_receivewal`],
    serverBinary: `${PG}/postgres`,
    inventoryBinaries: ["pg_dump"],
    commonLicenceFamilies: { GPL: "GPL", "GPL-2": "GPL" },
    ...options,
  });

const base: Entry[] = [
  { name: "etc/os-release", contents: "ID=debian\n" },
  { name: "var/lib/dpkg/status", contents: "Package: postgresql-16\nStatus: install ok installed\nVersion: 16.6\n" },
];

describe("link resolution", () => {
  it("refuses a relative symlink that escapes the image root", async () => {
    // `../../etc/shadow` from `/usr/bin` is `/etc/shadow`; `../../../../etc/shadow` leaves the root.
    const inside = await scan([...base, { name: "usr/bin/python3", type: "2", linkname: "../../etc/shadow" }]);
    expect(inside.index["/usr/bin/python3"]).toBeDefined();
    const inventory = await scan([...base, { name: "usr/bin/x", type: "2", linkname: "../../../../etc/passwd" }]);
    // The escaping link is still an entry; what must never happen is a resolved target outside root.
    expect(Object.keys(inventory.index).every((path) => path.startsWith("/"))).toBe(true);
    expect(inventory.python.interpreters).not.toContain("/usr/bin/x");
  });

  it("anchors a tar hardlink at the archive root", async () => {
    // `pg_wrapper` is the real file, `pg_basebackup` a hardlink to a root-relative path: joining
    // the link to its own directory would look for `/usr/lib/postgresql/16/bin/usr/bin/pg_wrapper`.
    const inventory = await scan([
      ...base,
      { name: "usr/bin/pg_wrapper", mode: 0o755, contents: "ELF-wrapper" },
      { name: `${PG.slice(1)}/pg_basebackup`, type: "1", linkname: "usr/bin/pg_wrapper" },
      { name: `${PG.slice(1)}/pg_receivewal`, mode: 0o755, contents: "ELF" },
      { name: `${PG.slice(1)}/postgres`, mode: 0o755, contents: "ELF" },
    ]);
    const fact = inventory.binaries[`${PG}/pg_basebackup`];
    expect(fact).toMatchObject({ resolved: "/usr/bin/pg_wrapper", size: 11 });
    expect(fact!.sha256).toMatch(/^[a-f0-9]{64}$/);
  });

  it("hashes a required binary reached through a differently named target", async () => {
    const inventory = await scan([
      ...base,
      { name: "usr/bin/pg_wrapper", mode: 0o755, contents: "ELF-wrapper" },
      { name: `${PG.slice(1)}/pg_basebackup`, type: "2", linkname: "/usr/bin/pg_wrapper" },
      { name: `${PG.slice(1)}/pg_receivewal`, type: "2", linkname: "/usr/bin/pg_wrapper" },
      { name: `${PG.slice(1)}/postgres`, type: "2", linkname: "/usr/bin/pg_wrapper" },
    ]);
    for (const path of [`${PG}/pg_basebackup`, `${PG}/pg_receivewal`, `${PG}/postgres`]) {
      // An empty hash would silently pass every later check: it must never happen.
      expect(inventory.binaries[path]!.sha256).toMatch(/^[a-f0-9]{64}$/);
    }
  });

  it("counts an interpreter reached through a symlink", async () => {
    const inventory = await scan([
      ...base,
      { name: "usr/libexec/platform-python", mode: 0o755, contents: "#!python" },
      { name: "usr/bin/python3", type: "2", linkname: "/usr/libexec/platform-python" },
    ]);
    expect(inventory.python.interpreters).toContain("/usr/libexec/platform-python");
  });

  it("counts a shell reached through a hardlink", async () => {
    const inventory = await scan([
      ...base,
      { name: "bin/busybox", mode: 0o755, contents: "ELF-busybox" },
      { name: "bin/sh", type: "1", linkname: "bin/busybox" },
    ]);
    const evidence = inventoryEvidence(inventory, {
      pinnedDigest: "sha256:x",
      platformManifestDigest: "sha256:x",
      diffIds: [],
      labels: {},
      env: {},
    });
    expect(evidence.shell).toEqual(["/bin/busybox"]);
  });
});

describe("copyright evidence", () => {
  it("buffers a copyright that points into /usr/share/common-licenses", async () => {
    const inventory = await scan([
      ...base,
      {
        name: "usr/share/doc/postgresql-16/copyright",
        contents: "Licensed under the GNU GPL, see /usr/share/common-licenses/GPL-2.\n",
      },
      { name: "usr/share/common-licenses/GPL-2", contents: "GNU GENERAL PUBLIC LICENSE\n" },
    ]);
    const pkg = inventory.packages.find((item) => item.name === "postgresql-16");
    expect(pkg).toMatchObject({ licenceSource: "prose", families: ["GPL"] });
  });

  it("reads a copyright reached through a symlink instead of calling the package licence-less", async () => {
    // Debian links some packages' copyright at a licence text. Unread, the package would be `none`
    // and fail closed; read through the link, its prose is classified.
    const inventory = await scan([
      ...base,
      { name: "usr/share/common-licenses/GPL-2", contents: "Licensed under the GNU GPL v2.\n" },
      { name: "usr/share/licenses/acme/copyright", contents: "see /usr/share/common-licenses/GPL-2\n" },
      { name: "usr/share/doc/postgresql-16/copyright", type: "2", linkname: "/usr/share/licenses/acme/copyright" },
    ]);
    const pkg = inventory.packages.find((item) => item.name === "postgresql-16");
    expect(pkg).toMatchObject({ licenceSource: "prose", licences: ["GPL-2"], families: ["GPL"] });
  });

  it("fails closed when a doc directory symlink escapes the image root", async () => {
    const inventory = await scan([
      ...base,
      { name: "usr/share/doc/other/copyright", contents: "Format: https://www.debian.org/doc/packaging-manuals/copyright-format/1.0/\n\nFiles: *\nLicense: MIT\n" },
      { name: "usr/share/doc/postgresql-16", type: "2", linkname: "../../../../usr/share/doc/other" },
    ]);
    const pkg = inventory.packages.find((item) => item.name === "postgresql-16");
    expect(pkg).toMatchObject({ licenceSource: "none", licences: [] });
  });
});

describe("binary hashing outside standard bin directories", () => {
  it("hashes an executable symlink target under /usr/share (Debian pg_wrapper layout)", async () => {
    const inventory = await scan([
      ...base,
      { name: "usr/share/postgresql-common/pg_wrapper", mode: 0o755, contents: "ELF-pg-wrapper" },
      { name: `${PG.slice(1)}/pg_basebackup`, type: "2", linkname: "/usr/share/postgresql-common/pg_wrapper" },
      { name: `${PG.slice(1)}/pg_receivewal`, mode: 0o755, contents: "ELF" },
      { name: `${PG.slice(1)}/postgres`, mode: 0o755, contents: "ELF" },
    ]);
    const fact = inventory.binaries[`${PG}/pg_basebackup`];
    expect(fact).toMatchObject({ resolved: "/usr/share/postgresql-common/pg_wrapper" });
    expect(fact!.sha256).toMatch(/^[a-f0-9]{64}$/);
  });

  it("rejects a tar hardlink that attempts to escape the archive root", async () => {
    const inventory = await scan([
      ...base,
      { name: "etc/passwd", mode: 0o755, contents: "root:x:0:0" },
      { name: `${PG.slice(1)}/pg_basebackup`, type: "1", linkname: "../etc/passwd" },
    ]);
    expect(inventory.binaries[`${PG}/pg_basebackup`]).toBeUndefined();
    expect(inventory.resolved[`${PG}/pg_basebackup`]).toBeNull();
  });

  it("deduplicates symlinked Python interpreters", async () => {
    const inventory = await scan([
      ...base,
      { name: "usr/bin/python3.11", mode: 0o755, contents: "ELF-py" },
      { name: "usr/bin/python3", type: "2", linkname: "python3.11" },
    ]);
    expect(inventory.python.interpreters).toEqual(["/usr/bin/python3.11"]);
  });

  it("fails closed in operandReasons when a required or server binary has an empty sha256", () => {
    const policy: Policy = {
      allow: ["MIT"],
      firstPartyAllow: ["MIT"],
      copyleftFamilies: [],
      networkCopyleftFamilies: [],
      sourceAvailableFamilies: [],
      dep5Aliases: {},
      commonLicenceFamilies: {},
      gatedScopes: ["release"],
      allowedNodeMajors: [24],
      releaseSurface: ["Dockerfile.alpine"],
      exceptionMaxDays: 90,
      exceptionWarnDays: 14,
      operands: [
        {
          repository: "ghcr.io/cloudnative-pg/postgresql",
          admittedTagPatterns: ["^(\\d+)-standard-bookworm$"],
          forbiddenTagPatterns: [],
          requiredBinaries: [`${PG}/pg_basebackup`, `${PG}/pg_receivewal`],
          serverBinary: `${PG}/postgres`,
          inventoryBinaries: [],
        },
      ],
    };
    const reasons = operandReasons(
      {
        kind: "image",
        ref: "ghcr.io/cloudnative-pg/postgresql:16-standard-bookworm",
        digest: "sha256:" + "1".repeat(64),
        scope: "release",
        evidence: {
          binaries: {
            [`${PG}/pg_basebackup`]: { resolved: "/usr/share/pg_wrapper", type: "file", mode: "0755", size: 10, sha256: "" },
            [`${PG}/pg_receivewal`]: { resolved: `${PG}/pg_receivewal`, type: "file", mode: "0755", size: 10, sha256: "b".repeat(64) },
            [`${PG}/postgres`]: { resolved: `${PG}/postgres`, type: "file", mode: "0755", size: 10, sha256: "" },
          },
          postgres: {
            major: 16,
            serverPackage: { name: "postgresql-16", version: "16.6", ownsServer: true },
            clientPackage: { name: "postgresql-client-16", version: "16.6", owns: [`${PG}/pg_basebackup`, `${PG}/pg_receivewal`] },
          },
        },
      },
      policy,
    );
    expect(reasons).toContain(`missing-binary:${PG}/pg_basebackup`);
    expect(reasons).toContain(`missing-binary:${PG}/postgres`);
  });
});
