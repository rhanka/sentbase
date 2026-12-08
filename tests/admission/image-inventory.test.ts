import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Readable } from "node:stream";
import { describe, expect, it } from "vitest";
import { writeStable } from "../../tools/admission/common.js";
import { buildImageInventory, inventoryEvidence } from "../../tools/admission/image-inventory.js";
import { scanTar } from "../../tools/cnpg-lab/tar.js";

// Tar fixtures are built in memory, as in tests/cnpg-lab/step1.test.ts: no committed fixture file
// carries a Python extension or marker name.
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
const scan = (entries: Entry[]) => buildImageInventory(Readable.from([tar(entries)]), options);

const REQUIRED = [`${PG}/pg_basebackup`, `${PG}/pg_receivewal`];
const options = {
  requiredBinaries: REQUIRED,
  serverBinary: `${PG}/postgres`,
  inventoryBinaries: ["pg_dump", "pg_restore"],
  commonLicenceFamilies: { GPL: "GPL", "GPL-1": "GPL", "GPL-2": "GPL", "GPL-3": "GPL", LGPL: "LGPL" },
};

const osRelease = 'ID=debian\nVERSION_ID="12"\n';

const dpkgStatus = [
  "Package: postgresql-16",
  "Status: install ok installed",
  "Version: 16.6-1.pgdg120+1",
  "Architecture: amd64",
  "",
  "Package: postgresql-client-16",
  "Status: install ok installed",
  "Version: 16.6-1.pgdg120+1",
  "Architecture: amd64",
  "",
].join("\n");

const listFile = (paths: string[]) => paths.map((path) => `${path}\n`).join("");


// The admitted operand shape: both binaries executable, owned by the right packages, same version.
function operand(overrides: Entry[] = []): Entry[] {
  return [
    { name: "etc/os-release", contents: osRelease },
    { name: "var/lib/dpkg/status", contents: dpkgStatus },
    {
      name: "var/lib/dpkg/info/postgresql-16.list",
      contents: listFile([`${PG}/postgres`, `${PG}/pg_ctl`, "/usr/share/doc/postgresql-16/copyright"]),
    },
    {
      name: "var/lib/dpkg/info/postgresql-client-16.list",
      contents: listFile([`${PG}/pg_basebackup`, `${PG}/pg_receivewal`, `${PG}/pg_dump`, `${PG}/pg_restore`]),
    },
    { name: `${PG.slice(1)}/postgres`, mode: 0o755, contents: "ELF-server" },
    { name: `${PG.slice(1)}/pg_basebackup`, mode: 0o755, contents: "ELF-basebackup" },
    { name: `${PG.slice(1)}/pg_receivewal`, mode: 0o755, contents: "ELF-receivewal" },
    { name: `${PG.slice(1)}/pg_dump`, mode: 0o755, contents: "ELF-dump" },
    { name: `${PG.slice(1)}/pg_restore`, mode: 0o755, contents: "ELF-restore" },
    ...overrides,
  ];
}

describe("image inventory: required binaries", () => {
  it("resolves both required binaries to executable regular files", async () => {
    const inventory = await scan(operand());
    for (const path of REQUIRED) {
      expect(inventory.binaries[path]).toMatchObject({ type: "file", mode: "0755", size: 14 });
      expect(inventory.binaries[path]!.sha256).toMatch(/^[a-f0-9]{64}$/);
    }
    expect(inventory.inventoryBinaries).toEqual({ pg_dump: [`${PG}/pg_dump`], pg_restore: [`${PG}/pg_restore`] });
  });

  it("reports an absent binary and a zero-byte binary", async () => {
    const missing = await scan(operand().filter((e) => !e.name.endsWith("pg_receivewal")));
    expect(missing.binaries[`${PG}/pg_receivewal`]).toBeUndefined();
    const empty = await scan(
      operand([
        { name: `${PG.slice(1)}/pg_receivewal`, mode: 0o755, contents: "" },
        { name: `${PG.slice(1)}/pg_receivewal`, mode: 0o755, contents: "" },
      ]),
    );
    expect(empty.binaries[`${PG}/pg_receivewal`]).toMatchObject({ size: 0 });
  });

  it("reports a binary without an execute bit", async () => {
    const inventory = await scan([
      ...operand().filter((e) => !e.name.endsWith("pg_receivewal")),
      { name: `${PG.slice(1)}/pg_receivewal`, mode: 0o644, contents: "ELF" },
    ]);
    expect(inventory.binaries[`${PG}/pg_receivewal`]).toMatchObject({ type: "file", mode: "0644" });
  });

  it("resolves through a hardlink and through a symlink to the final regular file", async () => {
    const viaHardlink = await scan([
      ...operand().filter((e) => !e.name.endsWith("pg_receivewal")),
      { name: `${PG.slice(1)}/pg_receivewal`, type: "1", linkname: `${PG}/pg_basebackup` },
    ]);
    // Same inode, same mode and size as the target; the hash is the target's.
    expect(viaHardlink.binaries[`${PG}/pg_receivewal`]).toMatchObject({ type: "file", mode: "0755", size: 14 });

    const viaSymlink = await scan([
      ...operand().filter((e) => !e.name.endsWith("pg_receivewal")),
      { name: `${PG.slice(1)}/pg_receivewal`, type: "2", linkname: "/usr/bin/wal-tool" },
      { name: "usr/bin/wal-tool", mode: 0o755, contents: "ELF-real" },
    ]);
    expect(viaSymlink.binaries[`${PG}/pg_receivewal`]).toMatchObject({ type: "file", mode: "0755", size: 8 });
  });

  it("follows a relative symlink chain and rejects a dangling link or one escaping the root", async () => {
    // Two relative hops: `pg_receivewal` -> `receivewal-real`, then four levels up to /usr/bin.
    const relative = await scan([
      ...operand().filter((e) => !e.name.endsWith("pg_receivewal")),
      { name: `${PG.slice(1)}/pg_receivewal`, type: "2", linkname: "receivewal-real" },
      { name: `${PG.slice(1)}/receivewal-real`, type: "2", linkname: "../../../../bin/receivewal" },
      { name: "usr/bin/receivewal", mode: 0o755, contents: "ELF-chain" },
    ]);
    expect(relative.binaries[`${PG}/pg_receivewal`]).toMatchObject({ type: "file", size: 9 });

    const dangling = await scan([
      ...operand().filter((e) => !e.name.endsWith("pg_receivewal")),
      { name: `${PG.slice(1)}/pg_receivewal`, type: "2", linkname: "/usr/bin/nowhere" },
    ]);
    expect(dangling.binaries[`${PG}/pg_receivewal`]).toBeUndefined();

    const escaping = await scan([
      ...operand().filter((e) => !e.name.endsWith("pg_receivewal")),
      { name: `${PG.slice(1)}/pg_receivewal`, type: "2", linkname: "/../../outside" },
    ]);
    expect(escaping.binaries[`${PG}/pg_receivewal`]).toBeUndefined();
  });

  it("never counts a symlink as executable by itself", async () => {
    const inventory = await scan([
      { name: "usr/bin/shell", type: "2", linkname: "/bin/busybox" },
      { name: "bin/busybox", mode: 0o755, contents: "ELF" },
    ]);
    expect(inventory.index["/usr/bin/shell"]).toMatchObject({ type: "symlink" });
  });
});

describe("image inventory: postgres ownership", () => {
  it("records the server and client packages with their versions", async () => {
    const inventory = await scan(operand());
    expect(inventory.postgres).toMatchObject({
      major: 16,
      serverPackage: { name: "postgresql-16", version: "16.6-1.pgdg120+1", ownsServer: true },
      clientPackage: { owns: [`${PG}/pg_basebackup`, `${PG}/pg_receivewal`] },
    });
  });

  it("reports a client package of another major and a version mismatch", async () => {
    const otherMajor = await scan(
      operand([
        {
          name: "var/lib/dpkg/info/postgresql-client-16.list",
          contents: listFile(["/usr/lib/postgresql/17/bin/pg_basebackup", "/usr/lib/postgresql/17/bin/pg_receivewal"]),
        },
      ]),
    );
    expect(otherMajor.postgres.clientPackage?.owns).toEqual([]);

    const mismatch = await scan(
      operand([
        {
          name: "var/lib/dpkg/status",
          // The server package moved to a newer version than the client package.
          contents: dpkgStatus.replace(/-16\nStatus: install ok installed\nVersion: 16.6/, "-16\nStatus: install ok installed\nVersion: 16.4"),
        },
      ]),
    );
    expect(mismatch.postgres.serverPackage?.version).not.toBe(mismatch.postgres.clientPackage?.version);
  });
});

describe("image inventory: python evidence", () => {
  it("records each category separately", async () => {
    const inventory = await scan([
      { name: "usr/bin/python3.11", mode: 0o755, contents: "ELF" },
      { name: "usr/local/bin/pypy3", mode: 0o755, contents: "ELF" },
      { name: "usr/lib/libpython3.11.so.1.0", mode: 0o644, contents: "ELF" },
      { name: "usr/lib/python3/dist-packages/__pycache__/mod.cpython-311.pyc", contents: "bytecode" },
      { name: "opt/app/pyvenv.cfg", contents: "home = /usr/bin\n" },
      { name: "usr/local/bin/entry", mode: 0o755, contents: "#!/usr/bin/env python3\nprint(1)\n" },
    ]);
    expect(inventory.python.interpreters).toEqual(["/usr/bin/python3.11", "/usr/local/bin/pypy3"]);
    expect(inventory.python.libraries).toEqual(["/usr/lib/libpython3.11.so.1.0"]);
    expect(inventory.python.markers).toEqual([
      "/opt/app/pyvenv.cfg",
      "/usr/lib/python3/dist-packages/__pycache__/mod.cpython-311.pyc",
    ]);
    expect(inventory.python.shebangs).toEqual(["/usr/local/bin/entry"]);
  });

  it("records a dpkg package, a status.d entry and an apk py3 package", async () => {
    const dpkgPython = await scan([
      { name: "var/lib/dpkg/status", contents: "Package: python3-minimal\nStatus: install ok installed\nVersion: 3.11.2-1\n" },
    ]);
    expect(dpkgPython.python.packages).toEqual(["dpkg:python3-minimal"]);

    const statusD = await scan([
      { name: "var/lib/dpkg/status.d/libpython3.11", contents: "Package: libpython3.11\nStatus: install ok installed\nVersion: 3.11.2-1\n" },
    ]);
    expect(statusD.python.packages).toEqual(["dpkg:libpython3.11"]);

    const apk = await scan([
      { name: "lib/apk/db/installed", contents: "P:py3-certifi\nV:2024.2.2-r0\nA:x86_64\nL:MIT\n" },
    ]);
    expect(apk.python.packages).toEqual(["apk:py3-certifi"]);
  });

  it("finds nothing in a clean image", async () => {
    const inventory = await scan(operand());
    expect(inventory.python).toEqual({ interpreters: [], libraries: [], packages: [], markers: [], shebangs: [] });
  });
});

describe("image inventory: licences", () => {
  it("reads an apk L: field as an SPDX expression", async () => {
    const inventory = await scan([
      { name: "lib/apk/db/installed", contents: "P:busybox\nV:1.36.1-r0\nA:x86_64\nL:GPL-2.0-only\n" },
      { name: "usr/share/doc/busybox/copyright", contents: "not a dep5 file\n" },
    ]);
    expect(inventory.packages).toContainEqual(
      expect.objectContaining({ origin: "apk", name: "busybox", licenceSource: "apk-L", licences: ["GPL-2.0-only"] }),
    );
  });

  it("reads DEP-5 stanzas, including a short name that needs the alias table", async () => {
    const inventory = await scan(
      operand([
        {
          name: "usr/share/doc/postgresql-16/copyright",
          contents: "Format: https://www.debian.org/doc/packaging-manuals/copyright-format/1.0/\n\nLicense: Expat\n text\n\nLicense: PostgreSQL\n text\n",
        },
      ]),
    );
    expect(inventory.packages).toContainEqual(
      expect.objectContaining({
        origin: "dpkg",
        name: "postgresql-16",
        licenceSource: "dep5",
        licences: ["Expat", "PostgreSQL"],
      }),
    );
  });

  it("follows a doc directory that is a symlink to another package", async () => {
    const inventory = await scan(
      operand([
        { name: "usr/share/doc/postgresql-client-16", type: "2", linkname: "postgresql-16" },
        {
          name: "usr/share/doc/postgresql-16/copyright",
          contents: "Format: https://www.debian.org/doc/packaging-manuals/copyright-format/1.0/\n\nLicense: Expat\n",
        },
      ]),
    );
    expect(inventory.packages).toContainEqual(expect.objectContaining({ name: "postgresql-client-16", licences: ["Expat"] }));
  });

  it("reads a prose copyright as common-licences families", async () => {
    const inventory = await scan(
      operand([
        {
          name: "usr/share/doc/postgresql-16/copyright",
          contents: "This package is distributed under the GNU General Public License, see\n/usr/share/common-licenses/GPL-2 for details.\n",
        },
      ]),
    );
    expect(inventory.packages).toContainEqual(
      expect.objectContaining({ name: "postgresql-16", licenceSource: "prose", licences: ["GPL-2"], families: ["GPL"] }),
    );
  });

  it("marks a package with no copyright file", async () => {
    const inventory = await scan(operand());
    expect(inventory.packages.every((pkg) => pkg.licenceSource !== "none" || pkg.licences.length === 0)).toBe(true);
  });

  it("uploads the os-release facts", async () => {
    const inventory = await scan(operand());
    expect(inventory.osRelease).toEqual({ id: "debian", versionId: "12" });
  });
});

// A cross review found the DEP-5 reader corrupting its input: `or`/`with` were split as bare
// words, a copyright without any `License:` stanza came back as "no licences" instead of a package
// whose licence is unknown, and deactivated packages were admitted.
describe("image inventory: DEP-5 and dpkg boundaries", () => {
  const dep5 = (...paragraphs: string[]) =>
    ["Format: https://www.debian.org/doc/packaging-manuals/copyright-format/1.0/", ...paragraphs].join("\n\n");

  it("keeps the lowercase \"or\" of a DEP-5 licence field inside one expression", async () => {
    const inventory = await scan(
      operand([
        {
          name: "usr/share/doc/postgresql-16/copyright",
          contents: dep5("Files: *\nLicense: GPL-2.0-only or PostgreSQL\n text"),
        },
      ]),
    );
    expect(inventory.packages).toContainEqual(
      expect.objectContaining({ name: "postgresql-16", licences: ["GPL-2.0-only or PostgreSQL"] }),
    );
  });

  it("keeps a \"with\" exception clause inside one expression", async () => {
    const inventory = await scan(
      operand([
        {
          name: "usr/share/doc/postgresql-16/copyright",
          contents: dep5("Files: *\nLicense: Apache-2.0 with LLVM-exception\n text"),
        },
      ]),
    );
    expect(inventory.packages).toContainEqual(
      expect.objectContaining({ name: "postgresql-16", licences: ["Apache-2.0 with LLVM-exception"] }),
    );
  });

  it("keeps one expression per DEP-5 stanza, in file order", async () => {
    const inventory = await scan(
      operand([
        {
          name: "usr/share/doc/postgresql-16/copyright",
          contents: dep5("Files: *\nLicense: Expat\n text", "Files: debian/*\nLicense: PostgreSQL\n text"),
        },
      ]),
    );
    // The reader returns one expression per DEP-5 field; verdicts decides how they combine.
    expect(inventory.packages).toContainEqual(
      expect.objectContaining({ name: "postgresql-16", licences: ["Expat", "PostgreSQL"] }),
    );
  });

  it("reads a files stanza License too, ignoring comment lines", async () => {
    const inventory = await scan(
      operand([
        {
          name: "usr/share/doc/postgresql-16/copyright",
          contents: dep5("Files: *\nCopyright: someone\nLicense: ISC\n #License: GPL-3.0-only\n text"),
        },
      ]),
    );
    expect(inventory.packages).toContainEqual(expect.objectContaining({ name: "postgresql-16", licences: ["ISC"] }));
  });

  it("emits NOASSERTION when a Files paragraph has an inline-only or missing License", async () => {
    const inlineOnly = await scan(
      operand([
        {
          name: "usr/share/doc/postgresql-16/copyright",
          contents: dep5(
            "Files: *\nCopyright: someone\nLicense:\n Inline custom terms only",
            "Files: debian/*\nCopyright: packager\nLicense: MIT",
          ),
        },
      ]),
    );
    expect(inlineOnly.packages).toContainEqual(
      expect.objectContaining({
        name: "postgresql-16",
        licenceSource: "dep5",
        licences: ["NOASSERTION", "MIT"],
      }),
    );

    const missingLicense = await scan(
      operand([
        {
          name: "usr/share/doc/postgresql-16/copyright",
          contents: dep5(
            "Files: *\nCopyright: someone",
            "Files: debian/*\nCopyright: packager\nLicense: MIT",
          ),
        },
      ]),
    );
    expect(missingLicense.packages).toContainEqual(
      expect.objectContaining({
        name: "postgresql-16",
        licenceSource: "dep5",
        licences: ["NOASSERTION", "MIT"],
      }),
    );
  });

  it("fails closed on a DEP-5 file that states no licence at all", async () => {
    const inventory = await scan(
      operand([{ name: "usr/share/doc/postgresql-16/copyright", contents: dep5("Files: *\n text") }]),
    );
    // A Files paragraph without License emits NOASSERTION so the package fails closed.
    expect(inventory.packages).toContainEqual(
      expect.objectContaining({ name: "postgresql-16", licenceSource: "dep5", licences: ["NOASSERTION"] }),
    );
  });

  it.each([
    ["deinstall ok config-files", false],
    ["install ok not-installed", false],
    ["install ok half-installed", false],
    ["install ok unpacked", false],
    ["unknown ok installed", true],
    ["hold ok installed", true],
    ["install ok installed", true],
  ])("admits a dpkg package when the third Status word is installed: %s", (status, admitted) => {
    const body = ["Package: postgresql-16", `Status: ${status}`, "Version: 16.6-1", "", "Package: busybox", "Status: install ok installed", "Version: 1.36.1", ""].join("\n");
    return scan(operand([{ name: "var/lib/dpkg/status", contents: body }])).then((inventory) => {
      const names = inventory.packages.map((pkg) => pkg.name);
      expect(names.includes("postgresql-16")).toBe(admitted);
      expect(names).toContain("busybox");
    });
  });

  it("admits a dpkg stanza and a status.d fragment without a Status field so evaluation fails closed", async () => {
    const body = ["Package: postgresql-16", "Version: 16.6-1", "", "Package: busybox", "Status: install ok installed", "Version: 1.36.1", ""].join("\n");
    const inventory = await scan(operand([{ name: "var/lib/dpkg/status", contents: body }]));
    expect(inventory.packages.map((pkg) => pkg.name)).toContain("postgresql-16");

    const statusD = await scan([
      { name: "var/lib/dpkg/status.d/distroless-base", contents: "Package: distroless-base\nVersion: 12.0\n" },
    ]);
    expect(statusD.packages).toContainEqual(
      expect.objectContaining({ origin: "dpkg", name: "distroless-base", licenceSource: "none" }),
    );
  });
});

describe("image inventory: evidence shape", () => {
  it("builds the committed evidence object with intrinsic facts only", async () => {
    const inventory = await scan(operand());
    const evidence = inventoryEvidence(inventory, {
      pinnedDigest: "sha256:abc",
      platformManifestDigest: "sha256:def",
      diffIds: ["sha256:1"],
      labels: {},
      env: {},
    });
    expect(evidence).toMatchObject({
      pinnedDigest: "sha256:abc",
      platform: "linux/amd64",
      config: { diffIds: ["sha256:1"] },
      upstreamSbom: { present: false, sha256: null, packageCount: 0, applicationPackageCount: 0 },
      scanner: { version: 2 },
    });
    expect(JSON.stringify(evidence)).not.toMatch(/timestamp|scannedAt|now/);
  });

  it("records barman, barman-cloud-* and wal-g executables in inventoryEvidence and creates parent dirs in writeStable", async () => {
    const inventory = await scan([
      { name: "usr/bin/barman", mode: 0o755, contents: "ELF" },
      { name: "usr/bin/barman-cloud-wal-archive", mode: 0o755, contents: "ELF" },
      { name: "usr/local/bin/wal-g", mode: 0o755, contents: "ELF" },
    ]);
    const evidence = inventoryEvidence(inventory, {
      pinnedDigest: "sha256:" + "a".repeat(64),
      platformManifestDigest: "sha256:" + "a".repeat(64),
      diffIds: [],
      labels: {},
      env: {},
    });
    expect(evidence.barman).toEqual(["/usr/bin/barman"]);
    expect(evidence.barmanCloud).toEqual(["/usr/bin/barman-cloud-wal-archive"]);
    expect(evidence.walG).toEqual(["/usr/local/bin/wal-g"]);

    const dir = mkdtempSync(join(tmpdir(), "sentbase-writestable-"));
    try {
      const nested = join(dir, "a/b/status.json");
      writeStable(nested, { gate: "pass" });
      expect(existsSync(nested)).toBe(true);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("keeps scanTar's result shape when no visitor is given", async () => {
    const result = await scanTar(Readable.from([tar([{ name: "usr/bin/python3", mode: 0o755, contents: "ELF" }])]));
    expect(Object.keys(result).sort()).toEqual(
      ["barman", "barmanCloud", "databases", "fileBytes", "libpython", "packages", "pgBasebackup", "python", "shell", "walG"].sort(),
    );
  });
});

describe("image inventory: oversized buffered entries (fail-closed, no crash)", () => {
  it("buffers a real-sized (~2.1 MiB) Debian copyright file without crashing or flagging oversized", async () => {
    const bigCopyright =
      "Format: https://www.debian.org/doc/packaging-manuals/copyright-format/1.0/\n\nFiles: *\nLicense: MIT\n " +
      "x".repeat(2_050_100) +
      "\n";
    const inventory = await scan([
      {
        name: "var/lib/dpkg/status",
        contents: "Package: libboost-serialization1.74.0\nStatus: install ok installed\nVersion: 1.74.0\n",
      },
      { name: "usr/share/doc/libboost-serialization1.74.0/copyright", contents: bigCopyright },
    ]);
    expect(inventory.oversizedEntries).toEqual([]);
    expect(inventory.truncated).toBe(false);
    expect(inventory.packages).toContainEqual(
      expect.objectContaining({
        origin: "dpkg",
        name: "libboost-serialization1.74.0",
        licenceSource: "dep5",
        licences: ["MIT"],
      }),
    );
  });

  it("records an oversized buffered entry fail-closed instead of crashing or silently skipping", async () => {
    // 1 MiB + 1 byte exceeds MAX_BUFFER for /etc/os-release; 8 MiB + 1 byte exceeds MAX_COPYRIGHT_BYTES.
    const hugeOsRelease = "ID=debian\n" + "a".repeat(1024 * 1024);
    const hugeCopyright = "Format: x\n\nFiles: *\nLicense: MIT\n " + "b".repeat(8 * 1024 * 1024);
    const inventory = await scan([
      { name: "etc/os-release", contents: hugeOsRelease },
      {
        name: "var/lib/dpkg/status",
        contents:
          "Package: huge-pkg\nStatus: install ok installed\nVersion: 1.0\n\n" +
          "Package: small-pkg\nStatus: install ok installed\nVersion: 1.0\n",
      },
      { name: "usr/share/doc/huge-pkg/copyright", contents: hugeCopyright },
      {
        name: "usr/share/doc/small-pkg/copyright",
        contents: "Format: https://www.debian.org/doc/packaging-manuals/copyright-format/1.0/\n\nFiles: *\nLicense: MIT\n",
      },
      { name: "usr/bin/after-huge", mode: 0o755, contents: "ELF" },
    ]);
    // Scan finishes the whole archive: subsequent entries are still indexed and small-pkg parsed.
    expect(inventory.index["/usr/bin/after-huge"]).toBeDefined();
    expect(inventory.packages).toContainEqual(
      expect.objectContaining({ name: "small-pkg", licenceSource: "dep5", licences: ["MIT"] }),
    );
    // The oversized copyright package fails closed with licenceSource: "none".
    expect(inventory.packages).toContainEqual(
      expect.objectContaining({ name: "huge-pkg", licenceSource: "none", licences: [] }),
    );
    // Both oversized entries are explicitly recorded in deterministic sorted order.
    expect(inventory.oversizedEntries).toEqual([
      { path: "/etc/os-release", size: Buffer.byteLength(hugeOsRelease), limit: 1024 * 1024 },
      {
        path: "/usr/share/doc/huge-pkg/copyright",
        size: Buffer.byteLength(hugeCopyright),
        limit: 8 * 1024 * 1024,
      },
    ]);
    expect(inventory.truncated).toBe(false);
    const evidence = inventoryEvidence(inventory, {
      pinnedDigest: "sha256:" + "a".repeat(64),
      platformManifestDigest: "sha256:" + "a".repeat(64),
      diffIds: [],
      labels: {},
      env: {},
    });
    expect(evidence.oversizedEntries).toEqual(inventory.oversizedEntries);
  });

  it("ignores distroless status.d/*.md5sums files instead of buffering them as dpkg status", async () => {
    const hugeMd5 = "0".repeat(1024 * 1024 + 50);
    const inventory = await scan([
      { name: "var/lib/dpkg/status.d/base", contents: "Package: base\nVersion: 1\n" },
      { name: "var/lib/dpkg/status.d/base.md5sums", contents: hugeMd5 },
    ]);
    expect(inventory.oversizedEntries).toEqual([]);
    expect(inventory.packages.map((p) => p.name)).toEqual(["base"]);
  });

  it("catches TarLimitError from scanTar, drains the stream, and records fail-closed oversizedEntries", async () => {
    const archive = tar([
      { name: "usr/bin/big", mode: 0o755, contents: "x".repeat(4096) },
      { name: "usr/bin/after", mode: 0o755, contents: "ELF" },
    ]);
    // Split into multiple chunks to verify the stream is drained cleanly after TarLimitError.
    const chunks = [archive.subarray(0, 1024), archive.subarray(1024, 2048), archive.subarray(2048)];
    let chunksRead = 0;
    const stream = Readable.from(
      (async function* () {
        for (const c of chunks) {
          chunksRead += 1;
          yield c;
        }
      })(),
    );
    const inventory = await buildImageInventory(stream, {
      ...options,
      tarLimits: { maxEntryBytes: 1024 },
    });
    expect(chunksRead).toBe(chunks.length);
    expect(inventory.oversizedEntries).toEqual([{ path: "/usr/bin/big", size: 4096, limit: 1024 }]);
    expect(inventory.truncated).toBe(true);
    const evidence = inventoryEvidence(inventory, {
      pinnedDigest: "sha256:" + "b".repeat(64),
      platformManifestDigest: "sha256:" + "b".repeat(64),
      diffIds: [],
      labels: {},
      env: {},
    });
    expect(evidence.truncated).toBe(true);
  });

  it("records a real >32 MiB dpkg status as oversized and completes the scan", async () => {
    const hugeStatus = `Package: huge-db\nStatus: install ok installed\nVersion: 1.0\n` + "a".repeat(33 * 1024 * 1024);
    const inventory = await scan([
      { name: "var/lib/dpkg/status", contents: hugeStatus },
      { name: "usr/bin/after-db", mode: 0o755, contents: "ELF" },
    ]);
    expect(inventory.index["/usr/bin/after-db"]).toBeDefined();
    expect(inventory.oversizedEntries).toEqual([
      { path: "/var/lib/dpkg/status", size: Buffer.byteLength(hugeStatus), limit: 32 * 1024 * 1024 },
    ]);
    expect(inventory.truncated).toBe(false);
    expect(inventory.packages).toEqual([]);
  });

  it("degrades buffered candidates past the aggregate budget to oversized instead of exhausting memory", async () => {
    const budget = 1024 * 1024;
    const copyrightOf = (size: number) => `Format: x\n` + "c".repeat(size);
    const oneMiB = 400 * 1024;
    const inventory = await buildImageInventory(
      Readable.from([
        tar([
          {
            name: "var/lib/dpkg/status",
            contents:
              "Package: pkg-a\nStatus: install ok installed\nVersion: 1.0\n\n" +
              "Package: pkg-b\nStatus: install ok installed\nVersion: 1.0\n\n" +
              "Package: pkg-c\nStatus: install ok installed\nVersion: 1.0\n\n",
          },
          { name: "usr/share/doc/pkg-a/copyright", contents: copyrightOf(oneMiB) },
          { name: "usr/share/doc/pkg-b/copyright", contents: copyrightOf(oneMiB) },
          { name: "usr/share/doc/pkg-c/copyright", contents: copyrightOf(oneMiB) },
        ]),
      ]),
      { ...options, maxTotalBufferedBytes: budget },
    );
    expect(inventory.oversizedEntries).toEqual([
      { path: "/usr/share/doc/pkg-c/copyright", size: Buffer.byteLength(copyrightOf(oneMiB)), limit: budget },
    ]);
    expect(inventory.truncated).toBe(false);
  });
});
