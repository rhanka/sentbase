import { Readable } from "node:stream";
import { describe, expect, it } from "vitest";
import { buildImageInventory, inventoryEvidence } from "../../tools/admission/image-inventory.js";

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
});
