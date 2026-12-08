import { Readable } from "node:stream";
import { describe, expect, it } from "vitest";
import { scanTar, type TarEntry, type TarVisitorResult } from "../../tools/cnpg-lab/tar.js";

// Tar fixtures are built in memory. The visitor is the only contract under test here: the CNPG lab
// fixtures stay in tests/cnpg-lab and must keep their exact result shape.
interface Entry {
  name: string;
  mode?: number;
  contents?: Buffer | string;
  type?: string;
  linkname?: string;
}

function paxRecord(key: string, value: string): Buffer {
  const body = ` ${key}=${value}\n`;
  let length = Buffer.byteLength(body) + 1;
  while (`${length}${body}`.length !== length) length = `${length}${body}`.length;
  return Buffer.from(`${length}${body}`);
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

function filler(size: number, fill = 0x61): Buffer {
  return Buffer.alloc(size, fill);
}

function tar(entries: Entry[]): Buffer {
  const parts = entries.map((e) => {
    const contents = Buffer.isBuffer(e.contents) ? e.contents : Buffer.from(e.contents ?? "");
    return Buffer.concat([
      header(e.name, e.mode ?? 0o644, contents.length, e.type ?? "0", e.linkname ?? ""),
      contents,
      Buffer.alloc((512 - (contents.length % 512)) % 512),
    ]);
  });
  return Buffer.concat([...parts, Buffer.alloc(1024)]);
}

/** A PAX `x` header carrying the given records, followed by the entries it describes. */
function paxHeader(records: [string, string][], subsequent: Buffer): Buffer {
  const payload = Buffer.concat(records.map(([key, value]) => paxRecord(key, value)));
  return Buffer.concat([
    header("PaxHeaders/x", 0o644, payload.length, "x", ""),
    payload,
    Buffer.alloc((512 - (payload.length % 512)) % 512),
    subsequent,
  ]);
}

interface Seen {
  entry: TarEntry;
  head?: string;
  hash?: string;
}

async function collect(
  archive: Buffer,
  request: (entry: TarEntry) => TarVisitorResult,
  limits?: { maxEntryBytes?: number; maxArchiveBytes?: number },
): Promise<Seen[]> {
  const seen: Seen[] = [];
  let current: Seen | null = null;
  await scanTar(
    Readable.from([archive]),
    {
      visit(entry) {
        current = { entry };
        seen.push(current);
        return request(entry);
      },
      data(chunk) {
        if (!current) return;
        if (chunk.kind === "head") current.head = chunk.bytes.toString("latin1");
        else if (chunk.kind === "hash") current.hash = chunk.hex;
      },
    },
    limits ? { limits } : {},
  );
  return seen;
}

describe("scanTar: oversized entries reach the visitor", () => {
  it("visits a regular file above the buffer cap and hashes it streamed", async () => {
    // 1.5 MiB is well above MAX_BUFFER: every real image carries such a file.
    const big = filler(1536 * 1024);
    const seen = await collect(tar([{ name: "usr/bin/postgres", mode: 0o755, contents: big }]), () => ({
      hash: true,
      head: true,
    }));
    expect(seen).toHaveLength(1);
    expect(seen[0]!.entry.size).toBe(big.length);
    expect(seen[0]!.hash).toMatch(/^[a-f0-9]{64}$/);
    expect(seen[0]!.head).toBe("a".repeat(128));
  });

  it("keeps the first 128 bytes without allocating the entry size", async () => {
    // A header that claims 512 MiB with only 128 bytes of payload: nothing is allocated for the
    // announced size, so the truncated stream fails on its own.
    const claimed = header("usr/bin/huge", 0o755, 512 * 1024 * 1024, "0", "");
    const scan = scanTar(Readable.from([Buffer.concat([claimed, filler(128, 0x41)])]), { visit: () => ({ head: true }) });
    await expect(scan).rejects.toThrow(/Truncated/);
    expect(process.memoryUsage().heapUsed).toBeLessThan(256 * 1024 * 1024);
  });

  it("caps a buffered entry at 1 MiB and a package database at 32 MiB", async () => {
    const tooBig = tar([{ name: "usr/lib/os-release", contents: filler(1024 * 1024 + 1) }]);
    await expect(scanTar(Readable.from([tooBig]), { visit: () => ({ buffer: true }) })).rejects.toThrow(
      /Oversized tar entry/,
    );

    const database = tar([
      { name: "var/lib/dpkg/status", contents: "Package: a\nStatus: install ok installed\nVersion: 1\n" },
    ]);
    const result = await scanTar(Readable.from([database]));
    expect(result.packages).toEqual([{ name: "a", version: "1", architecture: "" }]);
  });

  it("enforces per-entry and total byte limits (including headers and padding) regardless of visitor requests", async () => {
    const archive = tar([{ name: "usr/bin/a", mode: 0o755, contents: filler(2000) }]);
    await expect(collect(archive, () => ({ hash: true }), { maxEntryBytes: 1024 })).rejects.toThrow(
      /Oversized tar entry/,
    );
    await expect(collect(archive, () => ({ hash: true }), { maxArchiveBytes: 1024 })).rejects.toThrow(
      /Oversized tar archive/,
    );
    // Even a skip-only visitor is charged header + payload + padding against maxArchiveBytes/maxEntryBytes.
    await expect(collect(archive, () => ({}), { maxArchiveBytes: 1024 })).rejects.toThrow(
      /Oversized tar archive/,
    );
    await expect(collect(archive, () => ({}), { maxEntryBytes: 1024 })).rejects.toThrow(
      /Oversized tar entry/,
    );
  });

  it("caps legacy no-visitor package database buffering at MAX_DATABASE and rejects non-zero trailing bytes", async () => {
    const hugeDb = header("var/lib/dpkg/status", 0o644, 33 * 1024 * 1024, "0", "");
    await expect(scanTar(Readable.from([Buffer.concat([hugeDb, filler(128)])]))).rejects.toThrow(/Oversized tar/);

    const withJunkAfterEnd = Buffer.concat([
      tar([{ name: "usr/bin/a", contents: "ok" }]),
      Buffer.from("trailing-junk"),
    ]);
    await expect(scanTar(Readable.from([withJunkAfterEnd]))).rejects.toThrow(/terminator/i);
  });

  it("allows a visitor to raise the per-entry buffer cap up to MAX_DATABASE (32 MiB) and still rejects above it", async () => {
    // 2.1 MiB simulates a real Boost Debian copyright file (~2.05 MiB).
    const body = filler(2_100_000, 0x63);
    const archive = tar([{ name: "usr/share/doc/libboost/copyright", contents: body }]);
    let buffered = "";
    await scanTar(Readable.from([archive]), {
      visit: () => ({ buffer: true, maxBufferBytes: 8 * 1024 * 1024 }),
      data(chunk) {
        if (chunk.kind === "buffer") buffered = chunk.text;
      },
    });
    expect(buffered.length).toBe(body.length);

    // Still fails when the entry exceeds the requested cap.
    await expect(
      scanTar(Readable.from([archive]), { visit: () => ({ buffer: true, maxBufferBytes: 2 * 1024 * 1024 }) }),
    ).rejects.toThrow(/Oversized tar entry/);

    // A visitor asking for more than MAX_DATABASE (32 MiB) is clamped to MAX_DATABASE.
    const hugeClaim = header("usr/share/doc/huge/copyright", 0o644, 33 * 1024 * 1024, "0", "");
    await expect(
      scanTar(Readable.from([Buffer.concat([hugeClaim, filler(128)])]), {
        visit: () => ({ buffer: true, maxBufferBytes: 64 * 1024 * 1024 }),
      }),
    ).rejects.toThrow(/Oversized tar entry/);
  });

  it("fails closed on a real >32 MiB database unless the visitor records it with skip", async () => {
    const buildDb = () =>
      tar([
        { name: "var/lib/dpkg/status", contents: filler(33 * 1024 * 1024) },
        { name: "usr/bin/app", mode: 0o755, contents: "ELF" },
      ]);
    // A raw visitor that declines without `skip: true` fails closed.
    await expect(
      scanTar(Readable.from([buildDb()]), {
        visit: () => ({}),
      }),
    ).rejects.toThrow(/Oversized tar database/);
    // A visitor that records the oversized database and returns `skip: true` skips buffering
    // and still reaches subsequent entries cleanly, with no database in the result.
    const visited: string[] = [];
    const result = await scanTar(Readable.from([buildDb()]), {
      visit(entry) {
        visited.push(entry.path);
        if (entry.path === "/var/lib/dpkg/status") return { skip: true };
        return {};
      },
    });
    expect(visited).toEqual(["/var/lib/dpkg/status", "/usr/bin/app"]);
    expect(result.databases).toEqual([]);
    expect(result.packages).toEqual([]);
  });
});

describe("scanTar: PAX and GNU metadata records", () => {
  it("applies a PAX size record instead of the USTAR size", async () => {
    // The USTAR header claims 0 bytes; the PAX record states the real length. Reading 0 would
    // desynchronise the framing and swallow payload bytes as headers.
    const payload = filler(600, 0x62);
    const real = header("usr/bin/pax-size", 0o755, 0, "0", "");
    const archive = paxHeader([["size", "600"]], Buffer.concat([real, payload, Buffer.alloc(512 + 1024)]));
    const seen = await collect(archive, () => ({ hash: true }));
    expect(seen).toHaveLength(1);
    expect(seen[0]!.entry.size).toBe(600);
    expect(seen[0]!.hash).toMatch(/^[a-f0-9]{64}$/);
  });

  it("reads a GNU long link name and keeps a long path in the same header", async () => {
    const longTarget = `/usr/lib/${"x".repeat(100)}`;
    const longLinkPayload = Buffer.from(`${longTarget}\0`);
    const longPath = `opt/${"y".repeat(150)}/bin/tool`;
    const archive = Buffer.concat([
      header("././@LongLink", 0, longLinkPayload.length, "K", ""),
      longLinkPayload,
      Buffer.alloc((512 - (longLinkPayload.length % 512)) % 512),
      // A second metadata header: a PAX path record ahead of the entry.
      paxHeader([["path", longPath]], Buffer.alloc(0)),
      header("short", 0o755, 1, "0", ""),
      filler(1),
      Buffer.alloc(512 + 1024),
    ]);
    const seen = await collect(archive, () => ({}));
    expect(seen).toHaveLength(1);
    expect(seen[0]!.entry.type).toBe("0");
    expect(seen[0]!.entry.linkname).toBe(longTarget);
    expect(seen[0]!.entry.path).toBe(`/${longPath}`);
  });

  it("keeps the long link name of a PAX linkpath record", async () => {
    const longTarget = `/usr/lib/${"z".repeat(150)}`;
    const archive = paxHeader(
      [["linkpath", longTarget]],
      Buffer.concat([header("usr/bin/link", 0o755, 0, "2", ""), Buffer.alloc(1024)]),
    );
    const seen = await collect(archive, () => ({}));
    expect(seen[0]!.entry.linkname).toBe(longTarget);
  });

  it("fails closed on a PAX size with a very long digit string instead of recording Infinity", async () => {
    const hugeDigits = "9".repeat(400);
    const real = header("usr/bin/pax-huge-size", 0o755, 0, "0", "");
    const archive = paxHeader([["size", hugeDigits]], Buffer.concat([real, filler(16), Buffer.alloc(1024)]));
    await expect(scanTar(Readable.from([archive]), { visit: () => ({ hash: true }) })).rejects.toThrow(
      /Invalid PAX size/,
    );
  });

  it("canonicalizes tar entry paths with internal dot segments", async () => {
    const archive = tar([{ name: "usr/share/doc/../doc/pkg/copyright", contents: "Format: x\n" }]);
    const seen = await collect(archive, () => ({}));
    expect(seen).toHaveLength(1);
    expect(seen[0]!.entry.path).toBe("/usr/share/doc/pkg/copyright");
  });
});
