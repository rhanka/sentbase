import { describe, expect, it } from "vitest";
import { readManifestWalRanges, TAR_BLOCK, TarReader, type TarEntry } from "../src/tar.js";

/** Minimal ustar writer, enough to build the shapes `pg_basebackup` produces. */
function header(input: { name: string; size: number; type?: string; prefix?: string }): Buffer {
  const block = Buffer.alloc(TAR_BLOCK, 0);
  block.write(input.name, 0, 100, "utf8");
  block.write("0000644", 100, 8, "ascii");
  block.write("0000000", 108, 8, "ascii");
  block.write("0000000", 116, 8, "ascii");
  if (input.size < 0o77777777777) {
    block.write(input.size.toString(8).padStart(11, "0") + " ", 124, 12, "ascii");
  } else {
    // base-256 encoding, as PostgreSQL uses for files above 8 GiB.
    block[124] = 0x80;
    let value = BigInt(input.size);
    for (let i = 135; i >= 125; i--) {
      block[i] = Number(value & 0xffn);
      value >>= 8n;
    }
  }
  block.write("00000000000", 136, 12, "ascii");
  block.write("        ", 148, 8, "ascii");
  block.write(input.type ?? "0", 156, 1, "ascii");
  if (input.prefix) block.write(input.prefix, 345, 155, "utf8");
  block.write("ustar\u000000", 257, 8, "ascii");
  let sum = 0;
  for (const byte of block) sum += byte;
  block.write(sum.toString(8).padStart(6, "0") + "\u0000 ", 148, 8, "ascii");
  return block;
}

function entry(input: { name: string; body: Buffer; type?: string; prefix?: string }): Buffer {
  const padding = Buffer.alloc((TAR_BLOCK - (input.body.length % TAR_BLOCK)) % TAR_BLOCK, 0);
  return Buffer.concat([header({ name: input.name, size: input.body.length, type: input.type, prefix: input.prefix }), input.body, padding]);
}

function collect(chunks: Buffer[]): TarEntry[] {
  const reader = new TarReader({ captureAll: true });
  const entries: TarEntry[] = [];
  for (const chunk of chunks) {
    for (const tarEntry of reader.push(chunk)) entries.push(tarEntry);
  }
  return entries;
}

describe("tar reader", () => {
  it("reads a small file across chunk boundaries", () => {
    const archive = Buffer.concat([
      entry({ name: "PG_VERSION", body: Buffer.from("16\n") }),
      entry({ name: "base/1/PG_VERSION", body: Buffer.from("16\n") }),
    ]);
    // Feed it in awkward pieces: the reader must not need whole blocks.
    const chunks = [archive.subarray(0, 7), archive.subarray(7, 500), archive.subarray(500)];
    const entries = collect(chunks);
    expect(entries.map((e) => [e.name, e.bytes.length])).toEqual([
      ["PG_VERSION", 3],
      ["base/1/PG_VERSION", 3],
    ]);
    expect(entries[0]!.bytes.toString()).toBe("16\n");
  });

  it("decodes the base-256 size PostgreSQL uses for large files", () => {
    const size = 9 * 1024 ** 3;
    const block = header({ name: "base/1/big", size });
    // In default streaming mode, a large relation file is accepted without buffering.
    const streaming = new TarReader();
    expect(streaming.push(block)).toEqual([]);
    expect(streaming.pendingSize()).toBe(size);
    // In whole-entry mode, the same header under the default cap is refused rather than buffered.
    expect(() => new TarReader({ captureAll: true }).push(block)).toThrow(/exceeds the 268435456-byte cap/);
    // A manifest above the 256 MiB cap is always refused, even in streaming mode.
    const hugeManifest = header({ name: "backup_manifest", size });
    expect(() => new TarReader().push(hugeManifest)).toThrow(/exceeds the 268435456-byte cap/);
  });

  it("joins a ustar prefix and name", () => {
    const archive = entry({ prefix: "base/16384", name: "PG_VERSION", body: Buffer.from("16") });
    expect(collect([archive])[0]!.name).toBe("base/16384/PG_VERSION");
  });

  it("stops cleanly at the end-of-archive marker", () => {
    const archive = Buffer.concat([
      entry({ name: "a", body: Buffer.from("x") }),
      Buffer.alloc(TAR_BLOCK * 2, 0),
      Buffer.from("trailing garbage that must be ignored"),
    ]);
    const entries = collect([archive]);
    expect(entries.map((e) => e.name)).toEqual(["a"]);
  });

  it("reports a truncated archive instead of inventing a short file", () => {
    const body = Buffer.alloc(TAR_BLOCK * 2, 0x42);
    const archive = Buffer.concat([header({ name: "f", size: body.length }), body.subarray(0, 100)]);
    const reader = new TarReader();
    expect(() => reader.push(archive)).not.toThrow();
    expect(() => reader.end()).toThrow(/truncated/);
  });

  it("keeps memory bounded by handing each entry out as soon as it is complete", () => {
    const reader = new TarReader({ captureAll: true, maxEntryBytes: 1024 });
    const big = Buffer.alloc(2048, 0x41);
    expect(() => {
      for (const chunk of [header({ name: "big", size: big.length }), big.subarray(0, 1024), big.subarray(1024)]) {
        reader.push(chunk);
      }
    }).toThrow(/exceeds/);
  });

  it("streams a synthetic entry larger than 256 MiB in small chunks while capturing backup_manifest and accepting end()", () => {
    const bigSize = 260 * 1024 * 1024; // 260 MiB > 256 MiB default cap
    const chunkSize = 1024 * 1024; // 1 MiB reusable buffer, no 260 MiB allocation
    const oneMb = Buffer.alloc(chunkSize, 0x2a);
    let streamedBytes = 0;
    const streamedEntries: { name: string; size: number }[] = [];
    const reader = new TarReader({
      onChunk(name, chunk) {
        if (name === "base/16384/16385") streamedBytes += chunk.length;
      },
      onStreamedEntry(info) {
        streamedEntries.push(info);
      },
    });
    const captured: TarEntry[] = [];
    captured.push(...reader.push(header({ name: "base/16384/16385", size: bigSize })));
    for (let i = 0; i < bigSize / chunkSize; i++) {
      captured.push(...reader.push(oneMb));
    }
    const manifestBody = Buffer.from('{"WAL-Ranges":[{"Timeline":1,"Start-LSN":"0/1000000","End-LSN":"0/2000000"}]}');
    captured.push(...reader.push(entry({ name: "backup_manifest", body: manifestBody })));
    captured.push(...reader.push(Buffer.alloc(TAR_BLOCK * 2, 0)));

    expect(streamedBytes).toBe(bigSize);
    expect(streamedEntries).toEqual([{ name: "base/16384/16385", size: bigSize }]);
    expect(captured.map((e) => e.name)).toEqual(["backup_manifest"]);
    expect(captured[0]!.bytes.equals(manifestBody)).toBe(true);
    expect(reader.finished()).toBe(true);
    expect(() => reader.end()).not.toThrow();
  });

  it("returns cleanly from end() on a valid finished archive", () => {
    const archive = Buffer.concat([
      entry({ name: "backup_manifest", body: Buffer.from("{}") }),
      Buffer.alloc(TAR_BLOCK * 2, 0),
    ]);
    const reader = new TarReader();
    const out = reader.push(archive);
    expect(out.map((e) => e.name)).toEqual(["backup_manifest"]);
    expect(reader.finished()).toBe(true);
    expect(() => reader.end()).not.toThrow();
  });
});

describe("manifest WAL ranges", () => {
  const manifest = JSON.stringify({
    "PostgreSQL-Backup-Manifest-Version": 1,
    Files: [],
    "WAL-Ranges": [{ Timeline: 3, "Start-LSN": "0/3000028", "End-LSN": "0/3000100" }],
    "Manifest-Checksum": "abc",
  });

  it("reads the timeline and both LSNs", () => {
    expect(readManifestWalRanges(manifest)).toEqual({
      timeline: 3,
      startLsn: "0/3000028",
      stopLsn: "0/3000100",
    });
  });

  it("takes the first range and refuses a manifest without one", () => {
    expect(() => readManifestWalRanges(JSON.stringify({ Files: [] }))).toThrow(/WAL-Ranges/);
    expect(() => readManifestWalRanges("not json")).toThrow(/manifest/);
  });

  it("refuses a range with a non-increasing LSN pair", () => {
    expect(() =>
      readManifestWalRanges(
        JSON.stringify({ "WAL-Ranges": [{ Timeline: 1, "Start-LSN": "0/4000000", "End-LSN": "0/3000000" }] }),
      ),
    ).toThrow(/end LSN/);
  });
});

describe("tar reader hardening", () => {
  const zeroBlock = () => Buffer.alloc(TAR_BLOCK, 0);

  it("discards a non-file body instead of emitting it as a file", () => {
    const paxBody = Buffer.from("30 comment=sentbase\n");
    const archive = Buffer.concat([
      entry({ name: "PaxHeader", body: paxBody, type: "x" }),
      entry({ name: "PG_VERSION", body: Buffer.from("16\n") }),
      zeroBlock(),
      zeroBlock(),
    ]);
    const entries = collect([archive]);
    expect(entries.map((entry) => entry.name)).toEqual(["PG_VERSION"]);
  });

  it("does not apply the entry cap to a discarded non-file body, but still skips it", () => {
    const body = Buffer.alloc(TAR_BLOCK * 4, 0x41);
    const archive = Buffer.concat([
      entry({ name: "bigdir/", body, type: "5" }),
      entry({ name: "PG_VERSION", body: Buffer.from("16\n") }),
      zeroBlock(),
      zeroBlock(),
    ]);
    const reader = new TarReader({ captureAll: true, maxEntryBytes: TAR_BLOCK });
    const names: string[] = [];
    for (const chunk of [archive]) for (const entry of reader.push(chunk)) names.push(entry.name);
    expect(names).toEqual(["PG_VERSION"]);
    expect(reader.pendingSize()).toBeNull();
  });

  it("refuses a single zero block as the end of the archive", () => {
    const archive = Buffer.concat([entry({ name: "PG_VERSION", body: Buffer.from("16\n") }), zeroBlock()]);
    const reader = new TarReader();
    reader.push(archive);
    expect(reader.finished()).toBe(false);
    expect(() => reader.end()).toThrow(/single zero block/);
  });

  it("refuses a trailer whose second block is not zero", () => {
    const archive = Buffer.concat([
      entry({ name: "PG_VERSION", body: Buffer.from("16\n") }),
      zeroBlock(),
      entry({ name: "trailing", body: Buffer.from("x") }),
    ]);
    expect(() => collect([archive])).toThrow(/single zero block/);
  });

  it("treats a non-octal checksum field as a bad header, not an exception from readNumeric", () => {
    const bad = header({ name: "PG_VERSION", size: 1 });
    bad.write("zzzzzzz ", 148, 8, "ascii");
    expect(() => collect([bad])).toThrow(/checksum mismatch/);
  });

  it("refuses an entry above the cap", () => {
    const archive = Buffer.concat([
      entry({ name: "big", body: Buffer.alloc(TAR_BLOCK * 2, 0x42) }),
      zeroBlock(),
      zeroBlock(),
    ]);
    const reader = new TarReader({ captureAll: true, maxEntryBytes: TAR_BLOCK });
    expect(() => reader.push(archive)).toThrow(/exceeds the 512-byte cap/);
  });

  it("requires exactly one WAL range and refuses a non-object range", () => {
    const one = { Timeline: 1, "Start-LSN": "0/3000028", "End-LSN": "0/3000100" };
    expect(() => readManifestWalRanges(JSON.stringify({ "WAL-Ranges": [one, one] }))).toThrow(
      /exactly one WAL-Ranges/,
    );
    expect(() => readManifestWalRanges(JSON.stringify({ "WAL-Ranges": [] }))).toThrow(/exactly one/);
    expect(() => readManifestWalRanges(JSON.stringify({ "WAL-Ranges": ["nope"] }))).toThrow(/not an object/);
  });
});
