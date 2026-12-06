import type { Readable } from "node:stream";
import { createHash } from "node:crypto";
import { basename } from "node:path/posix";

interface Package {
  name: string;
  version: string;
  architecture: string;
}
export function parsePackages(body: string, db: "dpkg" | "apk"): Package[] {
  const result: Package[] = [];
  for (const stanza of body.split(/\r?\n\r?\n/)) {
    const fields = Object.fromEntries(
      [...stanza.matchAll(/^([\w-]+):[ \t]*(.*)$/gm)].map((m) => [m[1], m[2]!.trim()]),
    );
    if (db === "dpkg" && fields.Status && !fields.Status.endsWith(" installed")) continue;
    const [name, version, architecture] =
      db === "dpkg" ? [fields.Package, fields.Version, fields.Architecture] : [fields.P, fields.V, fields.A];
    if (name && version) result.push({ name, version, architecture: architecture ?? "" });
  }
  return result;
}
export function emptyInventory() {
  return {
    python: [] as string[],
    libpython: [] as string[],
    barman: [] as string[],
    barmanCloud: [] as string[],
    walG: [] as string[],
    pgBasebackup: [] as string[],
    shell: [] as string[],
    databases: [] as string[],
    packages: [] as Package[],
    fileBytes: 0,
  };
}
type Inventory = ReturnType<typeof emptyInventory>;
export function recordPath(result: Inventory, path: string, executable: boolean) {
  const file = basename(path);
  if (/^libpython.*\.so(?:\.|$)|^libpython.*\.a$/.test(file)) result.libpython.push(path);
  if (!executable) return;
  if (/^python(?:[23](?:\.\d+)?[a-z]?)?$/.test(file)) result.python.push(path);
  if (file === "barman") result.barman.push(path);
  if (file.startsWith("barman-cloud-")) result.barmanCloud.push(path);
  if (file === "wal-g") result.walG.push(path);
  if (file === "pg_basebackup") result.pgBasebackup.push(path);
  if (/^(sh|ash|bash|dash|zsh|ksh)$/.test(file)) result.shell.push(path);
}

/**
 * Optional per-entry hook for the admission inventory (`tools/admission/image-inventory.ts`).
 * Without a visitor, `scanTar` returns exactly the inventory shape of the CNPG lab.
 */
export interface TarVisitor {
  /** Called for every entry, once its header and metadata are read. */
  visit(entry: TarEntry): TarVisitorResult | void;
  /** Bytes requested by the previous `visit` call for this entry, in this order. */
  data?(chunk: TarVisitorChunk): void;
}

export interface TarEntry {
  path: string;
  /** Raw tar type flag: "0"/"\0" regular, "1" hardlink, "2" symlink, "5" directory. */
  type: string;
  mode: number;
  size: number;
  linkname: string;
  /** Index of the entry in the export, 0-based, in stream order. */
  index: number;
}

export type TarVisitorChunk = { kind: "head"; bytes: Buffer } | { kind: "buffer"; text: string } | { kind: "hash"; hex: string };

export interface TarVisitorResult {
  skip?: boolean;
  /** First 128 bytes of a regular file. */
  head?: boolean;
  /** Full content of a regular file, capped at 1 MiB. */
  buffer?: boolean;
  /** Streamed sha256 of a regular file. */
  hash?: boolean;
}

const MAX_BUFFER = 1024 * 1024;

const field = (b: Buffer, start: number, length: number) =>
  b.toString("utf8", start, start + length).replace(/\0.*$/s, "");
function octal(b: Buffer, start: number, length: number) {
  const raw = field(b, start, length).trim();
  if (!/^[0-7]+$/.test(raw)) throw new Error("Invalid tar number");
  return parseInt(raw, 8);
}
// PAX records (`path=` and `linkpath=`) live in the `x` header that precedes the entry.
function paxRecords(data: Buffer) {
  let offset = 0;
  const records: Record<string, string> = {};
  while (offset < data.length) {
    const space = data.indexOf(32, offset);
    const length = Number(data.toString("ascii", offset, space));
    if (
      space < offset ||
      !Number.isSafeInteger(length) ||
      length <= space - offset + 1 ||
      offset + length > data.length
    )
      throw new Error("Invalid PAX record");
    const value = data.toString("utf8", space + 1, offset + length - 1);
    const equals = value.indexOf("=");
    if (equals > 0) records[value.slice(0, equals)] = value.slice(equals + 1);
    offset += length;
  }
  return records;
}
// Docker exports an uncompressed tar. Buffer only headers, path metadata and package databases.
export async function scanTar(input: Readable, visitor?: TarVisitor) {
  const source = input[Symbol.asyncIterator]();
  let chunk: Buffer = Buffer.alloc(0);
  async function consume(length: number, save: boolean, sink?: (part: Buffer) => void) {
    const bytes = save ? Buffer.allocUnsafe(length) : Buffer.alloc(0);
    let offset = 0;
    while (offset < length) {
      if (!chunk.length) {
        const next = await source.next();
        if (next.done) throw new Error("Truncated Docker export");
        chunk = next.value;
      }
      const n = Math.min(length - offset, chunk.length);
      if (save) chunk.copy(bytes, offset, 0, n);
      sink?.(chunk.subarray(0, n));
      chunk = chunk.subarray(n);
      offset += n;
    }
    return bytes;
  }
  const result = emptyInventory();
  let longPath: string | undefined;
  let longLink: string | undefined;
  let index = 0;
  while (true) {
    const header = await consume(512, true);
    if (header.every((b) => b === 0)) {
      if (!(await consume(512, true)).every((b) => b === 0)) throw new Error("Invalid tar terminator");
      for (;;) {
        if ((await source.next()).done) break;
      }
      return result;
    }
    const sum = header.reduce((v, b, i) => v + (i >= 148 && i < 156 ? 32 : b), 0);
    if (sum !== octal(header, 148, 8)) throw new Error("Damaged tar header");
    const size = octal(header, 124, 12);
    const type = String.fromCharCode(header[156]!);
    const prefix = field(header, 345, 155);
    const path =
      "/" + (longPath ?? (prefix ? prefix + "/" : "") + field(header, 0, 100)).replace(/^(?:\.\/|\/)+/, "");
    const meta = type === "L" || type === "x";
    const regular = ["0", "\0", "7"].includes(type);
    const dpkg =
      path === "/var/lib/dpkg/status" ||
      (/^\/var\/lib\/dpkg\/status\.d\/[^/]+$/.test(path) && !path.endsWith(".md5sums"));
    const database =
      regular && (dpkg || path === "/lib/apk/db/installed" || path === "/usr/lib/apk/db/installed");
    if (database || meta || (visitor && regular)) {
      if (size > MAX_BUFFER && !database && !meta) throw new Error("Oversized tar entry for the visitor");
      if ((database || meta) && size > 32 * 1024 ** 2) throw new Error("Oversized tar metadata");
    }
    const entry: TarEntry = {
      path,
      type,
      mode: octal(header, 100, 8),
      size,
      linkname: longLink ?? field(header, 157, 100),
      index,
    };
    index += 1;
    // The visitor decides what to keep before the bytes are consumed, so nothing is buffered twice.
    const wanted = !meta && visitor ? visitor.visit(entry) ?? {} : undefined;
    const head = Boolean(wanted?.head && regular);
    const buffer = Boolean(wanted?.buffer && regular);
    const hash = Boolean(wanted?.hash && regular);
    if ((buffer || hash) && size > MAX_BUFFER) throw new Error("Oversized tar entry for the visitor");
    // `head` reads the first 128 bytes; `buffer` and `database` keep the whole body.
    const save = meta || database || buffer || head;
    const hasher = hash ? createHash("sha256") : undefined;
    const bytes = await consume(size, save, hasher ? (part) => hasher.update(part) : undefined);
    await consume((512 - (size % 512)) % 512, false);
    if (meta) {
      longPath = type === "L" ? field(bytes, 0, size) : paxRecords(bytes).path;
      longLink = type === "L" ? undefined : paxRecords(bytes).linkpath;
      continue;
    }
    longPath = undefined;
    longLink = undefined;
    if (regular) result.fileBytes += size;
    if (regular || type === "1" || type === "2")
      recordPath(result, path, type === "2" || (octal(header, 100, 8) & 0o111) !== 0);
    if (database) {
      result.databases.push(path);
      result.packages.push(...parsePackages(bytes.toString(), dpkg ? "dpkg" : "apk"));
    }
    if (visitor?.data && !meta) {
      if (head) visitor.data({ kind: "head", bytes: bytes.subarray(0, 128) });
      if (buffer) visitor.data({ kind: "buffer", text: bytes.toString("utf8") });
      if (hasher) visitor.data({ kind: "hash", hex: hasher.digest("hex") });
    }
  }
}
