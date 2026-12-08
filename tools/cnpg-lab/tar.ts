import type { Readable } from "node:stream";
import { createHash } from "node:crypto";
import { basename, normalize } from "node:path/posix";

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
 * A visitor must itself record any package database above 32 MiB and return `skip: true`
 * for it: `scanTar` drops such a database without error only when `skip` was returned,
 * and otherwise throws `TarLimitError` fail-closed.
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
  /** Visitor has recorded this entry itself; suppresses the fail-closed database throw. */
  skip?: boolean;
  /** First 128 bytes of a regular file. */
  head?: boolean;
  /** Full content of a regular file, capped at `maxBufferBytes` (default 1 MiB, max 32 MiB). */
  buffer?: boolean;
  /** Optional per-entry buffer cap in bytes (clamped to MAX_DATABASE = 32 MiB). */
  maxBufferBytes?: number;
  /** Streamed sha256 of a regular file. */
  hash?: boolean;
}

/** Per-entry and total byte caps for what the visitor asks to read; an untrusted header cannot exceed them. */
export interface TarOptions {
  limits?: { maxEntryBytes?: number; maxArchiveBytes?: number };
}

/** Thrown when an archive, metadata record, database or buffered entry exceeds its byte cap. */
export class TarLimitError extends Error {
  readonly path: string;
  readonly size: number;
  readonly limit: number;
  constructor(message: string, path: string, size: number, limit: number) {
    super(message);
    this.name = "TarLimitError";
    this.path = path;
    this.size = size;
    this.limit = limit;
  }
}

export const MAX_BUFFER = 1024 * 1024;
export const MAX_DATABASE = 32 * 1024 * 1024;
const MAX_ENTRY_BYTES = 2 * 1024 ** 3;
const MAX_ARCHIVE_BYTES = 8 * 1024 ** 3;
const HEAD_BYTES = 128;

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
// Offsets and sizes come from the untrusted header: every saved buffer grows from the chunks actually
// read, so a size bomb costs no more than the bytes present in the stream.
export async function scanTar(input: Readable, visitor?: TarVisitor, options: TarOptions = {}) {
  const source = input[Symbol.asyncIterator]();
  let chunk: Buffer = Buffer.alloc(0);
  const maxEntryBytes = options.limits?.maxEntryBytes ?? MAX_ENTRY_BYTES;
  const maxArchiveBytes = options.limits?.maxArchiveBytes ?? MAX_ARCHIVE_BYTES;
  let archiveBytes = 0;
  async function consume(length: number, save: boolean, sink?: (part: Buffer) => void) {
    const parts: Buffer[] = [];
    let offset = 0;
    while (offset < length) {
      if (!chunk.length) {
        const next = await source.next();
        if (next.done) throw new Error("Truncated Docker export");
        chunk = next.value;
      }
      const n = Math.min(length - offset, chunk.length);
      const part = chunk.subarray(0, n);
      if (save) parts.push(part);
      sink?.(part);
      chunk = chunk.subarray(n);
      offset += n;
    }
    return save ? Buffer.concat(parts, length) : Buffer.alloc(0);
  }
  const result = emptyInventory();
  let longPath: string | undefined;
  let longLink: string | undefined;
  // A PAX `size=` record overrides the USTAR size of the next entry; reading the USTAR 0 would
  // desynchronise the framing and hand payload bytes to the next header.
  let paxSize: number | undefined;
  let index = 0;
  while (true) {
    const header = await consume(512, true);
    archiveBytes += 512;
    if (archiveBytes > maxArchiveBytes) {
      throw new TarLimitError("Oversized tar archive for the visitor", "<archive>", archiveBytes, maxArchiveBytes);
    }
    if (header.every((b) => b === 0)) {
      const secondZero = await consume(512, true);
      archiveBytes += 512;
      if (archiveBytes > maxArchiveBytes) {
        throw new TarLimitError("Oversized tar archive for the visitor", "<archive>", archiveBytes, maxArchiveBytes);
      }
      if (!secondZero.every((b) => b === 0)) throw new Error("Invalid tar terminator");
      // Accept only zero padding blocks after the two-block terminator, bounded by maxArchiveBytes.
      const checkZeros = (buf: Buffer) => {
        archiveBytes += buf.length;
        if (archiveBytes > maxArchiveBytes) {
          throw new TarLimitError("Oversized tar archive for the visitor", "<archive>", archiveBytes, maxArchiveBytes);
        }
        if (!buf.every((b) => b === 0)) throw new Error("Invalid tar terminator");
      };
      if (chunk.length > 0) {
        checkZeros(chunk);
        chunk = Buffer.alloc(0);
      }
      for (;;) {
        const next = await source.next();
        if (next.done) break;
        checkZeros(next.value);
      }
      return result;
    }
    const sum = header.reduce((v, b, i) => v + (i >= 148 && i < 156 ? 32 : b), 0);
    if (sum !== octal(header, 148, 8)) throw new Error("Damaged tar header");
    const type = String.fromCharCode(header[156]!);
    // `x` (PAX), `L` (GNU long path) and `K` (GNU long link) describe the entry that follows.
    const meta = type === "x" || type === "L" || type === "K";
    const size = meta ? octal(header, 124, 12) : (paxSize ?? octal(header, 124, 12));
    const prefix = field(header, 345, 155);
    const rawPath = (longPath ?? (prefix ? prefix + "/" : "") + field(header, 0, 100)).replace(
      /^(?:\.\/|\/)+/,
      "",
    );
    const path = normalize(`/${rawPath}`);
    const regular = ["0", "\0", "7"].includes(type);
    const dpkg =
      path === "/var/lib/dpkg/status" ||
      (/^\/var\/lib\/dpkg\/status\.d\/[^/]+$/.test(path) && !path.endsWith(".md5sums"));
    const database =
      regular && (dpkg || path === "/lib/apk/db/installed" || path === "/usr/lib/apk/db/installed");
    if (meta && size > MAX_DATABASE) {
      throw new TarLimitError(`Oversized tar metadata: ${path} (${size} > ${MAX_DATABASE})`, path, size, MAX_DATABASE);
    }
    if (!visitor && database && size > MAX_DATABASE) {
      throw new TarLimitError(`Oversized tar database: ${path} (${size} > ${MAX_DATABASE})`, path, size, MAX_DATABASE);
    }
    if (size > maxEntryBytes) {
      throw new TarLimitError(
        `Oversized tar entry for the visitor: ${path} (${size} > ${maxEntryBytes})`,
        path,
        size,
        maxEntryBytes,
      );
    }
    const pad = (512 - (size % 512)) % 512;
    archiveBytes += size + pad;
    if (archiveBytes > maxArchiveBytes) {
      throw new TarLimitError("Oversized tar archive for the visitor", "<archive>", archiveBytes, maxArchiveBytes);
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
    if (database && size > MAX_DATABASE && wanted?.skip !== true) {
      throw new TarLimitError(
        `Oversized tar database: ${path} (${size} > ${MAX_DATABASE})`,
        path,
        size,
        MAX_DATABASE,
      );
    }
    const head = Boolean(wanted?.head && regular);
    const buffer = Boolean(wanted?.buffer && regular);
    const hash = Boolean(wanted?.hash && regular);
    const requestedCap =
      wanted?.maxBufferBytes !== undefined && Number.isFinite(wanted.maxBufferBytes) && wanted.maxBufferBytes > 0
        ? Math.min(wanted.maxBufferBytes, MAX_DATABASE)
        : MAX_BUFFER;
    const bufferCap = wanted?.maxBufferBytes !== undefined ? requestedCap : database ? MAX_DATABASE : MAX_BUFFER;
    if (buffer && size > bufferCap) {
      throw new TarLimitError(
        `Oversized tar entry for the visitor: ${path} (${size} > ${bufferCap})`,
        path,
        size,
        bufferCap,
      );
    }
    // Metadata headers, a requested buffer and an in-cap package database keep the whole body; `head`
    // keeps only its first bytes. A visitor that records an oversized database returns `skip: true`
    // and its body is streamed away without buffering.
    const saveDatabase = database && (!visitor || size <= MAX_DATABASE);
    const save = meta || buffer || saveDatabase;
    const hasher = hash ? createHash("sha256") : undefined;
    const headChunks: Buffer[] = [];
    let headBytes = 0;
    const sink = (part: Buffer) => {
      hasher?.update(part);
      if (!head || headBytes >= HEAD_BYTES) return;
      const slice = part.subarray(0, HEAD_BYTES - headBytes);
      headChunks.push(Buffer.from(slice));
      headBytes += slice.length;
    };
    const bytes = await consume(size, save, sink);
    await consume(pad, false);
    if (meta) {
      if (type === "L") longPath = field(bytes, 0, size);
      else if (type === "K") longLink = field(bytes, 0, size);
      else {
        const records = paxRecords(bytes);
        if (records.path !== undefined) longPath = records.path;
        if (records.linkpath !== undefined) longLink = records.linkpath;
        if (records.size !== undefined) {
          const parsed = Number(records.size);
          if (!/^\d+$/.test(records.size) || !Number.isSafeInteger(parsed)) throw new Error("Invalid PAX size");
          paxSize = parsed;
        } else {
          paxSize = undefined;
        }
      }
      continue;
    }
    longPath = undefined;
    longLink = undefined;
    paxSize = undefined;
    if (regular) result.fileBytes += size;
    if (regular || type === "1" || type === "2")
      recordPath(result, path, type === "2" || (octal(header, 100, 8) & 0o111) !== 0);
    if (saveDatabase) {
      result.databases.push(path);
      result.packages.push(...parsePackages(bytes.toString(), dpkg ? "dpkg" : "apk"));
    }
    if (visitor?.data && !meta) {
      if (head) visitor.data({ kind: "head", bytes: Buffer.concat(headChunks) });
      if (buffer) visitor.data({ kind: "buffer", text: bytes.toString("utf8") });
      if (hasher) visitor.data({ kind: "hash", hex: hasher.digest("hex") });
    }
  }
}
