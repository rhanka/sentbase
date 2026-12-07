/**
 * Bounded-memory tar reader for `pg_basebackup -Ft -D -` output (design §4 step 2).
 *
 * Only what PostgreSQL emits is supported: ustar headers, regular files, the base-256 size encoding used
 * for files above 8 GiB, and the two-zero-block end marker. Every entry is handed out as soon as it is
 * complete, so a 400 GiB base never sits in memory; `backup_manifest` is captured by name, not by position.
 */

export const TAR_BLOCK = 512;

export interface TarEntry {
  name: string;
  bytes: Buffer;
}

const TYPE_FILE = new Set(["0", "\u0000"]);

function readString(block: Buffer, offset: number, length: number): string {
  const slice = block.subarray(offset, offset + length);
  const end = slice.indexOf(0);
  return slice.subarray(0, end === -1 ? slice.length : end).toString("utf8");
}

/** Numeric field: octal text, or base-256 when the high bit of the first byte is set. */
export function readNumeric(block: Buffer, offset: number, length: number): number {
  const first = block[offset] ?? 0;
  if (first & 0x80) {
    let value = BigInt(first & 0x7f);
    for (let i = 1; i < length; i++) value = (value << 8n) | BigInt(block[offset + i] ?? 0);
    const asNumber = Number(value);
    if (!Number.isSafeInteger(asNumber)) throw new Error("tar numeric field exceeds the safe integer range");
    return asNumber;
  }
  const text = readString(block, offset, length).trim();
  if (text === "") return 0;
  if (!/^[0-7]+$/.test(text)) throw new Error(`invalid octal field ${JSON.stringify(text)}`);
  return Number.parseInt(text, 8);
}

export function checkHeaderChecksum(block: Buffer): boolean {
  let stored: number;
  try {
    stored = readNumeric(block, 148, 8);
  } catch {
    // A non-octal checksum field is just a header that does not verify; it must not abort the stream.
    return false;
  }
  let sum = 0;
  for (let i = 0; i < TAR_BLOCK; i++) sum += i >= 148 && i < 156 ? 0x20 : block[i] ?? 0;
  return sum === stored;
}

export interface TarReaderOptions {
  /** Largest captured entry kept in memory; `backup_manifest` is capped at 256 MiB by the design. */
  maxEntryBytes?: number;
  /**
   * Entry names retained and emitted from `push()` in streaming mode (defaults to `["backup_manifest"]`).
   * Every other regular file is streamed to `onChunk` (or skipped) without entry-sized allocation.
   */
  captureNames?: readonly string[];
  /** Whole-entry buffering mode for tests that explicitly ask for every regular file to be buffered. */
  captureAll?: boolean;
  /** Streaming chunk callback for non-captured regular files. */
  onChunk?: (name: string, chunk: Buffer) => void;
  /** Completion callback for non-captured regular files. */
  onStreamedEntry?: (entry: { name: string; size: number }) => void;
}

export class TarReader {
  private buffer: Buffer = Buffer.alloc(0);
  private state: "header" | "body" | "stream" | "skip" | "emit" | "padding" | "zero" | "done" = "header";
  private remaining = 0;
  private skip = 0;
  private current: { name: string; size: number; chunks: Buffer[] } | null = null;
  private streaming: { name: string; size: number } | null = null;
  private readonly maxEntryBytes: number;
  private readonly captureAll: boolean;
  private readonly captureNames: ReadonlySet<string>;
  private readonly onChunk?: (name: string, chunk: Buffer) => void;
  private readonly onStreamedEntry?: (entry: { name: string; size: number }) => void;

  constructor(options: TarReaderOptions = {}) {
    this.maxEntryBytes = options.maxEntryBytes ?? 256 * 1024 * 1024;
    this.captureAll = options.captureAll === true;
    this.captureNames = new Set(options.captureNames ?? ["backup_manifest"]);
    this.onChunk = options.onChunk;
    this.onStreamedEntry = options.onStreamedEntry;
  }

  private shouldCapture(fullName: string): boolean {
    if (this.captureAll) return true;
    const normalized = fullName.startsWith("./") ? fullName.slice(2) : fullName;
    return this.captureNames.has(fullName) || this.captureNames.has(normalized);
  }

  /** Byte size of the entry whose body has not fully arrived yet, or null. */
  pendingSize(): number | null {
    if (this.current) return this.current.size;
    if (this.streaming) return this.streaming.size;
    return null;
  }

  push(chunk: Buffer): TarEntry[] {
    if (chunk.length === 0) return [];
    this.buffer = this.buffer.length === 0 ? chunk : Buffer.concat([this.buffer, chunk]);
    const out: TarEntry[] = [];
    let progressed = true;
    while (progressed) {
      progressed = false;
      if (this.state === "done") break;
      if (this.state === "header") {
        if (this.buffer.length < TAR_BLOCK) break;
        const block = this.buffer.subarray(0, TAR_BLOCK);
        if (block.every((byte) => byte === 0)) {
          // The end-of-archive marker is two zero blocks; a lone block could be a truncated archive.
          this.buffer = this.buffer.length === TAR_BLOCK ? Buffer.alloc(0) : this.buffer.subarray(TAR_BLOCK);
          this.state = "zero";
          progressed = true;
          continue;
        }
        if (!checkHeaderChecksum(block)) throw new Error("tar header checksum mismatch");
        const size = readNumeric(block, 124, 12);
        const type = String.fromCharCode(block[156] ?? 0);
        const prefix = readString(block, 345, 155);
        const name = readString(block, 0, 100);
        const fullName = prefix ? `${prefix}/${name}` : name;
        this.buffer = this.buffer.length === TAR_BLOCK ? Buffer.alloc(0) : this.buffer.subarray(TAR_BLOCK);
        if (!TYPE_FILE.has(type)) {
          // Directory, link, device, PAX header: the body is discarded, never buffered and never emitted.
          this.current = null;
          this.streaming = null;
          this.remaining = size;
          this.skip = (TAR_BLOCK - (size % TAR_BLOCK)) % TAR_BLOCK;
          this.state = size > 0 ? "skip" : "header";
          progressed = true;
          continue;
        }
        if (!this.shouldCapture(fullName)) {
          this.current = null;
          this.streaming = { name: fullName, size };
          this.remaining = size;
          this.skip = (TAR_BLOCK - (size % TAR_BLOCK)) % TAR_BLOCK;
          if (size === 0) {
            this.onStreamedEntry?.({ name: fullName, size: 0 });
            this.streaming = null;
            this.state = "header";
          } else {
            this.state = "stream";
          }
          progressed = true;
          continue;
        }
        if (size > this.maxEntryBytes) {
          throw new Error(`entry ${fullName} of ${size} bytes exceeds the ${this.maxEntryBytes}-byte cap`);
        }
        this.current = { name: fullName, size, chunks: [] };
        this.state = size > 0 ? "body" : "emit";
        this.remaining = size;
        progressed = true;
        continue;
      }
      if (this.state === "stream") {
        const take = Math.min(this.remaining, this.buffer.length);
        if (take > 0) {
          const slice = this.buffer.subarray(0, take);
          this.onChunk?.(this.streaming!.name, slice);
          this.buffer = take === this.buffer.length ? Buffer.alloc(0) : this.buffer.subarray(take);
          this.remaining -= take;
        }
        if (this.remaining === 0) {
          const done = this.streaming!;
          this.streaming = null;
          this.onStreamedEntry?.({ name: done.name, size: done.size });
          this.state = this.skip > 0 ? "padding" : "header";
          progressed = true;
        }
        continue;
      }
      if (this.state === "skip") {
        const take = Math.min(this.remaining, this.buffer.length);
        this.buffer = take === this.buffer.length ? Buffer.alloc(0) : this.buffer.subarray(take);
        this.remaining -= take;
        if (this.remaining === 0) {
          this.state = this.skip > 0 ? "padding" : "header";
          progressed = true;
        }
        continue;
      }
      if (this.state === "zero") {
        if (this.buffer.length < TAR_BLOCK) break;
        const block = this.buffer.subarray(0, TAR_BLOCK);
        if (!block.every((byte) => byte === 0)) throw new Error("tar end-of-archive is a single zero block");
        this.state = "done";
        this.buffer = Buffer.alloc(0);
        break;
      }
      if (this.state === "body") {
        const take = Math.min(this.remaining, this.buffer.length);
        if (take > 0) {
          this.current?.chunks.push(Buffer.from(this.buffer.subarray(0, take)));
          this.buffer = take === this.buffer.length ? Buffer.alloc(0) : this.buffer.subarray(take);
          this.remaining -= take;
        }
        if (this.remaining === 0) {
          this.state = "emit";
          progressed = true;
        }
        continue;
      }
      if (this.state === "emit") {
        const entry = this.current!;
        const bytes = Buffer.concat(entry.chunks);
        this.current = null;
        // Move past the padding that brings the entry to a block boundary.
        const padding = (TAR_BLOCK - (entry.size % TAR_BLOCK)) % TAR_BLOCK;
        this.state = padding > 0 ? "padding" : "header";
        this.skip = padding;
        out.push({ name: entry.name, bytes });
        progressed = true;
        continue;
      }
      if (this.state === "padding") {
        const take = Math.min(this.skip, this.buffer.length);
        this.buffer = take === this.buffer.length ? Buffer.alloc(0) : this.buffer.subarray(take);
        this.skip -= take;
        if (this.skip === 0) {
          this.state = "header";
          progressed = true;
        }
        continue;
      }
    }
    return out;
  }

  /** True once the two-block end-of-archive marker has been read. */
  finished(): boolean {
    return this.state === "done";
  }

  end(): void {
    if (this.state === "done") return;
    if (this.state === "zero") throw new Error("tar end-of-archive is a single zero block");
    if (this.current || this.streaming || this.remaining > 0) {
      throw new Error("tar archive truncated: entry body incomplete");
    }
    if (this.buffer.length > 0 && this.state === "header") {
      throw new Error("tar archive truncated: partial header");
    }
    throw new Error("tar archive has no end-of-archive marker");
  }
}

export interface WalRange {
  timeline: number;
  startLsn: string;
  stopLsn: string;
}

/** `WAL-Ranges[0]` of the backup manifest: the only place a base backup records its stop position. */
export function readManifestWalRanges(manifestText: string): WalRange {
  let parsed: Record<string, unknown>;
  try {
    parsed = JSON.parse(manifestText) as Record<string, unknown>;
  } catch {
    throw new Error("backup_manifest is not JSON");
  }
  const ranges = parsed["WAL-Ranges"];
  // A base backup has exactly one WAL range: more than one would mean a timeline switch mid-backup.
  if (!Array.isArray(ranges) || ranges.length !== 1) {
    throw new Error("backup_manifest must carry exactly one WAL-Ranges entry");
  }
  const first = ranges[0];
  if (typeof first !== "object" || first === null || Array.isArray(first)) {
    throw new Error("backup_manifest WAL-Ranges entry is not an object");
  }
  const range = first as Record<string, unknown>;
  const timeline = range.Timeline;
  const startLsn = range["Start-LSN"];
  const stopLsn = range["End-LSN"];
  if (typeof timeline !== "number" || typeof startLsn !== "string" || typeof stopLsn !== "string") {
    throw new Error("backup_manifest WAL-Ranges entry is incomplete");
  }
  if (lsnValue(stopLsn) < lsnValue(startLsn)) throw new Error("backup_manifest end LSN precedes its start LSN");
  return { timeline, startLsn, stopLsn };
}

export function lsnValue(text: string): bigint {
  const match = /^([0-9A-Fa-f]{1,8})\/([0-9A-Fa-f]{1,8})$/.exec(text.trim());
  if (!match) throw new Error(`invalid LSN ${text}`);
  return (BigInt(parseInt(match[1]!, 16)) << 32n) + BigInt(parseInt(match[2]!, 16));
}
