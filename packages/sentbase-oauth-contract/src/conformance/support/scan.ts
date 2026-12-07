/**
 * Secret registry and multi-pattern byte matcher (§4.2).
 *
 * Every secret the suite generates, observes or reads is registered before the haystack that
 * could carry it exists. Matching is a single-pass Aho–Corasick automaton over byte strings: a
 * full scan therefore costs one pass per haystack, not one pass per (secret × encoding ×
 * haystack), which is what keeps `c10` inside its budget on a real trace.
 *
 * The registry only ever reports the *label* of a hit and, for a receipt, the JSON pointer of
 * the offending member. The secret value never leaves this module.
 */

export type ScanLabel =
  | "authorization-code"
  | "state-key"
  | "pkce-verifier"
  | "client-secret"
  | "refresh-token"
  | "access-token"
  | "id-token"
  | "data-key"
  | "private-key"
  | "kek"
  | "fixture-secret"
  | "private-key-marker";

export interface ScanHit {
  label: ScanLabel;
}

/** A hit inside a JSON document, addressed so the seal step can redact exactly that member. */
export interface ReceiptHits {
  labels: ScanLabel[];
  pointers: string[];
}

const MIN_SECRET_BYTES = 16;
const PEM_MARKER = "-----BEGIN ";
const PEM_SUFFIX = "PRIVATE KEY-----";

/** Shown in a receipt instead of a value the seal step removed. */
export const REDACTED = "<redacted>";

function latin1(bytes: Uint8Array): string {
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString("latin1");
}

/**
 * Every encoding in which a byte string can reappear in a haystack (§4.2).
 *
 * Base64 is searched at the three byte alignments: a secret sitting behind 0, 1 or 2 leading
 * bytes of a larger structure (a scalar inside PKCS#8, a token inside a JSON blob) shares only
 * some of its encoded characters with the alignment-free encoding, so the neighbours'
 * characters are trimmed from both ends and the remainder must still match.
 */
export function encodings(secret: Uint8Array): Uint8Array[] {
  const forms: Uint8Array[] = [secret];
  const hex = Buffer.from(secret).toString("hex");
  forms.push(Buffer.from(hex, "latin1"), Buffer.from(hex.toUpperCase(), "latin1"));
  const canonical = Buffer.from(secret).toString("base64");
  forms.push(Buffer.from(canonical, "latin1"));
  const canonicalUnpadded = canonical.replace(/=+$/, "");
  if (canonicalUnpadded !== canonical) forms.push(Buffer.from(canonicalUnpadded, "latin1"));
  const url = Buffer.from(secret).toString("base64url");
  forms.push(Buffer.from(url, "latin1"));
  for (let filler = 1; filler < 3; filler++) {
    const wrapped = Buffer.concat([Buffer.alloc(filler, 0), Buffer.from(secret), Buffer.alloc(2, 0)]);
    const start = Math.ceil((filler * 8) / 6);
    const end = Math.floor(((filler + secret.byteLength) * 8) / 6);
    for (const encoding of ["base64", "base64url"] as const) {
      const encoded = wrapped.toString(encoding);
      // The filler adds leading characters; the trailing padding encodes bytes past the secret.
      const slice = encoded.slice(start, Math.max(start, end));
      if (slice.length > 0) forms.push(Buffer.from(slice, "latin1"));
    }
  }
  // A text secret can reappear percent-encoded with uppercase or lowercase hex digits (§4.2).
  const raw = latin1(secret);
  const escapedUpper = Array.from(secret, (byte) =>
    /[A-Za-z0-9\-._~]/.test(String.fromCharCode(byte))
      ? String.fromCharCode(byte)
      : "%" + byte.toString(16).toUpperCase().padStart(2, "0"),
  ).join("");
  if (escapedUpper !== raw) forms.push(Buffer.from(escapedUpper, "latin1"));
  const escapedLower = Array.from(secret, (byte) =>
    /[A-Za-z0-9\-._~]/.test(String.fromCharCode(byte))
      ? String.fromCharCode(byte)
      : "%" + byte.toString(16).toLowerCase().padStart(2, "0"),
  ).join("");
  if (escapedLower !== raw && escapedLower !== escapedUpper) forms.push(Buffer.from(escapedLower, "latin1"));
  return forms.filter((form) => form.length > 0);
}

interface Node {
  next: Map<number, number>;
  fail: number;
  labels: number[];
}

/** Aho–Corasick over a fixed alphabet of bytes. */
class Automaton {
  private nodes: Node[] = [{ next: new Map(), fail: 0, labels: [] }];
  private dirty = false;

  add(pattern: Uint8Array, label: number): void {
    if (pattern.length === 0) return;
    let state = 0;
    for (const byte of pattern) {
      let next = this.nodes[state]!.next.get(byte);
      if (next === undefined) {
        next = this.nodes.length;
        this.nodes.push({ next: new Map(), fail: 0, labels: [] });
        this.nodes[state]!.next.set(byte, next);
      }
      state = next;
    }
    this.nodes[state]!.labels.push(label);
    this.dirty = true;
  }

  private build(): void {
    const queue: number[] = [];
    for (const child of this.nodes[0]!.next.values()) queue.push(child);
    for (let index = 0; index < queue.length; index++) {
      const state = queue[index]!;
      for (const [byte, child] of this.nodes[state]!.next) {
        let fallback = this.nodes[state]!.fail;
        while (fallback !== 0 && !this.nodes[fallback]!.next.has(byte)) {
          fallback = this.nodes[fallback]!.fail;
        }
        const target = this.nodes[fallback]!.next.get(byte);
        this.nodes[child]!.fail = target !== undefined && target !== child ? target : 0;
        const inherited = this.nodes[this.nodes[child]!.fail]!.labels;
        if (inherited.length) this.nodes[child]!.labels = [...this.nodes[child]!.labels, ...inherited];
        queue.push(child);
      }
    }
    this.dirty = false;
  }

  /** Labels found anywhere in `haystack`, in match order, without duplicates. */
  scan(haystack: Uint8Array): number[] {
    if (this.dirty) this.build();
    const found: number[] = [];
    const seen = new Set<number>();
    let state = 0;
    for (const byte of haystack) {
      while (state !== 0 && !this.nodes[state]!.next.has(byte)) state = this.nodes[state]!.fail;
      const next = this.nodes[state]!.next.get(byte);
      state = next === undefined ? 0 : next;
      for (const label of this.nodes[state]!.labels) {
        if (!seen.has(label)) {
          seen.add(label);
          found.push(label);
        }
      }
    }
    return found;
  }
}

/** Text haystacks are scanned as given and with ASCII whitespace removed (PEM, wrapped base64). */
function withoutWhitespace(text: string): string {
  return text.replace(/[\t\n\v\f\r ]/g, "");
}

/** The bytes a haystack holder would produce for a bind value, a column or a buffer. */
export function bytesToUtf8(value: unknown): Uint8Array {
  if (value instanceof Uint8Array) return value;
  if (typeof value === "string") return new TextEncoder().encode(value);
  return new TextEncoder().encode(JSON.stringify(value) ?? String(value));
}

export class SecretRegistry {
  private readonly automaton = new Automaton();
  private readonly labels: ScanLabel[] = [];
  private readonly labelIndex = new Map<string, number>();

  private labelOf(name: ScanLabel): number {
    const known = this.labelIndex.get(name);
    if (known !== undefined) return known;
    const index = this.labels.push(name) - 1;
    this.labelIndex.set(name, index);
    return index;
  }

  /** Registers a secret in every encoding of §4.2. Refuses a secret too short to be one. */
  add(label: ScanLabel, secret: Uint8Array | string): void {
    const bytes = typeof secret === "string" ? new TextEncoder().encode(secret) : secret;
    if (bytes.byteLength < MIN_SECRET_BYTES) {
      throw new TypeError(`a registered secret needs at least ${MIN_SECRET_BYTES} bytes`);
    }
    const index = this.labelOf(label);
    for (const form of encodings(bytes)) this.automaton.add(form, index);
  }

  /** Registers a private signing key in every form `keyForms` derived from it. */
  addPrivateKey(forms: readonly Uint8Array[]): void {
    const index = this.labelOf("private-key");
    for (const form of forms) {
      if (form.byteLength < MIN_SECRET_BYTES) continue;
      for (const encoded of encodings(form)) this.automaton.add(encoded, index);
    }
  }

  get size(): number {
    return this.labels.length;
  }

  private labelsIn(haystack: Uint8Array): ScanLabel[] {
    return this.automaton.scan(haystack).map((index) => this.labels[index]!);
  }

  scanBytes(haystack: Uint8Array): ScanHit[] {
    return this.labelsIn(haystack).map((label) => ({ label }));
  }

  scanText(text: string): ScanHit[] {
    const found = new Set<ScanLabel>(this.labelsIn(new TextEncoder().encode(text)));
    const compact = withoutWhitespace(text);
    if (compact !== text) for (const hit of this.labelsIn(new TextEncoder().encode(compact))) found.add(hit);
    if (containsPrivateKeyMarker(text)) found.add("private-key-marker");
    return [...found].map((hit) => ({ label: hit }));
  }

  /**
   * A column, a bind value or a buffer, scanned both as bytes and as text: a `bytea` value can
   * carry an encoded secret, and its text rendering can carry a PEM header.
   */
  scanValue(value: unknown): ScanHit[] {
    const found = new Map<ScanLabel, ScanHit>();
    const raw = bytesToUtf8(value);
    for (const hit of this.scanBytes(raw)) found.set(hit.label, hit);
    const text = typeof value === "string" ? value : Buffer.from(raw.buffer, raw.byteOffset, raw.byteLength).toString("utf8");
    for (const hit of this.scanText(text)) found.set(hit.label, hit);
    return [...found.values()];
  }

  /** Scans a serialised receipt and reports the JSON pointers of the members that carry a secret. */
  scanReceipt(document: unknown): ReceiptHits {
    const labels = new Set<ScanLabel>();
    const pointers: string[] = [];
    const visit = (value: unknown, pointer: string): void => {
      if (typeof value === "string") {
        const hits = this.scanText(value);
        if (hits.length) {
          pointers.push(pointer);
          for (const hit of hits) labels.add(hit.label);
        }
        return;
      }
      if (Array.isArray(value)) {
        value.forEach((item, index) => visit(item, pointer + "/" + index));
        return;
      }
      if (value !== null && typeof value === "object") {
        for (const [key, member] of Object.entries(value)) visit(member, pointer + "/" + key.replace(/~/g, "~0").replace(/\//g, "~1"));
      }
    };
    visit(document, "");
    return { labels: [...labels], pointers };
  }
}

/** The PEM private-key header, in any algorithm spelling, is refused on sight. */
export function containsPrivateKeyMarker(text: string): boolean {
  let index = text.indexOf(PEM_MARKER);
  while (index !== -1) {
    const rest = text.slice(index + PEM_MARKER.length);
    const end = rest.indexOf(PEM_SUFFIX);
    if (end !== -1 && !/[^-A-Z 0-9]/.test(rest.slice(0, end))) return true;
    index = text.indexOf(PEM_MARKER, index + 1);
  }
  return false;
}
