/**
 * RFC 8785 JSON Canonicalization Scheme, restricted to the JSON data model.
 *
 * Receipts hold integers only, so the number rules are still implemented in full: a
 * document that reaches this module with a fraction or an exponent must serialise the way
 * every other RFC 8785 implementation serialises it, otherwise two parties disagree on the
 * digest. Values outside the JSON data model are refused rather than silently dropped.
 */

const ESCAPES: Record<string, string> = {
  '"': '\\"',
  "\\": "\\\\",
  "\b": "\\b",
  "\f": "\\f",
  "\n": "\\n",
  "\r": "\\r",
  "\t": "\\t",
};

function quote(value: string): string {
  let out = '"';
  for (let i = 0; i < value.length; i++) {
    const unit = value.charCodeAt(i);
    if (unit >= 0xd800 && unit <= 0xdbff) {
      const low = i + 1 < value.length ? value.charCodeAt(i + 1) : 0;
      if (low >= 0xdc00 && low <= 0xdfff) {
        out += value.slice(i, i + 2);
        i++;
        continue;
      }
      throw new TypeError("JCS refuses lone surrogates");
    }
    if (unit >= 0xdc00 && unit <= 0xdfff) {
      throw new TypeError("JCS refuses lone surrogates");
    }
    const ch = value[i]!;
    const escape = ESCAPES[ch];
    if (escape !== undefined) {
      out += escape;
      continue;
    }
    out += unit < 0x20 ? "\\u" + unit.toString(16).padStart(4, "0") : ch;
  }
  return out + '"';
}

/** ECMAScript number serialisation, which is what RFC 8785 §3.2.2.3 specifies. */
function number(value: number): string {
  if (!Number.isFinite(value)) throw new TypeError("JCS refuses non-finite numbers");
  // String(-0) is "0", the canonical form RFC 8785 requires.
  return String(value);
}

function serialize(value: unknown): string {
  if (value === null) return "null";
  switch (typeof value) {
    case "boolean":
      return value ? "true" : "false";
    case "number":
      return number(value);
    case "string":
      return quote(value);
    case "object":
      break;
    default:
      throw new TypeError(`JCS refuses a value of type ${typeof value}`);
  }
  if (Array.isArray(value)) {
    return "[" + value.map((item) => serialize(item)).join(",") + "]";
  }
  const prototype = Object.getPrototypeOf(value);
  if (prototype !== Object.prototype && prototype !== null) {
    throw new TypeError("JCS refuses non-plain objects");
  }
  const record = value as Record<string, unknown>;
  const members = Object.keys(record)
    .sort((left, right) => {
      // RFC 8785 sorts on UTF-16 code units, which is the comparison JavaScript applies.
      for (let index = 0; index < Math.min(left.length, right.length); index++) {
        const delta = left.charCodeAt(index) - right.charCodeAt(index);
        if (delta !== 0) return delta;
      }
      return left.length - right.length;
    })
    .map((key) => quote(key) + ":" + serialize(record[key]));
  return "{" + members.join(",") + "}";
}

/** Canonical JSON text of `value`, as RFC 8785 defines it. */
export function canonicalize(value: unknown): string {
  return serialize(value);
}
