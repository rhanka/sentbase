import { canonicalize } from "../src/support/jcs.js";
import { describe, expect, it } from "vitest";

describe("jcs", () => {
  it("serialises RFC 8785 number vectors", () => {
    expect(canonicalize({ a: 1 })).toBe('{"a":1}');
    expect(canonicalize(0)).toBe("0");
    expect(canonicalize(-0)).toBe("0");
    expect(canonicalize(1.5)).toBe("1.5");
    expect(canonicalize(1e21)).toBe("1e+21");
    expect(canonicalize(1e-7)).toBe("1e-7");
    expect(canonicalize(333333333.3333333)).toBe("333333333.3333333");
    expect(canonicalize(1.0000000000000001e-1)).toBe("0.1");
    expect(canonicalize(4.5)).toBe("4.5");
    expect(canonicalize(9007199254740992)).toBe("9007199254740992");
  });

  it("sorts object keys by UTF-16 code units", () => {
    expect(canonicalize({ b: 1, a: 2 })).toBe('{"a":2,"b":1}');
    expect(canonicalize({ "\u20ac": "Euro", "\r": "Carriage", "\ufb33": "Hebrew" })).toBe(
      '{"\\r":"Carriage","\u20ac":"Euro","\ufb33":"Hebrew"}',
    );
    // A supplementary character encodes as a high surrogate (\ud87e) that sorts below \ufb33.
    expect(canonicalize({ "\ufb33": "hebrew", "\ud87e\udc1e": "supplementary" })).toBe(
      '{"\ud87e\udc1e":"supplementary","\ufb33":"hebrew"}',
    );
  });

  it("escapes strings as the RFC requires", () => {
    expect(canonicalize("a\u0008b")).toBe('"a\\bb"');
    expect(canonicalize("\u000f")).toBe('"\\u000f"');
    expect(canonicalize("\u001f")).toBe('"\\u001f"');
    expect(canonicalize("\u007f")).toBe('"\u007f"');
    expect(canonicalize('quote"')).toBe('"quote\\""');
    expect(canonicalize("back\\slash")).toBe('"back\\\\slash"');
    expect(canonicalize("\u00e9")).toBe('"\u00e9"');
    expect(canonicalize("\ud83d\ude00")).toBe('"\ud83d\ude00"');
  });

  it("refuses lone surrogates while keeping valid surrogate pairs", () => {
    expect(canonicalize({ s: "\ud87e\udc1e" })).toBe('{"s":"\ud87e\udc1e"}');
    expect(() => canonicalize("\ud800")).toThrow(TypeError);
    expect(() => canonicalize("\udc00")).toThrow(TypeError);
    expect(() => canonicalize("a\ud800b")).toThrow(TypeError);
    expect(() => canonicalize({ "\ud800": 1 })).toThrow(TypeError);
  });

  it("keeps arrays in order and drops nothing", () => {
    expect(canonicalize([3, 1, 2])).toBe("[3,1,2]");
    expect(canonicalize({ a: [true, false, null] })).toBe('{"a":[true,false,null]}');
    expect(canonicalize([])).toBe("[]");
    expect(canonicalize({})).toBe("{}");
  });

  it("refuses values outside the JSON data model", () => {
    expect(() => canonicalize(Number.NaN)).toThrow(TypeError);
    expect(() => canonicalize(Number.POSITIVE_INFINITY)).toThrow(TypeError);
    expect(() => canonicalize({ a: undefined })).toThrow(TypeError);
    expect(() => canonicalize(undefined)).toThrow(TypeError);
    expect(() => canonicalize({ a: 1n })).toThrow(TypeError);
    expect(() => canonicalize({ a: () => 1 })).toThrow(TypeError);
    expect(() => canonicalize(new Date(0))).toThrow(TypeError);
    expect(() => canonicalize({ a: [undefined] })).toThrow(TypeError);
  });

  it("round-trips the fixture documents stably", () => {
    const document = { z: [1, 2, { y: "b", x: "a" }], a: { n: -1.25 } };
    expect(canonicalize(document)).toBe('{"a":{"n":-1.25},"z":[1,2,{"x":"a","y":"b"}]}');
  });
});
