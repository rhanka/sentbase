import { describe, expect, test } from "vitest";

import {
  ITERATIONS_DIAGNOSTIC,
  MAX_ITERATIONS,
  MIN_ITERATIONS,
  PASSWORD_DIAGNOSTIC,
  validateIterations,
  validatePassword
} from "../../tools/pgwire-verifier.js";

// A password the generator accepts, with boundary spaces and punctuation: the
// bytes a shell, a JSON secret and a client hand over unchanged.
const LITERAL_PASSWORD = "  pa ss:word!\"$%&'()*+,-./  ";

describe("password bytes", () => {
  test("keeps spaces and punctuation exactly as they arrive", () => {
    const bytes = Buffer.from(LITERAL_PASSWORD, "utf8");

    expect(validatePassword(bytes)).toBe(bytes);
    expect(Buffer.from(validatePassword(bytes)).toString("utf8")).toBe(LITERAL_PASSWORD);
  });

  test("accepts one byte and the whole printable range", () => {
    for (const password of ["a", " ", "~", '!"#$%&\'()*+,-./:;<=>?@[\\]^_`{|}~']) {
      const bytes = Buffer.from(password, "utf8");
      expect(Buffer.from(validatePassword(bytes)).toString("utf8")).toBe(password);
    }
  });

  test("refuses an empty password", () => {
    expect(() => validatePassword(Buffer.alloc(0))).toThrow(PASSWORD_DIAGNOSTIC);
  });

  test("refuses controls and DEL", () => {
    for (const byte of [0x00, 0x01, 0x09, 0x0a, 0x0d, 0x1f, 0x7f]) {
      expect(() => validatePassword(Buffer.from([0x70, byte]))).toThrow(PASSWORD_DIAGNOSTIC);
    }
  });

  test("refuses bytes that are not valid UTF-8", () => {
    // A lone continuation byte and two truncated multi-byte sequences.
    for (const bytes of [[0x80], [0xc3], [0xe2, 0x82], [0xf0, 0x9f]]) {
      expect(() => validatePassword(Buffer.from(bytes))).toThrow(PASSWORD_DIAGNOSTIC);
    }
  });

  test("refuses text SASLprep would normalize toward ASCII", () => {
    // The design's cases: a fullwidth A alone, and the bidi mix `pg` maps to `Aא`.
    for (const password of ["\uff21", "\uff21\u05d0", "p\u00e4ssword", "pa\u00a0ss", "pa\u200bss"]) {
      expect(() => validatePassword(Buffer.from(password, "utf8"))).toThrow(PASSWORD_DIAGNOSTIC);
    }
  });
});

describe("iteration count", () => {
  test("accepts both endpoints of the loader's range", () => {
    expect(validateIterations(MIN_ITERATIONS)).toBe(4_096);
    expect(validateIterations(MAX_ITERATIONS)).toBe(100_000);
  });

  test("refuses 4095 and 100001", () => {
    for (const iterations of [MIN_ITERATIONS - 1, MAX_ITERATIONS + 1, 0, -1, 4_096.5, Number.NaN]) {
      expect(() => validateIterations(iterations)).toThrow(ITERATIONS_DIAGNOSTIC);
    }
  });
});
