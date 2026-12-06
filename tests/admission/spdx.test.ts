import { describe, expect, it } from "vitest";
import { evaluateExpression, parseExpression, reasonClassFor } from "../../tools/admission/spdx.js";

const ALLOW = ["MIT", "Apache-2.0", "BSD-2-Clause", "BSD-3-Clause", "ISC", "Zlib"];
const evaluate = (expression: string, allow: string[] = ALLOW) =>
  evaluateExpression(expression, { allow }).allowed;

// SPDX 2.3 precedence: ( ) > + and WITH > AND > OR. The whole input must be consumed.
describe("spdx parser", () => {
  it("accepts a single id and rejects trailing tokens", () => {
    expect(parseExpression("MIT").kind).toBe("leaf");
    expect(() => parseExpression("MIT OR")).toThrow(/invalid/i);
    expect(() => parseExpression("MIT OR (")).toThrow(/invalid/i);
    expect(() => parseExpression("MIT Apache-2.0")).toThrow(/invalid/i);
  });

  it("normalizes the legacy Cargo slash to OR between two ids", () => {
    expect(evaluate("MIT/Apache-2.0")).toBe(true);
    expect(evaluate("Apache-2.0/GPL-3.0-only")).toBe(true);
    expect(evaluate("GPL-3.0-only/LGPL-2.1-only")).toBe(false);
    expect(evaluate("MIT/Apache-2.0/ISC")).toBe(false);
  });

  it("compares ids case-insensitively and requires upper-case operators", () => {
    expect(evaluate("mit")).toBe(true);
    expect(evaluate("MIT or ISC")).toBe(false);
    expect(() => parseExpression("MIT and ISC")).toThrow(/invalid/i);
  });
});

describe("spdx evaluation", () => {
  it.each([
    ["MIT OR GPL-3.0-only", true],
    ["MIT AND GPL-3.0-only", false],
    ["(MIT OR Apache-2.0) AND GPL-3.0-only", false],
    ["MIT OR (Apache-2.0 AND GPL-3.0-only)", true],
    ["Apache-2.0 WITH LLVM-exception", false],
    ["Apache-2.0 WITH LLVM-exception OR MIT", true],
    ["MIT+", false],
    ["MIT AND (ISC OR Zlib)", true],
    ["NOASSERTION", false],
    ["NONE", false],
    ["LicenseRef-acme-proprietary", false],
    ["", false],
    ["SomeId-9.9", false],
  ])("%s evaluates to %s", (expression, expected) => {
    expect(evaluate(expression)).toBe(expected);
  });

  it("fails an invalid expression before evaluating either side of an OR", () => {
    const result = evaluateExpression("MIT OR (", { allow: ALLOW });
    expect(result).toEqual({ valid: false, allowed: false });
  });

  it("does not short-circuit an AND whose first side is allowed", () => {
    expect(evaluateExpression("MIT AND (", { allow: ALLOW })).toMatchObject({ valid: false, allowed: false });
  });
});

describe("spdx reason class", () => {
  it("partitions the leaves that made an expression false, most severe first", () => {
    const policy = {
      allow: ALLOW,
      copyleftFamilies: ["GPL", "LGPL", "MPL", "EPL", "CDDL", "EUPL"],
      networkCopyleftFamilies: ["AGPL", "OSL"],
      sourceAvailableFamilies: ["SSPL", "BUSL", "Elastic", "Commons-Clause"],
    };
    expect(reasonClassFor("AGPL-3.0-only", policy)).toBe("network-copyleft");
    expect(reasonClassFor("BUSL-1.1", policy)).toBe("source-available");
    expect(reasonClassFor("GPL-3.0-or-later", policy)).toBe("copyleft");
    expect(reasonClassFor("MPL-2.0", policy)).toBe("copyleft");
    expect(reasonClassFor("Unicode-3.0", policy)).toBe("licence-not-allowed");
    expect(reasonClassFor("NOASSERTION", policy)).toBe("licence-unknown");
    expect(reasonClassFor("MIT AND AGPL-3.0-only", policy)).toBe("network-copyleft");
    expect(reasonClassFor("MIT", policy)).toBeNull();
  });

  it("anchors family membership at the start of the id", () => {
    const policy = {
      allow: ALLOW,
      copyleftFamilies: ["GPL"],
      networkCopyleftFamilies: ["AGPL"],
      sourceAvailableFamilies: [],
    };
    // AGPL is in the AGPL family, never in GPL.
    expect(reasonClassFor("AGPL-3.0-only", policy)).toBe("network-copyleft");
  });
});
