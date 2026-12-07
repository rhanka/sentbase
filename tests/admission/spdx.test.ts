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

// A cross review found the evaluator failing open: an `OR` accepted an unasserted or unknown leaf
// because the tree short-circuited, `+` was swallowed into the id, and `AND` leaves that passed
// were classified as refused.
describe("spdx fail-closed boundaries", () => {
  const POLICY = {
    allow: ALLOW,
    copyleftFamilies: ["GPL", "LGPL", "MPL", "EPL", "CDDL", "EUPL"],
    networkCopyleftFamilies: ["AGPL", "OSL"],
    sourceAvailableFamilies: ["SSPL", "BUSL", "Elastic", "Commons-Clause"],
  };

  it.each(["MIT OR NOASSERTION", "MIT OR NONE", "NOASSERTION OR MIT", "MIT AND NOASSERTION"])(
    "%s is invalid and refused",
    (expression) => {
      expect(evaluateExpression(expression, { allow: ALLOW })).toEqual({ valid: false, allowed: false });
      expect(reasonClassFor(expression, POLICY)).toBe("licence-unknown");
    },
  );

  it.each(["BogusLicence", "MIT OR BogusLicence", "LicenseRef-acme", "MIT OR LicenseRef-acme"])(
    "%s is unknown and refused",
    (expression) => {
      const result = evaluateExpression(expression, { allow: ALLOW });
      expect(result.allowed).toBe(false);
      expect(reasonClassFor(expression, POLICY)).toBe("licence-unknown");
    },
  );

  it.each(["MIT+foo", "GPL-2.0+ +", "(MIT)+", "(MIT) WITH LLVM-exception", "MIT + +"])(
    "%s is a syntax error",
    (expression) => {
      expect(() => parseExpression(expression)).toThrow(/invalid/i);
    },
  );

  it("reads a trailing plus as the operator, never as part of the id", () => {
    const node = parseExpression("MPL-2.0+");
    expect(node).toMatchObject({ kind: "leaf", id: "MPL-2.0", plus: true });
    expect(reasonClassFor("MPL-2.0+", POLICY)).toBe("copyleft");
    expect(reasonClassFor("MPL+", POLICY)).toBe("copyleft");
  });

  it("classifies only the leaves that made the expression false", () => {
    // MIT is allowed: reading it through `familyOf` would report `licence-not-allowed`, which
    // outranks `licence-unknown` in the severity order.
    expect(reasonClassFor("MIT AND NOASSERTION", POLICY)).toBe("licence-unknown");
    expect(reasonClassFor("MIT AND LicenseRef-acme", POLICY)).toBe("licence-unknown");
    expect(reasonClassFor("GPL-3.0-only AND NOASSERTION", POLICY)).toBe("copyleft");
    expect(reasonClassFor("MIT OR ISC", POLICY)).toBeNull();
    expect(reasonClassFor("MIT OR GPL-3.0-only", POLICY)).toBeNull();
    expect(reasonClassFor("Unlicense OR MIT", POLICY)).toBeNull();
    expect(reasonClassFor("Apache-2.0 WITH LLVM-exception OR MIT", POLICY)).toBeNull();
    expect(reasonClassFor("Apache-2.0 OR BSL-1.0", POLICY)).toBeNull();
    expect(reasonClassFor("(MIT OR SSPL-1.0) AND GPL-3.0-only", POLICY)).toBe("copyleft");
    expect(reasonClassFor("(MIT OR Apache-2.0) AND Unicode-3.0", POLICY)).toBe("licence-not-allowed");
  });

  it("rejects empty Cargo slash sides as syntax errors", () => {
    for (const bad of ["MIT/", "/MIT", "/"]) {
      expect(() => parseExpression(bad)).toThrow(/invalid/i);
      expect(evaluateExpression(bad, { allow: ALLOW })).toEqual({ valid: false, allowed: false });
      expect(reasonClassFor(bad, POLICY)).toBe("licence-unknown");
    }
  });

  it("classifies valid SPDX ids from the full pinned list as licence-not-allowed rather than licence-unknown", () => {
    for (const id of ["BlueOak-1.0.0", "BSD-3-Clause-Attribution", "MIT-Modern-Variant"]) {
      expect(evaluateExpression(id, { allow: ALLOW })).toEqual({ valid: true, allowed: false });
      expect(reasonClassFor(id, POLICY)).toBe("licence-not-allowed");
    }
  });

  it("validates WITH exception ids against the pinned SPDX exception list", () => {
    expect(evaluateExpression("Apache-2.0 WITH LLVM-exception", { allow: ALLOW })).toEqual({ valid: true, allowed: false });
    expect(reasonClassFor("Apache-2.0 WITH LLVM-exception", POLICY)).toBe("licence-not-allowed");
    expect(evaluateExpression("Apache-2.0 WITH Bogus-Exception", { allow: ALLOW })).toEqual({ valid: false, allowed: false });
    expect(reasonClassFor("Apache-2.0 WITH Bogus-Exception", POLICY)).toBe("licence-unknown");
    expect(reasonClassFor("Apache-2.0 WITH Bogus-Exception OR MIT", POLICY)).toBe("licence-unknown");
  });
});
