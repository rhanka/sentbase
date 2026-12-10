import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

// ODB-GOV-09: the Makefile must not carry a path from one developer's machine.
// A /home/<user>/ or /Users/<user>/ default makes a target silently point at a
// directory that exists nowhere else. Machine-specific locations belong in an
// environment variable or a command-line variable with no such default (see
// SENTROPIC_ROOT in the Makefile and README.md, "Make variables").

const MAKEFILE = join(dirname(fileURLToPath(import.meta.url)), "..", "..", "Makefile");
const FORBIDDEN = ["/home/", "/Users/"];

describe("Makefile portable paths", () => {
  it("contains no /home/ or /Users/ absolute path", () => {
    const lines = readFileSync(MAKEFILE, "utf8").split("\n");
    const hits = lines
      .map((line, index) => ({ line, number: index + 1 }))
      .filter(({ line }) => FORBIDDEN.some((pattern) => line.includes(pattern)));
    expect(hits, `machine-specific path(s) in Makefile: ${hits.map((hit) => `${hit.number}: ${hit.line.trim()}`).join("; ")}`).toEqual([]);
  });
});
