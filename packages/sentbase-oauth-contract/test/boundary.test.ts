import { existsSync, readFileSync, readdirSync } from "node:fs";
import { isBuiltin } from "node:module";
import { join, relative, sep } from "node:path";
import { fileURLToPath } from "node:url";
import { init, parse } from "es-module-lexer";
import { describe, expect, it } from "vitest";
import { SUITE_NAME, SUITE_VERSION } from "../src/conformance/run.js";
import * as ports from "../src/ports/index.js";

// TypeScript 7 ships no JavaScript compiler API, so specifiers are lexed instead of parsed. es-module-lexer
// reports static imports, re-exports, dynamic imports and `import()` types; `require()`, `import x = require()`
// and the type-only re-export are recovered by scanning the source with comments and string contents blanked,
// at unchanged offsets. A gap is never silent: an unrecoverable form throws.

await init;

const root = fileURLToPath(new URL("../", import.meta.url));
const src = join(root, "src");
const packageName = "@sentropic/sentbase-oauth-contract";
const QUOTE = /["']/;

function files(dir: string): string[] {
  return readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) return files(path);
    return /\.(?:[cm]?ts|tsx)$/.test(entry.name) ? [path] : [];
  });
}

// Blank out everything that is not code, keeping every offset in place. Template literal text is blanked
// but `${...}` expressions stay visible, so a `require()` or `import()` inside one is still found.
function masked(contents: string): string {
  const out = contents.split("");
  let at = 0;
  // `template` frames are literal text; `interp` frames are `${...}` code with a brace depth.
  const stack: ({ kind: "template" } | { kind: "interp"; depth: number })[] = [];
  while (at < contents.length) {
    const top = stack[stack.length - 1];
    if (top?.kind === "template") {
      if (contents[at] === "\\") {
        out[at] = " ";
        if (at + 1 < contents.length) out[at + 1] = " ";
        at += 2;
      } else if (contents[at] === "`") {
        at += 1;
        stack.pop();
      } else if (contents.startsWith("${", at)) {
        at += 2;
        stack.push({ kind: "interp", depth: 1 });
      } else {
        out[at] = " ";
        at += 1;
      }
      continue;
    }
    if (contents.startsWith("//", at)) {
      const line = contents.indexOf("\n", at);
      const end = line === -1 ? contents.length : line;
      out.fill(" ", at, end);
      at = end;
    } else if (contents.startsWith("/*", at)) {
      const close = contents.indexOf("*/", at + 2);
      const end = close === -1 ? contents.length : close + 2;
      out.fill(" ", at, end);
      at = end;
    } else if (QUOTE.test(contents[at]!)) {
      const quote = contents[at]!;
      let end = at + 1;
      while (end < contents.length && contents[end] !== quote) end += contents[end] === "\\" ? 2 : 1;
      out.fill(" ", at + 1, Math.min(end, contents.length));
      at = end + 1;
    } else if (contents[at] === "`") {
      at += 1;
      stack.push({ kind: "template" });
    } else if (top?.kind === "interp" && contents[at] === "{") {
      top.depth += 1;
      at += 1;
    } else if (top?.kind === "interp" && contents[at] === "}") {
      top.depth -= 1;
      at += 1;
      if (top.depth === 0) stack.pop();
    } else at += 1;
  }
  return out.join("");
}

function literal(contents: string, quote: number): string {
  let end = quote + 1;
  while (end < contents.length && contents[end] !== contents[quote]) end += contents[end] === "\\" ? 2 : 1;
  if (end >= contents.length) throw new Error("Unterminated module specifier");
  if (contents[quote] === '"') {
    try {
      return JSON.parse(contents.slice(quote, end + 1));
    } catch {
      // Fall through to the JavaScript unescape below (`"a\'b"` is valid JS, not JSON).
    }
  }
  const raw = contents.slice(quote + 1, end);
  let decoded = "";
  for (let at = 0; at < raw.length; at += 1) {
    if (raw[at] !== "\\") {
      decoded += raw[at];
      continue;
    }
    at += 1;
    if (at >= raw.length) throw new Error("Unresolved module specifier");
    const escape = raw[at]!;
    switch (escape) {
      case "n": decoded += "\n"; break;
      case "t": decoded += "\t"; break;
      case "r": decoded += "\r"; break;
      case "b": decoded += "\b"; break;
      case "f": decoded += "\f"; break;
      case "v": decoded += "\v"; break;
      case "0": decoded += "\0"; break;
      case "x": {
        const hex = raw.slice(at + 1, at + 3);
        if (!/^[0-9a-fA-F]{2}$/.test(hex)) throw new Error("Unresolved module specifier");
        decoded += String.fromCharCode(parseInt(hex, 16));
        at += 2;
        break;
      }
      case "u": {
        if (raw[at + 1] === "{") {
          const close = raw.indexOf("}", at + 2);
          const hex = close === -1 ? "" : raw.slice(at + 2, close);
          if (!/^[0-9a-fA-F]+$/.test(hex)) throw new Error("Unresolved module specifier");
          const codePoint = parseInt(hex, 16);
          if (codePoint > 0x10ffff) throw new Error("Unresolved module specifier");
          decoded += String.fromCodePoint(codePoint);
          at = close;
        } else {
          const hex = raw.slice(at + 1, at + 5);
          if (!/^[0-9a-fA-F]{4}$/.test(hex)) throw new Error("Unresolved module specifier");
          decoded += String.fromCharCode(parseInt(hex, 16));
          at += 4;
        }
        break;
      }
      case "\n": break;
      case "\r": if (raw[at + 1] === "\n") at += 1; break;
      default: decoded += escape; break;
    }
  }
  return decoded;
}

function lineOf(contents: string, at: number): number {
  return contents.slice(0, at).split("\n").length;
}

function scan(file: string, contents = readFileSync(file, "utf8")): { at: number; specifier: string }[] {
  // `import x = require("…")` is TypeScript-only and the lexer rejects it. Lex a same-length copy where the
  // statement is one string; the `require` scan below reads its specifier from the original text.
  let lexable = contents;
  for (const match of contents.matchAll(/(?<!\w)import\s+\w+\s*=\s*require\([^)]*\)/g))
    lexable =
      lexable.slice(0, match.index) +
      "`".padEnd(match[0].length - 1, " ") +
      "`" +
      lexable.slice(match.index + match[0].length);
  const found: { at: number; specifier: string }[] = [];
  const covered = new Set<number>();
  const record = (at: number, specifier: string) => {
    covered.add(at);
    found.push({ at, specifier });
  };
  for (const entry of parse(lexable, file)[0]) {
    // `import.meta` is not a module reference.
    if (entry.t === 3) continue;
    // A dynamic import starts at its literal (`t: 2`: the character before is the call parenthesis); a static
    // one starts at its opening quote. The lexer leaves both unreadable when the literal needs unescaping.
    const at = entry.t === 2 ? entry.s : entry.s - 1;
    if (!QUOTE.test(contents[at] ?? "")) throw new Error("Unresolved module specifier in " + file);
    record(at, entry.n ?? literal(contents, at));
  }
  const scanning = masked(contents);
  // `require("…")`, `import("…")` and `import x = require("…")`: the literal follows the parenthesis.
  const calls = /(?<!\w)(?:require|import\s+\w+\s*=\s*require|import)\s*\(\s*/g;
  for (let match = calls.exec(scanning); match; match = calls.exec(scanning)) {
    const at = match.index + match[0].length;
    if (covered.has(at)) continue;
    // A computed argument: its target cannot be known from the source.
    if (!QUOTE.test(contents[at] ?? "")) throw new Error("Unresolved module specifier in " + file);
    record(at, literal(contents, at));
  }
  // The lexer reports every import declaration and every value re-export, so a `from "…"` it skipped is a
  // type-only re-export, which TypeScript erases. Any other skipped `from` would hide a real dependency.
  const clauses = /(?<!\w)from\s*/g;
  for (let match = clauses.exec(scanning); match; match = clauses.exec(scanning)) {
    const at = match.index + match[0].length;
    if (covered.has(at) || !QUOTE.test(contents[at] ?? "")) continue;
    const clause = /export\s+type\s+(?:\*|\{[^}]*\})\s*$/.test(scanning.slice(Math.max(0, match.index - 512), match.index));
    if (!clause) throw new Error("Unrecognized module specifier in " + file + ":" + lineOf(contents, at));
    record(at, literal(contents, at));
  }
  return found.sort((left, right) => left.at - right.at);
}

// The specifiers of a file, in source order.
function specifiers(file: string, contents?: string): string[] {
  return scan(file, contents).map((entry) => entry.specifier);
}

describe("module specifier scanner", () => {
  it("finds every import, export, require, import type and dynamic import form", () => {
    const source = [
      'import { a } from "./static.js";',
      'import type { B } from "./type-only.js";',
      'export { c } from "./re-export.js";',
      'export * from "./star.js";',
      'export type { D } from "./type-re-export.js";',
      'type E = import("./import-type.js").E;',
      'const f = import("./dynamic.js");',
      'const g = require("./require.js");',
    ].join("\n");
    expect(specifiers("consumer.ts", source)).toEqual([
      "./static.js",
      "./type-only.js",
      "./re-export.js",
      "./star.js",
      "./type-re-export.js",
      "./import-type.js",
      "./dynamic.js",
      "./require.js",
    ]);
  });
  it("refuses a specifier it cannot pin to a literal", () => {
    expect(() => specifiers("consumer.ts", "const f = import(computedPath);")).toThrow("Unresolved module specifier");
    expect(() => specifiers("consumer.ts", "const g = require(computedPath);")).toThrow("Unresolved module specifier");
  });
  it("does not read specifiers out of comments, strings or templates", () => {
    const source = [
      '// import "./commented.js";',
      '/* export * from "./commented.js"; */',
      'const quoted = \'import "./quoted.js"\';',
      'const template = `export * from "./templated.js"`;',
    ].join("\n");
    expect(specifiers("consumer.ts", source)).toEqual([]);
  });
  it("finds a require() inside a template literal interpolation", () => {
    expect(specifiers("consumer.ts", 'const s = `${require("../platform/index.js")}`;')).toEqual([
      "../platform/index.js",
    ]);
  });
  it("reads a single-quoted escaped specifier the lexer leaves unreadable", () => {
    expect(specifiers("consumer.ts", "const h = require('./\\u0063.js');")).toEqual(["./c.js"]);
  });
});

describe("package boundary", () => {
  it("declares the three entry points and no dependency", () => {
    const pkg = JSON.parse(readFileSync(join(root, "package.json"), "utf8"));
    expect(pkg.name).toBe(packageName);
    expect(pkg.license).toBe("MIT");
    expect(pkg.type).toBe("module");
    expect(Object.keys(pkg.exports).sort()).toEqual(["./conformance", "./ports", "./receipt"]);
    expect(pkg.dependencies).toBeUndefined();
    expect(pkg.peerDependencies).toBeUndefined();
    expect(pkg.optionalDependencies).toBeUndefined();
    expect(pkg.files).toEqual(["dist", "fixtures"]);
    expect(pkg.version).toMatch(/^0\.1\.0-pre\.\d+$/);
    expect(SUITE_VERSION).toBe(pkg.version);
    expect(SUITE_NAME).toBe(pkg.name);
    expect(Object.keys(ports)).toEqual([]);
  });

  it("declares the @sentropic/source pattern and packs through pack.mjs", () => {
    const pkg = JSON.parse(readFileSync(join(root, "package.json"), "utf8"));
    for (const entry of Object.values(pkg.exports) as Record<string, Record<string, string>>[]) {
      expect(entry["@sentropic/source"]).toBeDefined();
      expect(entry.types?.["@sentropic/source"]).toBe(entry["@sentropic/source"]);
    }
    expect(pkg.scripts.prepack).toContain("pack.mjs");
    expect(pkg.scripts.postpack).toContain("pack.mjs");
  });

  it("reports every type-only re-export the sources declare", () => {
    // The graph walk cannot notice a form the scanner drops, because a type-only re-export usually shares its
    // target with a value re-export in the same file. Each declaration is pinned by its own offset instead.
    const declarations = files(src).flatMap((file) => {
      const contents = readFileSync(file, "utf8");
      const clauses = [
        ...contents.matchAll(/export\s+type\s+(?:\*|\{(?:[^}]|\n)*\})\s*from\s+(["'])([^"']+)\1/g),
      ];
      return { file, offsets: clauses.map((clause) => clause.index + clause[0].length - clause[2]!.length - 2) };
    });
    expect(declarations.flatMap(({ offsets }) => offsets).length).toBeGreaterThan(0);
    for (const { file, offsets } of declarations) {
      const reported = new Set(scan(file).map((entry) => entry.at));
      expect(offsets.filter((offset) => !reported.has(offset)), file).toEqual([]);
    }
  });

  it("imports node: builtins only across the whole src graph", () => {
    const pending = files(src);
    expect(pending.length).toBeGreaterThan(0);
    const visited = new Set<string>();
    while (pending.length) {
      const file = pending.pop()!;
      if (visited.has(file)) continue;
      visited.add(file);
      for (const spec of specifiers(file)) {
        const edge = relative(src, file) + " imports " + spec;
        if (isBuiltin(spec)) continue;
        expect(spec.startsWith("."), edge + " (must be relative or node: builtin)").toBe(true);
        // Sources import with a `.js` extension under NodeNext; the file on disk carries the TypeScript one.
        const target = join(file, "..", spec).replace(/\.js$/, ".ts");
        if (!existsSync(target)) throw new Error("Could not resolve " + edge);
        const path = relative(root, target);
        expect(path.startsWith("..") || path.startsWith(sep), edge + " escaped the package").toBe(false);
        if (target.startsWith(src + sep)) pending.push(target);
      }
    }
  });

  it("keeps the receipt and ports modules free of conformance imports", () => {
    for (const dir of [join(src, "ports"), join(src, "receipt"), join(src, "support")]) {
      for (const file of files(dir)) {
        for (const spec of specifiers(file)) {
          expect(spec.includes("conformance"), relative(src, file)).toBe(false);
        }
      }
    }
  });
});
