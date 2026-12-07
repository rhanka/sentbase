import { isBuiltin } from "node:module";
import { readFileSync, readdirSync } from "node:fs";
import { join, relative, sep } from "node:path";
import { fileURLToPath } from "node:url";
import ts from "typescript";
import { describe, expect, it } from "vitest";
import { SUITE_NAME, SUITE_VERSION } from "../src/conformance/run.js";
import * as ports from "../src/ports/index.js";

const root = fileURLToPath(new URL("../", import.meta.url));
const src = join(root, "src");
const packageName = "@sentropic/sentbase-oauth-contract";
const options: ts.CompilerOptions = {
  module: ts.ModuleKind.NodeNext,
  moduleResolution: ts.ModuleResolutionKind.NodeNext,
  customConditions: ["@sentropic/source"],
};

function files(dir: string): string[] {
  return readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) return files(path);
    return /\.ts$/.test(entry.name) ? [path] : [];
  });
}

function specifiers(file: string): string[] {
  const source = ts.createSourceFile(file, readFileSync(file, "utf8"), ts.ScriptTarget.Latest, true);
  const result: string[] = [];
  function add(node: ts.Node | undefined) {
    if (!node || !ts.isStringLiteralLike(node)) throw new Error("Unresolved module specifier in " + file);
    result.push(node.text);
  }
  function visit(node: ts.Node) {
    if (ts.isImportDeclaration(node)) add(node.moduleSpecifier);
    else if (ts.isExportDeclaration(node) && node.moduleSpecifier) add(node.moduleSpecifier);
    else if (ts.isExternalModuleReference(node)) add(node.expression);
    else if (ts.isImportTypeNode(node) && ts.isLiteralTypeNode(node.argument)) add(node.argument.literal);
    else if (
      ts.isCallExpression(node) &&
      (node.expression.kind === ts.SyntaxKind.ImportKeyword ||
        (ts.isIdentifier(node.expression) && node.expression.text === "require"))
    )
      add(node.arguments[0]);
    ts.forEachChild(node, visit);
  }
  visit(source);
  return result;
}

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
        const target = ts.resolveModuleName(spec, file, options, ts.sys).resolvedModule?.resolvedFileName;
        if (!target) throw new Error("Could not resolve " + edge);
        const rel = relative(root, target);
        expect(rel.startsWith("..") || rel.startsWith(sep), edge + " escaped the package").toBe(false);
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
