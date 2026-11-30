import { readFileSync, readdirSync } from "node:fs";
import { isBuiltin } from "node:module";
import { join, relative, sep } from "node:path";
import { fileURLToPath } from "node:url";
import ts from "typescript";
import { expect, it } from "vitest";

const root = fileURLToPath(new URL("../", import.meta.url));
const src = join(root, "src");
const platform = join(src, "platform");
const packageName = "@sentropic/sentbase-cloudnative";
const options: ts.CompilerOptions = {
  module: ts.ModuleKind.NodeNext,
  moduleResolution: ts.ModuleResolutionKind.NodeNext,
  customConditions: ["@sentropic/source"],
};

function files(dir: string): string[] {
  return readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) return files(path);
    return /\.(?:[cm]?ts|tsx)$/.test(entry.name) ? [path] : [];
  });
}
function specifiers(file: string, contents = readFileSync(file, "utf8")): string[] {
  const source = ts.createSourceFile(file, contents, ts.ScriptTarget.Latest, true);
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

it("exports exactly the three actor and contract entrypoints", () => {
  const pkg = JSON.parse(readFileSync(join(root, "package.json"), "utf8"));
  expect(pkg.name).toBe(packageName);
  expect(Object.keys(pkg.exports).sort()).toEqual(["./contracts", "./platform", "./tenant"]);
});
it("detects type-only imports, re-exports and deferred loads", () => {
  const source = [
    'import type { A } from "../platform/index.js";',
    'export * from "@sentropic/sentbase-cloudnative/platform";',
    'type B = import("../platform/plan.js").PlatformPolicy;',
    'const load = () => import("../platform/catalog.js");',
    'const c = require("../platform/render.js");',
  ].join("\n");
  expect(specifiers("consumer.ts", source)).toEqual([
    "../platform/index.js",
    packageName + "/platform",
    "../platform/plan.js",
    "../platform/catalog.js",
    "../platform/render.js",
  ]);
  expect(() => specifiers("consumer.ts", "import(computedPath)")).toThrow("Unresolved module specifier");
});
it.each(["tenant", "contracts"])("keeps the complete %s import graph independent of platform", (entry) => {
  const pending = files(join(src, entry));
  expect(pending.length).toBeGreaterThan(0);
  const visited = new Set<string>();
  while (pending.length) {
    const file = pending.pop()!;
    if (visited.has(file)) continue;
    visited.add(file);
    for (const spec of specifiers(file)) {
      const edge = relative(src, file) + " imports " + spec;
      expect(spec, edge).not.toMatch(/^@sentropic\/sentbase-cloudnative\/platform(?:\/|$)/);
      if (isBuiltin(spec)) continue;
      const target = ts.resolveModuleName(spec, file, options, ts.sys).resolvedModule?.resolvedFileName;
      if (!target) throw new Error("Could not resolve " + edge);
      expect(target === platform || target.startsWith(platform + sep), edge).toBe(false);
      if (target.startsWith(src + sep)) pending.push(target);
    }
  }
});
