import { spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, mkdirSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { afterEach, describe, expect, it } from "vitest";

// ODB-GOV-09: the Makefile must not carry a path from one developer's machine.
// A /home/<user>/, /Users/<user>/, $(HOME)/ or ~/ default makes a target silently
// point at a directory that exists nowhere else. Machine-specific locations
// belong in an environment variable or a command-line variable with no such
// default (see SENTROPIC_ROOT in the Makefile and README.md, "Make variables").
// The scan covers the Makefile itself, files it includes, and root *.mk files,
// so a default cannot hide in an included file. Behaviour cases below run the
// audit-sentropic-* targets for real: each must refuse an unset, missing, or
// wrong SENTROPIC_ROOT with a named message instead of a raw grep error or
// silent zero rows.

const ROOT = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
const MAKEFILE = join(ROOT, "Makefile");

const FORBIDDEN: { label: string; pattern: RegExp }[] = [
  { label: "/home/<user>/ path", pattern: /\/home\/[^/\s"']+\// },
  { label: "/Users/<user>/ path", pattern: /\/Users\/[^/\s"']+\// },
  { label: "$(HOME)/ path", pattern: /\$\(\s*HOME\s*\)\// },
  { label: "${HOME}/ path", pattern: /\$\{\s*HOME\s*\}\// },
  { label: "~/ or ~<user>/ path", pattern: /(^|[\s"'=:(])~(\/|[A-Za-z0-9_-]+\/)/ },
  { label: "C:\\Users\\ path", pattern: /[A-Za-z]:\\+Users\\+/i },
  { label: "C:/Users/ path", pattern: /[A-Za-z]:\/Users\//i },
];

function makefileLikeFiles(): string[] {
  const files = [MAKEFILE];
  for (const line of readFileSync(MAKEFILE, "utf8").split("\n")) {
    const include = /^\s*-?include\s+(.+)$/.exec(line);
    const body = include?.[1];
    if (!body) continue;
    for (const token of body.split(/\s+/)) {
      if (!token || token.includes("$")) continue;
      const candidate = join(ROOT, token);
      if (existsSync(candidate)) files.push(candidate);
    }
  }
  for (const name of readdirSync(ROOT)) {
    if (name.endsWith(".mk")) files.push(join(ROOT, name));
  }
  return [...new Set(files)];
}

const TARGETS = ["audit-sentropic-tables", "audit-sentropic-types", "audit-sentropic-verbs", "audit-sentropic-grep"];

function runMake(target: string, sentropicRoot: string | undefined, extraEnv: Record<string, string> = {}): { status: number | null; out: string } {
  const env = { ...process.env };
  delete env.SENTROPIC_ROOT;
  delete env.PATTERN;
  Object.assign(env, extraEnv);
  if (sentropicRoot !== undefined) env.SENTROPIC_ROOT = sentropicRoot;
  const result = spawnSync("make", [target], { cwd: ROOT, env, encoding: "utf8", timeout: 20_000 });
  return { status: result.status, out: `${result.stdout ?? ""}${result.stderr ?? ""}` };
}

const tempDirs: string[] = [];

function tempDir(prefix = "sentropic-root-"): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

function fullFixture(prefix = "sentropic-root-"): string {
  const dir = tempDir(prefix);
  mkdirSync(join(dir, "src", "db"), { recursive: true });
  mkdirSync(join(dir, "drizzle"), { recursive: true });
  writeFileSync(join(dir, "src", "db", "schema.ts"), 'export const a = pgTable("a", {});\nexport const b = pgTable("b", {});\n');
  writeFileSync(join(dir, "drizzle", "0001.sql"), "CREATE TABLE t (id text, created timestamp);\n");
  writeFileSync(join(dir, "src", "index.ts"), "db.select().from(t);\n");
  return dir;
}

afterEach(() => {
  for (const dir of tempDirs.splice(0)) rmSync(dir, { recursive: true, force: true });
});

describe("Makefile portable paths", () => {
  it("contains no machine-specific path in the Makefile, its includes, or root *.mk files", () => {
    const hits: string[] = [];
    for (const file of makefileLikeFiles()) {
      readFileSync(file, "utf8").split("\n").forEach((line, index) => {
        for (const { label, pattern } of FORBIDDEN) {
          if (pattern.test(line)) hits.push(`${file}:${index + 1} [${label}] ${line.trim()}`);
        }
      });
    }
    expect(hits, `machine-specific path(s) found:\n${hits.join("\n")}`).toEqual([]);
  });
});

describe("audit-sentropic-* SENTROPIC_ROOT behaviour", () => {
  it.each(TARGETS)("refuses to run %s without SENTROPIC_ROOT", (target) => {
    const { status, out } = runMake(target, undefined);
    expect(status, out).not.toBe(0);
    expect(out).toContain("SENTROPIC_ROOT is required");
  });

  it.each(TARGETS)("refuses to run %s with a missing SENTROPIC_ROOT directory", (target) => {
    const { status, out } = runMake(target, join(tmpdir(), "sentropic-root-does-not-exist"));
    expect(status, out).not.toBe(0);
    expect(out).toContain("SENTROPIC_ROOT is not a directory");
  });

  it("names the missing file when SENTROPIC_ROOT is an empty directory", () => {
    const empty = tempDir();
    const tables = runMake("audit-sentropic-tables", empty);
    expect(tables.status, tables.out).not.toBe(0);
    expect(tables.out).toContain("does not contain src/db/schema.ts");
    const types = runMake("audit-sentropic-types", empty);
    expect(types.status, types.out).not.toBe(0);
    expect(types.out).toContain("does not contain a drizzle/ directory");
    const verbs = runMake("audit-sentropic-verbs", empty);
    expect(verbs.status, verbs.out).not.toBe(0);
    expect(verbs.out).toContain("does not contain a src/ directory");
    const grep = runMake("audit-sentropic-grep", empty);
    expect(grep.status, grep.out).not.toBe(0);
    expect(grep.out).toContain("does not contain a src/ directory");
  }, 60_000);

  it("runs every audit target against a minimal sentropic checkout", () => {
    const dir = fullFixture();
    const tables = runMake("audit-sentropic-tables", dir);
    expect(tables.status, tables.out).toBe(0);
    expect(tables.out).toContain("2");
    const types = runMake("audit-sentropic-types", dir);
    expect(types.status, types.out).toBe(0);
    expect(types.out).toContain("text");
    const verbs = runMake("audit-sentropic-verbs", dir);
    expect(verbs.status, verbs.out).toBe(0);
    expect(verbs.out).toContain(".select(");
    const grep = runMake("audit-sentropic-grep", dir, { PATTERN: "select" });
    expect(grep.status, grep.out).toBe(0);
    expect(grep.out).toContain("db.select()");
  }, 60_000);

  it("accepts a SENTROPIC_ROOT path containing spaces", () => {
    const dir = fullFixture("sentropic root with spaces-");
    const tables = runMake("audit-sentropic-tables", dir);
    expect(tables.status, tables.out).toBe(0);
    expect(tables.out).toContain("2");
  });
});
