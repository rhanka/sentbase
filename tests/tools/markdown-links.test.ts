import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, relative, resolve, sep } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

const REPO_ROOT = resolve(fileURLToPath(new URL(".", import.meta.url)), "..", "..");

function markdownFiles(dir: string): string[] {
  const found: string[] = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) found.push(...markdownFiles(path));
    else if (entry.name.endsWith(".md")) found.push(path);
  }
  return found.sort();
}

function stripCode(text: string): string {
  return text
    .replace(/^```[\s\S]*?^```/gm, "")
    .replace(/^~~~[\s\S]*?^~~~/gm, "")
    .replace(/`[^`\n]*`/g, "");
}

function linkDestinations(text: string): string[] {
  const destinations: string[] = [];
  const inline = /!?\[[^\]]*\]\(\s*(<[^>\n]+>|[^\s)]+)(?:\s+"[^"]*")?\s*\)/g;
  for (const match of text.matchAll(inline)) {
    const raw = match[1];
    if (raw) destinations.push(raw);
  }
  const reference = /^\s*\[[^\]]+\]:\s*(<[^>\n]+>|\S+)/gm;
  for (const match of text.matchAll(reference)) {
    const raw = match[1];
    if (raw) destinations.push(raw);
  }
  return destinations;
}

function isExternal(destination: string): boolean {
  return /^[a-zA-Z][a-zA-Z0-9+.-]*:/.test(destination) || destination.startsWith("//");
}

function findBrokenLinks(root: string, files: string[]): string[] {
  const rootResolved = resolve(root);
  const broken: string[] = [];
  for (const file of files) {
    const text = stripCode(readFileSync(file, "utf8"));
    for (const raw of linkDestinations(text)) {
      const destination = raw.startsWith("<") && raw.endsWith(">") ? raw.slice(1, -1) : raw;
      if (!destination || destination.startsWith("#") || isExternal(destination)) continue;
      const target = destination.split("#")[0]?.split("?")[0] ?? "";
      if (!target) continue;
      let decoded = target;
      try {
        decoded = decodeURIComponent(target);
      } catch {
        decoded = target;
      }
      const resolved = resolve(join(file, ".."), decoded);
      const insideRoot = resolved === rootResolved || resolved.startsWith(rootResolved + sep);
      if (!insideRoot || !existsSync(resolved)) {
        broken.push(`${relative(rootResolved, file)} -> ${destination}`);
      }
    }
  }
  return broken.sort();
}

describe("markdown relative links under docs/ and plan/", () => {
  it("reports a broken link and accepts a valid one", () => {
    const dir = mkdtempSync(join(tmpdir(), "markdown-links-"));
    try {
      const root = join(dir, "repo");
      mkdirSync(join(root, "docs"), { recursive: true });
      writeFileSync(join(root, "docs", "target.md"), "# Target\n");
      writeFileSync(
        join(root, "docs", "index.md"),
        "# Index\n\n[ok](./target.md)\n\n[bad](./missing.md)\n\n[web](https://example.org/x)\n\n[anchor](#index)\n",
      );
      expect(findBrokenLinks(root, [join(root, "docs", "index.md")])).toEqual([
        "docs/index.md -> ./missing.md",
      ]);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("has no broken relative links under docs/ and plan/", () => {
    const files = [
      ...markdownFiles(join(REPO_ROOT, "docs")),
      ...markdownFiles(join(REPO_ROOT, "plan")),
    ];
    expect(files.length).toBeGreaterThan(0);
    expect(findBrokenLinks(REPO_ROOT, files)).toEqual([]);
  });
});
