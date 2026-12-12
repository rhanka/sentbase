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

// Remove fenced code blocks and inline code spans so example links in code
// are not checked. Line endings are normalised (CRLF and lone CR become LF)
// before splitting. A fence opening may be indented by 0-3 spaces (for
// example inside a list item); 4 or more spaces is an indented code block,
// not a fence opening, so it does not start a fenced block. A closing fence
// must use the same marker and be at least as long as the opening fence.
// Policy for an unclosed fence: only closed blocks are removed, so the
// tail after a stray opening fence stays checked instead of being silently
// skipped to the end of the file. Policy for blockquoted fences: a fence
// prefixed by `> ` does not open a fenced block in this scanner, so links
// inside a blockquoted fence example stay checked (and are reported when
// broken) instead of being silently skipped.
function stripCode(text: string): string {
  const normalised = text.replace(/\r\n?/g, "\n");
  const kept: string[] = [];
  let fenceMarker: string | null = null;
  let fenceLength = 0;
  let buffered: string[] = [];
  for (const line of normalised.split("\n")) {
    if (fenceMarker === null) {
      const opening = /^ {0,3}(`{3,}|~{3,})(.*)$/.exec(line);
      const marker = opening?.[1];
      if (marker && !(marker.startsWith("`") && (opening?.[2] ?? "").includes("`"))) {
        fenceMarker = marker[0] ?? null;
        fenceLength = marker.length;
        buffered = [line];
        continue;
      }
      kept.push(line);
      continue;
    }
    buffered.push(line);
    const closing = /^ {0,3}(`{3,}|~{3,})\s*$/.exec(line)?.[1];
    if (closing && closing[0] === fenceMarker && closing.length >= fenceLength) {
      fenceMarker = null;
      buffered = [];
    }
  }
  if (fenceMarker !== null) kept.push(...buffered);
  return kept.join("\n").replace(/`[^`\n]*`/g, "");
}

function skipWhitespace(text: string, start: number): number {
  let index = start;
  while (index < text.length && /\s/.test(text[index] ?? "")) index += 1;
  return index;
}

// Parse one destination at `start`: the angle-bracket form (kept with its
// brackets, so the caller strips them) or a bare run that stops at unescaped
// whitespace. Parentheses inside a bare destination must balance, so
// `./missing(a(b)).md` is one destination and needs a depth counter rather than
// a pattern. Backslash escapes are honoured only to find where the destination
// ends; escaped characters stay verbatim in the returned text.
function parseDestination(text: string, start: number): { raw: string; next: number } | null {
  if (text[start] === "<") {
    let index = start + 1;
    while (index < text.length) {
      const char = text[index] ?? "";
      if (char === "\\") index += 2;
      else if (char === ">") return { raw: text.slice(start, index + 1), next: index + 1 };
      else if (char === "<" || char === "\n") return null;
      else index += 1;
    }
    return null;
  }
  let depth = 0;
  let index = start;
  while (index < text.length) {
    const char = text[index] ?? "";
    if (char === "\\") {
      index += 2;
      continue;
    }
    if (/\s/.test(char)) break;
    if (char === "<") return null;
    if (char === "(") depth += 1;
    else if (char === ")") {
      if (depth === 0) break;
      depth -= 1;
    }
    index += 1;
  }
  if (index === start || depth !== 0) return null;
  return { raw: text.slice(start, index), next: index };
}

// Parse the optional title after a destination: `"..."`, `'...'` or `(...)`.
// An escaped delimiter stays inside the title, so `'It\'s missing'` is one
// title instead of a truncated one that would stop matching the whole link.
function parseTitle(text: string, start: number): number | null {
  const opener = text[start] ?? "";
  const closer = opener === "(" ? ")" : opener;
  if (opener !== '"' && opener !== "'" && opener !== "(") return null;
  let index = start + 1;
  while (index < text.length) {
    const char = text[index] ?? "";
    if (char === "\\") index += 2;
    else if (char === closer) return index + 1;
    else index += 1;
  }
  return null;
}

function inlineDestinations(text: string): string[] {
  const destinations: string[] = [];
  let cursor = text.indexOf("](");
  while (cursor !== -1) {
    let index = skipWhitespace(text, cursor + 2);
    const destination = parseDestination(text, index);
    if (destination) {
      index = skipWhitespace(text, destination.next);
      if (text[index] === ")") {
        destinations.push(destination.raw);
      } else {
        const afterTitle = parseTitle(text, index);
        const closing = afterTitle === null ? -1 : skipWhitespace(text, afterTitle);
        if (closing !== -1 && text[closing] === ")") destinations.push(destination.raw);
      }
    }
    cursor = text.indexOf("](", cursor + 2);
  }
  return destinations;
}

function linkDestinations(text: string): string[] {
  const destinations = inlineDestinations(text);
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
      // Policy: a relative destination that resolves outside the repository
      // root is reported as broken, because this guard can only verify
      // targets inside this repository. Cross-checkout targets must be
      // written as plain text or as an absolute URL, not as a relative link.
      const insideRoot = resolved === rootResolved || resolved.startsWith(rootResolved + sep);
      if (!insideRoot || !existsSync(resolved)) {
        broken.push(`${relative(rootResolved, file)} -> ${destination}`);
      }
    }
  }
  return broken.sort();
}

function brokenLinksFor(content: string): string[] {
  const dir = mkdtempSync(join(tmpdir(), "markdown-links-"));
  try {
    const root = join(dir, "repo");
    mkdirSync(join(root, "docs"), { recursive: true });
    writeFileSync(join(root, "docs", "target.md"), "# Target\n");
    writeFileSync(join(root, "docs", "target(a(b)).md"), "# Nested\n");
    writeFileSync(join(root, "docs", "index.md"), content);
    return findBrokenLinks(root, [join(root, "docs", "index.md")]);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

describe("markdown link destinations only under docs/ and plan/ (not code-span citations)", () => {
  it("reports a broken link and accepts a valid one", () => {
    expect(
      brokenLinksFor(
        "# Index\n\n[ok](./target.md)\n\n[bad](./missing.md)\n\n[web](https://example.org/x)\n\n[anchor](#index)\n",
      ),
    ).toEqual(["docs/index.md -> ./missing.md"]);
  });

  it("still checks links after an unclosed fence", () => {
    const content = ["# Index", "", "```text", "[tail](./missing-tail.md)", ""].join("\n");
    expect(brokenLinksFor(content)).toEqual(["docs/index.md -> ./missing-tail.md"]);
  });

  it("strips an indented fence inside a list item", () => {
    const content = [
      "# Index",
      "",
      "- item",
      "  ```text",
      "  [inside](./missing-inside.md)",
      "  ```",
      "",
      "[outside](./missing-outside.md)",
      "",
    ].join("\n");
    expect(brokenLinksFor(content)).toEqual(["docs/index.md -> ./missing-outside.md"]);
  });

  it("strips a fenced block whose lines end with CRLF", () => {
    const content =
      "# Index\r\n\r\n```text\r\n[inside](./missing-inside.md)\r\n```\r\n\r\n[outside](./missing-outside.md)\r\n";
    expect(brokenLinksFor(content)).toEqual(["docs/index.md -> ./missing-outside.md"]);
  });

  it("does not open a fence on a line indented by four spaces", () => {
    const content = [
      "# Index",
      "",
      "    ```text",
      "[real](./missing-real.md)",
      "```text",
      "[inside](./missing-inside.md)",
      "```",
      "",
    ].join("\n");
    expect(brokenLinksFor(content)).toEqual(["docs/index.md -> ./missing-real.md"]);
  });

  it("does not close a fence on a line indented by four spaces", () => {
    const content = [
      "# Index",
      "",
      "```text",
      "    ```",
      "[inside](./missing-inside.md)",
      "```",
      "",
      "[outside](./missing-outside.md)",
      "",
    ].join("\n");
    expect(brokenLinksFor(content)).toEqual(["docs/index.md -> ./missing-outside.md"]);
  });

  it("checks links with single-quoted titles", () => {
    expect(brokenLinksFor("# Index\n\n[ok](./target.md 'T')\n\n[bad](./missing-title.md 'T')\n")).toEqual([
      "docs/index.md -> ./missing-title.md",
    ]);
  });

  it("checks destinations with balanced parentheses", () => {
    expect(brokenLinksFor("# Index\n\n[bad](./missing(1).md)\n\n[bad2](./missing(a)(b).md \"T\")\n")).toEqual([
      "docs/index.md -> ./missing(1).md",
      "docs/index.md -> ./missing(a)(b).md",
    ]);
  });

  it("checks destinations with nested parentheses", () => {
    expect(
      brokenLinksFor(
        "# Index\n\n[ok](./target(a(b)).md)\n\n[bad](./missing(a(b)).md)\n\n[bad2](./missing(a(b)c).md \"T\")\n",
      ),
    ).toEqual(["docs/index.md -> ./missing(a(b)).md", "docs/index.md -> ./missing(a(b)c).md"]);
  });

  it("keeps an escaped apostrophe inside a single-quoted title", () => {
    expect(brokenLinksFor("# Index\n\n[ok](./target.md 'It\\'s fine')\n\n[bad](./missing.md 'It\\'s missing')\n")).toEqual([
      "docs/index.md -> ./missing.md",
    ]);
  });

  it("keeps an escaped double quote inside a double-quoted title", () => {
    expect(brokenLinksFor('# Index\n\n[ok](./target.md "a \\"quoted\\" word")\n\n[bad](./missing.md "a \\"quoted\\" word")\n')).toEqual([
      "docs/index.md -> ./missing.md",
    ]);
  });

  it("reports a destination that resolves outside the repository root", () => {
    expect(brokenLinksFor("# Index\n\n[ok](./target.md)\n\n[outside](../../outside.md)\n")).toEqual([
      "docs/index.md -> ../../outside.md",
    ]);
  });

  it("checks angle-bracket destinations", () => {
    expect(brokenLinksFor("# Index\n\n[ok](<./target.md>)\n\n[bad](<./missing-angle.md>)\n")).toEqual([
      "docs/index.md -> ./missing-angle.md",
    ]);
  });

  it("checks reference-definition destinations", () => {
    const content = [
      "# Index",
      "",
      "[ok][target] and [bad][missingref] and [bad-angle][missingangle]",
      "",
      "[target]: ./target.md",
      "[missingref]: ./missing-ref.md",
      "[missingangle]: <./missing-angle-ref.md>",
      "",
    ].join("\n");
    expect(brokenLinksFor(content)).toEqual([
      "docs/index.md -> ./missing-angle-ref.md",
      "docs/index.md -> ./missing-ref.md",
    ]);
  });

  it("has no broken relative markdown link destinations under docs/ and plan/", () => {
    const files = [
      ...markdownFiles(join(REPO_ROOT, "docs")),
      ...markdownFiles(join(REPO_ROOT, "plan")),
    ];
    expect(files.length).toBeGreaterThan(0);
    expect(findBrokenLinks(REPO_ROOT, files)).toEqual([]);
  });
});
