// Shared file helpers for the admission register (DESIGN-LOT-0.2.r2 §3).
// Generated files are byte-reproducible: keys sorted, two-space indent, trailing newline,
// and no timestamp anywhere.

import { createHash } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, readdirSync, statSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";

export const ROOT = process.cwd();
export const ADMISSION = join(ROOT, "admission");

export function sha256(data: string | Buffer): string {
  return createHash("sha256").update(data).digest("hex");
}

export function readJson<T = unknown>(path: string): T {
  return JSON.parse(readFileSync(path, "utf8")) as T;
}

export function readJsonIfPresent<T = unknown>(path: string, fallback: T): T {
  return existsSync(path) ? readJson<T>(path) : fallback;
}

// Stable serialisation: recursively sorted keys, two-space indent, one trailing newline.
export function stableJson(value: unknown): string {
  return `${JSON.stringify(sortKeys(value), null, 2)}\n`;
}

function sortKeys(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(sortKeys);
  if (value && typeof value === "object" && !Array.isArray(value)) {
    const entries = Object.entries(value as Record<string, unknown>).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
    return Object.fromEntries(entries.map(([key, item]) => [key, sortKeys(item)]));
  }
  return value;
}

export function writeStable(path: string, value: unknown): void {
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, stableJson(value));
}

export function listDir(path: string): string[] {
  if (!existsSync(path)) return [];
  return readdirSync(path).sort();
}

export function isDirectory(path: string): boolean {
  return existsSync(path) && statSync(path).isDirectory();
}

// The 64-hex digest of an evidence file name, or null for anything else (a colon breaks Make
// and some filesystems, so the bare hex is the only accepted name).
export const HEX64 = /^[a-f0-9]{64}$/;

export function hexOf(digest: string): string {
  const value = digest.replace(/^sha256:/, "");
  if (!HEX64.test(value)) throw new Error(`invalid sha256 digest: ${digest}`);
  return value;
}
