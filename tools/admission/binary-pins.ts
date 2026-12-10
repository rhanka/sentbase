// Binary pin provenance (DESIGN-LOT-0.2.r2 §2, rule RS; review P1.2).
//
// `tools/admission/binaries.json` records, per binary, the release `url` and its `sha256` plus the
// publisher's `checksumSource`. Until now only the URL pin was consumed: nothing tied the recorded
// sha256 to what the publisher says it published, so a mistyped or substituted digest would have been
// scanned and admitted on its own authority. `make check-binary-pins` resolves every
// `checksumSource` and refuses a pin the publisher does not confirm. It is the only target of this
// branch allowed to reach the network, and it is deliberately not part of `make check`.

import { pathToFileURL } from "node:url";
import { readBinaryRegistry } from "./pins.js";
import type { BinaryEntry } from "./pins.js";

export interface CheckedPin {
  id: string;
  sha256: string;
  /** The digest of the file the runner executes: what the image build and the binding both compare. */
  executableSha256: string;
  checksumSource: string;
  /** The download URL the pin was recorded for: its artefact filename binds the checksum to it. */
  url: string;
}

/**
 * The registry entries whose provenance must be resolved, in registry order. Any registry problem —
 * a missing file, malformed JSON, one malformed entry — throws: a partially readable registry must
 * never shrink the set of pins the step verifies (review P1).
 */
export function pinsToCheck(root?: string): CheckedPin[] {
  const registry = readBinaryRegistry(root);
  if (registry.problems.length > 0) {
    throw Error(`the binary registry is invalid: ${registry.problems.join(",")}`);
  }
  return registry.binaries.map((entry: BinaryEntry) => ({
    id: entry.id,
    sha256: entry.sha256,
    executableSha256: entry.executableSha256,
    checksumSource: entry.checksumSource,
    url: entry.url,
  }));
}

export interface BinaryPinsResult {
  exitCode: number;
  confirmed: number;
  total: number;
  errors: string[];
}

/** The one network call the step makes, injectable so a test can prove it is never reached. */
export type Fetcher = (url: string) => Promise<{ ok: boolean; status: number; text: () => Promise<string> }>;

/**
 * What the publisher has to confirm for one entry: the release artefact (its filename is the one the
 * download `url` names). The executable digest of an archived binary is derived from that verified
 * archive — `s5cmd`'s `s5cmd_checksums.txt` covers the archive it names and publishes no per-file
 * checksum for the `s5cmd` inside it — so a publisher per-file line is not a precondition of the
 * register; the image build and the lab pin verify the extracted executable against
 * `executableSha256` instead (BRANCH.md, "The one source of truth for the digests"). A bare artefact
 * (`kubectl`) has one digest, so that single publisher check confirms its executable too.
 */
export function expectedDigests(pin: CheckedPin): { digest: string; label: string }[] {
  return [{ digest: pin.sha256, label: artifactName(pin.url) || pin.url }];
}

/**
 * Resolves every pin against its publisher. The registry is validated first: a registry problem
 * fails the run before the first fetch, because verifying the readable half of a broken registry is
 * exactly the false "n/N confirmed" this step must not produce.
 */
export async function runBinaryPins(
  options: { root?: string; fetcher?: Fetcher; log?: (line: string) => void } = {},
): Promise<BinaryPinsResult> {
  const errors: string[] = [];
  const log = options.log ?? ((line: string) => process.stdout.write(`${line}\n`));
  let pins: CheckedPin[];
  try {
    pins = pinsToCheck(options.root);
  } catch (error) {
    return { exitCode: 1, confirmed: 0, total: 0, errors: [(error as Error).message] };
  }
  if (pins.length === 0) return { exitCode: 1, confirmed: 0, total: 0, errors: ["the binary registry declares no pin"] };
  const fetcher: Fetcher = options.fetcher ?? ((url) => fetch(url, { redirect: "follow" }));
  const expected = pins.flatMap(expectedDigests);
  let confirmed = 0;
  for (const pin of pins) {
    let text: string;
    try {
      const response = await fetcher(pin.checksumSource);
      if (!response.ok) {
        errors.push(`${pin.id}: ${pin.checksumSource} answered ${response.status}`);
        continue;
      }
      text = await response.text();
    } catch (error) {
      errors.push(`${pin.id}: ${pin.checksumSource} unreachable (${(error as Error).message})`);
      continue;
    }
    // Main's filename-bound and URL-bound binding is kept: the artefact digest is bound to the
    // download URL (and, for a bare single-digest document, to `<url>.sha256`). See expectedDigests
    // for why an archived executable's digest is not publisher-confirmed here.
    for (const digest of expectedDigests(pin)) {
      const boundTo = pin.url;
      if (!confirmsPin(text, digest.digest, boundTo, pin.checksumSource)) {
        errors.push(`${pin.id}: ${pin.checksumSource} does not publish ${digest.digest} for ${digest.label}`);
        continue;
      }
      confirmed += 1;
      log(`check-binary-pins: ${pin.id}: ${digest.digest} confirmed by ${pin.checksumSource} (${digest.label})`);
    }
  }
  log(`check-binary-pins: ${confirmed}/${expected.length} digests confirmed`);
  return { exitCode: errors.length === 0 ? 0 : 1, confirmed, total: expected.length, errors };
}

/** The last path segment of a URL, without a query string or fragment. */
function artifactName(url: string): string {
  try {
    const parsed = new URL(url);
    const segment = parsed.pathname.split("/").filter(Boolean).at(-1) ?? "";
    return decodeURIComponent(segment);
  } catch {
    return url.split(/[?#]/)[0]!.split("/").filter(Boolean).at(-1) ?? "";
  }
}

/** An archive a publisher ships several builds of: its name alone is not enough to bind a digest. */
const ARCHIVE = /\.(tar\.gz|tgz|tar\.xz|tar\.bz2|tar\.zst|zip|gz|xz|bz2)$/i;

function isBareArtifact(name: string): boolean {
  return name.length > 0 && !ARCHIVE.test(name);
}

/**
 * A publisher checksum file lists `<sha256>  <file>` or `<sha256> <file>` per line; the pin is
 * confirmed only when a line's digest is the recorded one *and* the file it names is the artefact the
 * download `url` points at. A checksum of another build of the same release (the ARM64 archive, say)
 * names another file and therefore confirms nothing (review P1).
 *
 * `dl.k8s.io` publishes `<hex>` alone, with no filename, per artefact URL. Such a document carries no
 * evidence of its own about which artefact it describes, so it is accepted only when it is exactly
 * one digest *and* `checksumSource` is the document the publisher serves for this exact download URL:
 * `<url>.sha256`. Without that link the same digest would confirm every URL it was copied to — the
 * ARM64 check would pass on the AMD64 pin (review round 3, P1).
 */
export function confirmsPin(text: string, sha256: string, url: string, checksumSource: string): boolean {
  const wanted = sha256.replace(/^sha256:/i, "").toLowerCase();
  if (!/^[a-f0-9]{64}$/.test(wanted)) return false;
  const expected = artifactName(url);
  const lines = text
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter((line) => line.length > 0 && !line.startsWith("#"));
  // The single-digest form: one bare digest, nothing else. It can only describe a URL that denotes
  // the artefact directly — never an archive a publisher also ships other builds of — and only when
  // the source is that URL's own checksum document.
  if (lines.length === 1 && /^[a-f0-9]{64}$/i.test(lines[0]!)) {
    return (
      isBareArtifact(expected) &&
      lines[0]!.toLowerCase() === wanted &&
      checksumSource === `${url}.sha256`
    );
  }
  for (const line of lines) {
    const fields = line.split(/\s+/);
    if (fields[0]?.toLowerCase() !== wanted) continue;
    const named = (fields[1] ?? "").replace(/^\*/, "").replace(/^\.\//, "");
    if (named === "" || artifactName(named) !== expected) continue;
    return true;
  }
  return false;
}

async function main(): Promise<number> {
  const result = await runBinaryPins({ root: process.env.ADMISSION_WORK || undefined });
  for (const error of result.errors) process.stderr.write(`check-binary-pins: ${error}\n`);
  return result.exitCode;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  process.exitCode = await main();
}
