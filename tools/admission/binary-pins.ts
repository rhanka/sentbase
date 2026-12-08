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
  checksumSource: string;
}

/** The registry entries whose provenance must be resolved, in registry order. */
export function pinsToCheck(root?: string): CheckedPin[] {
  return readBinaryRegistry(root).binaries.map((entry: BinaryEntry) => ({
    id: entry.id,
    sha256: entry.sha256,
    checksumSource: entry.checksumSource,
  }));
}

/**
 * A publisher checksum file lists `<sha256>  <file>` or `<sha256> <file>` per line; the pin is
 * confirmed when the recorded digest appears as the whole first field of some line. Nothing else
 * counts: a comment, a digest of another file, or a truncated digest never confirms a pin.
 */
export function confirmsPin(text: string, sha256: string): boolean {
  const wanted = sha256.replace(/^sha256:/i, "").toLowerCase();
  if (!/^[a-f0-9]{64}$/.test(wanted)) return false;
  for (const raw of text.split(/\r?\n/)) {
    const line = raw.trim();
    if (!line || line.startsWith("#")) continue;
    const fields = line.split(/\s+/);
    if (fields[0]?.toLowerCase() === wanted) return true;
  }
  return false;
}

async function main(): Promise<number> {
  const root = process.env.ADMISSION_WORK || undefined;
  const pins = pinsToCheck(root);
  if (pins.length === 0) {
    process.stderr.write("check-binary-pins: the binary registry declares no pin\n");
    return 1;
  }
  let failures = 0;
  for (const pin of pins) {
    let text: string;
    try {
      const response = await fetch(pin.checksumSource, { redirect: "follow" });
      if (!response.ok) {
        process.stderr.write(`check-binary-pins: ${pin.id}: ${pin.checksumSource} answered ${response.status}\n`);
        failures += 1;
        continue;
      }
      text = await response.text();
    } catch (error) {
      process.stderr.write(`check-binary-pins: ${pin.id}: ${pin.checksumSource} unreachable (${(error as Error).message})\n`);
      failures += 1;
      continue;
    }
    if (!confirmsPin(text, pin.sha256)) {
      process.stderr.write(`check-binary-pins: ${pin.id}: ${pin.checksumSource} does not publish ${pin.sha256}\n`);
      failures += 1;
      continue;
    }
    process.stdout.write(`check-binary-pins: ${pin.id}: ${pin.sha256} confirmed by ${pin.checksumSource}\n`);
  }
  process.stdout.write(`check-binary-pins: ${pins.length - failures}/${pins.length} pins confirmed\n`);
  return failures === 0 ? 0 : 1;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  process.exitCode = await main();
}
