// Build inputs of the recovery runner image (BR19-EX2, lot 11), read from the one source of truth.
//
// `Dockerfile.recovery-runner` cannot read `tools/admission/binaries.json` itself, and passing the digests by
// hand — or as free build arguments — would let the image and the register drift apart silently: a caller
// could build the image with digests nobody validated. A cross review (round 1, P0) therefore asked the build
// to *derive* from the register. `make runner-image` copies the validated register into the build context,
// the Dockerfile verifies every download against it, the runtime stage generates the baked manifest from its
// copy of it during the build, and only files a `sha256sum -c` of the download stage approved are copied.
// This tool is that derivation, and it also
// refuses a Dockerfile whose own instructions no longer name the registered URLs.

import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { gunzipSync } from "node:zlib";
import { HEX64, ROOT } from "./common.js";
import { readBinaryRegistry, type BinaryEntry } from "./pins.js";

/** The binaries the runner image bakes, as the register names them. */
const RUNNER_BINARIES = ["s5cmd", "kubectl"] as const;

/**
 * Where the image installs those binaries: `/usr/local/bin`, where the rest of the image already resolves
 * executables, so the runner finds them on `PATH` as well as through its binding.
 */
const RUNNER_IMAGE_INSTALL_DIR = "/usr/local/bin";

/** The release URL of a register entry, and the filename its last path segment gives it. */
function artifactOf(entry: BinaryEntry): { url: string; name: string } {
  let name: string;
  try {
    name = decodeURIComponent(new URL(entry.url).pathname.split("/").filter(Boolean).at(-1) ?? "");
  } catch {
    throw new RunnerImageInputsError(`${entry.id}: ${entry.url} is not a URL`);
  }
  if (name === "") throw new RunnerImageInputsError(`${entry.id}: ${entry.url} names no artefact`);
  return { url: entry.url, name };
}

export class RunnerImageInputsError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "RunnerImageInputsError";
  }
}

/**
 * The build arguments the Dockerfile reads. They carry no digest: the digests reach the build through the
 * register and the manifest it produced, so an argument cannot override them. What is left is what a build
 * needs and the register does not hold — the platform the manifest is baked for, and the `ADD --checksum`
 * of each bare artefact, which is the URL-level pin Docker understands. The CA bundle travels from the
 * digest-pinned Node stage, so no snapshot argument exists any more.
 */
export function buildArgs(binaries: readonly BinaryEntry[], platform: string): string[] {
  const args = [`--build-arg=SENTBASE_RUNNER_PLATFORM=${platform}`];
  for (const entry of binaries) {
    const { name } = artifactOf(entry);
    // A bare artefact is its own executable, so its checksum pin is the registered digest. An archive is
    // unpacked, so the ADD pin covers the archive: the manifest covers the file inside it.
    const digest = !isArchiveName(name) ? entry.sha256 : entry.executableSha256;
    args.push(`--build-arg=${entry.id.toUpperCase()}_CHECKSUM=${digest}`);
  }
  return args;
}

function isArchiveName(name: string): boolean {
  return /\.(?:tar|tar\.gz|tgz|tar\.xz|txz|tar\.bz2|zip|gz|xz|bz2)$/i.test(name.split(/[?#]/)[0] ?? name);
}

/**
 * The manifest the image bakes: the platform, then `s5cmd` and `kubectl` with the digest of the file the runner
 * executes and the path the image installs it at. It is the same document `readBakedManifest` reads, written
 * here once so the image holds one shape and no second writer can disagree about the format.
 */
export function manifestDocument(root = ROOT, platform = readBinaryRegistry(root).platform): RunnerImageDocument {
  const registry = readValidatedRegistry(root);
  const binaries = runnerBinaries(registry.binaries);
  if (registry.platform !== platform) {
    throw new RunnerImageInputsError(
      `the binary registry pins ${registry.platform} URLs, and the runner image is built for ${platform}`,
    );
  }
  const entries: RunnerImageDocument["binaries"] = {};
  for (const entry of [...binaries].sort((left, right) => (left.id < right.id ? -1 : left.id > right.id ? 1 : 0))) {
    entries[entry.id] = { sha256: entry.executableSha256, path: `${RUNNER_IMAGE_INSTALL_DIR}/${entry.id}` };
  }
  return { platform: registry.platform, binaries: entries };
}

/** The baked manifest as the file the image ships: two-space indent, trailing newline, stable order. */
export function manifestText(root = ROOT): string {
  return `${JSON.stringify(manifestDocument(root), null, 2)}\n`;
}

/** The platform and path shape of the manifest, as the runner's `readBakedManifest` reads them. */
export interface RunnerImageDocument {
  platform: string;
  binaries: Record<string, { sha256: string; path: string }>;
}

/**
 * The Dockerfile must carry, as real instructions, one `ADD` of each registered release URL — the artifact
 * the pin belongs to, at the version and for the platform the register names. A comment or a `RUN` line that
 * merely mentions the URL downloads nothing and is refused (cross review round 1, P1: the old check was
 * `text.includes(url)`). An `ADD` of a bare artefact also has to pin the digest inline, because that is the
 * only place such a download is verified.
 */
export function dockerfileProblems(text: string, binaries: readonly BinaryEntry[]): string[] {
  const adds = dockerfileAdds(text);
  const problems: string[] = [];
  // `buildArgs` always passes the platform the manifest is baked for; a Dockerfile that never declares it
  // with `ARG` silently ignores the value, and the baked platform would go unchecked (review round 3, P2).
  if (!/^ARG\s+SENTBASE_RUNNER_PLATFORM(?:\s|=|$)/m.test(text)) {
    problems.push(
      "Dockerfile.recovery-runner: SENTBASE_RUNNER_PLATFORM is passed with --build-arg but never declared with ARG, so the build ignores it and the baked platform is unchecked",
    );
  }
  for (const entry of binaries) {
    const { url, name } = artifactOf(entry);
    let matching = adds.filter((add) => add.urls.includes(url));
    if (matching.length === 0) {
      // A `RUN` line (or a heredoc) may mention the URL, and a `grep` over the file would call that a
      // download: only an `ADD` downloads anything, so that is where the URL has to be an operand.
      const mentioned = /(?:^|[^A-Za-z])RUN\s[^\n]*/.test(text) && text.includes(url);
      problems.push(
        mentioned
          ? `Dockerfile.recovery-runner: ${entry.id} ${entry.version}: ${url} appears in a RUN line, and only an ADD line downloads it`
          : `Dockerfile.recovery-runner: no ADD line downloads ${entry.id} ${entry.version} from ${url}`,
      );
      continue;
    }
    if (!isArchiveName(name) && !matching.some((add) => add.checksum === `sha256:${entry.sha256}`)) {
      problems.push(
        `Dockerfile.recovery-runner: the ADD of ${url} carries no --checksum=sha256:${entry.sha256}, and a bare artefact is verified by that pin alone`,
      );
    }
  }
  return problems;
}

interface DockerfileAdd {
  urls: string[];
  checksum: string | null;
}

/**
 * The `ADD` instructions of a Dockerfile, with logical line continuations joined. Only a real instruction
 * counts: comments are skipped, and a heredoc or a quoted mention stays part of the instruction it belongs to.
 */
function dockerfileAdds(text: string): DockerfileAdd[] {
  const logical: string[] = [];
  let current = "";
  for (const raw of text.split(/\r?\n/)) {
    const line = raw.replace(/\s+$/, "");
    if (line.trimStart().startsWith("#")) {
      if (current === "") continue;
      // A comment inside a continued instruction ends the continuation: the instruction is what precedes it.
      logical.push(current);
      current = "";
      continue;
    }
    if (line === "") {
      if (current !== "") {
        logical.push(current);
        current = "";
      }
      continue;
    }
    const continued = line.endsWith("\\");
    current = `${current} ${continued ? line.slice(0, -1) : line}`.trim();
    if (!continued) {
      logical.push(current);
      current = "";
    }
  }
  if (current !== "") logical.push(current);

  const adds: DockerfileAdd[] = [];
  for (const line of logical) {
    const words = line.split(/\s+/).filter(Boolean);
    if ((words[0] ?? "").toUpperCase() !== "ADD") continue;
    const flags = words.slice(1).filter((word) => word.startsWith("--"));
    const operands = words.slice(1).filter((word) => !word.startsWith("--"));
    const checksum = flags.find((flag) => flag.startsWith("--checksum="))?.slice("--checksum=".length) ?? null;
    adds.push({ urls: operands.filter((operand) => /^https?:\/\//.test(operand)), checksum });
  }
  return adds;
}

function readValidatedRegistry(root: string): { platform: string; binaries: BinaryEntry[] } {
  const registry = readBinaryRegistry(root);
  if (registry.problems.length > 0) {
    throw new RunnerImageInputsError(`the binary registry is invalid: ${registry.problems.join(",")}`);
  }
  return { platform: registry.platform, binaries: registry.binaries };
}

/**
 * The two entries the image bakes, each of which must be a `release` one: a `lab-only` binary never reaches a
 * published image, and a missing entry would bake an image the runner cannot bind.
 */
function runnerBinaries(binaries: readonly BinaryEntry[]): BinaryEntry[] {
  return RUNNER_BINARIES.map((id) => {
    const entry = binaries.find((candidate) => candidate.id === id);
    if (entry === undefined) throw new RunnerImageInputsError(`the binary registry does not pin ${id}`);
    if (entry.scope !== "release") {
      throw new RunnerImageInputsError(`the binary registry pins ${id} as ${entry.scope}, and the runner image ships it`);
    }
    return entry;
  });
}

export interface RunnerImageInputs {
  binaries: BinaryEntry[];
  platform: string;
  buildArgs: string[];
  problems: string[];
}

/** Every build input of the runner image, or the problems that refuse the build. */
export function runnerImageInputs(root = ROOT): RunnerImageInputs {
  const registry = readValidatedRegistry(root);
  const binaries = runnerBinaries(registry.binaries);
  const text = readFileSync(join(root, "Dockerfile.recovery-runner"), "utf8");
  return {
    binaries,
    platform: registry.platform,
    buildArgs: buildArgs(binaries, registry.platform),
    problems: dockerfileProblems(text, binaries),
  };
}

/**
 * The SHA-256 of one regular member of a gzipped tar archive — the file the runner executes, derived from the
 * artefact the register already pins. A cross review (round 1, P1) pointed out that assuming the publisher
 * also publishes the extracted file's digest is unsupported; deriving it from the verified archive is what
 * makes the executable digest checkable at all, and it is what a pin refresher runs.
 *
 * Strict: a non-gzip buffer, a truncated archive and a member that is not a regular file are refused, so a
 * derived digest is always the digest of bytes a `tar -x` of that same archive would produce.
 */
export function executableDigestOfArchive(archive: Buffer, member: string): string {
  let tar: Buffer;
  try {
    tar = gunzipSync(archive);
  } catch (error) {
    throw new RunnerImageInputsError(`archive is not gzip: ${(error as Error).message}`);
  }
  const name = member.replace(/^\.\//, "");
  let offset = 0;
  let longName: string | null = null;
  while (offset + 512 <= tar.length) {
    const header = tar.subarray(offset, offset + 512);
    if (header.every((byte) => byte === 0)) break;
    const raw = header.subarray(0, 100).toString("utf8").replace(/\0.*$/, "");
    const sizeField = header.subarray(124, 136).toString("utf8").replace(/\0.*$/, "").trim();
    const size = sizeField === "" ? 0 : Number.parseInt(sizeField, 8);
    if (!Number.isFinite(size) || size < 0) throw new RunnerImageInputsError(`archive header for ${raw} is malformed`);
    const type = String.fromCharCode(header[156] ?? 0);
    const contents = tar.subarray(offset + 512, offset + 512 + size);
    if (contents.length !== size) throw new RunnerImageInputsError(`archive is truncated at ${raw}`);
    const entry = longName ?? raw;
    longName = null;
    offset += 512 + Math.ceil(size / 512) * 512;
    if (type === "L") {
      longName = contents.toString("utf8").replace(/\0.*$/, "");
      continue;
    }
    if (entry.replace(/^\.\//, "") !== name) continue;
    if (type !== "0" && type !== "\0") {
      throw new RunnerImageInputsError(`archive: ${name} is not a regular file (type ${JSON.stringify(type)})`);
    }
    return createHash("sha256").update(contents).digest("hex");
  }
  throw new RunnerImageInputsError(`archive holds no member ${name}`);
}

function main(): number {
  const [mode] = process.argv.slice(2);
  const root = process.env.ADMISSION_WORK || undefined;
  let inputs: RunnerImageInputs;
  try {
    inputs = runnerImageInputs(root);
  } catch (error) {
    process.stderr.write(`runner-image: ${(error as Error).message}\n`);
    return 1;
  }
  const report = (): boolean => {
    for (const problem of inputs.problems) process.stderr.write(`runner-image: ${problem}\n`);
    return inputs.problems.length === 0;
  };
  if (mode === "--build-args" || mode === "--build-arg") {
    if (!report()) return 1;
    // `docker build` takes one `--build-arg` per line; both forms carry the same problems.
    process.stdout.write(`${inputs.buildArgs.join(mode === "--build-args" ? " " : "\n")}\n`);
    return 0;
  }
  if (mode === "--manifest" || mode === "--digests") {
    // The manifest the image bakes, byte for byte. `--digests` is the name the earlier Make target used;
    // it prints the same document, so an operator's script keeps working.
    if (!report()) return 1;
    try {
      process.stdout.write(manifestText(root));
      return 0;
    } catch (error) {
      process.stderr.write(`runner-image: ${(error as Error).message}\n`);
      return 1;
    }
  }
  process.stderr.write("usage: runner-image-inputs.ts --build-args | --build-arg | --manifest | --digests\n");
  return 3;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  process.exitCode = main();
}
