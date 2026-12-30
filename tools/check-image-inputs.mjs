// Gate for the image inputs: the runtime base, the toolchain base, the Wolfi packages installed on
// it, and the agreement between those packages and the repo's rust-toolchain.toml. Every input is a
// digest or an exact version, so no build of this repo resolves a tag or a package live.
import { readFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';

const PINNED = /@sha256:[a-f0-9]{64}$/;

/** The runtime base of `Dockerfile.alpine` is digest-pinned and carries no live APK resolution. */
function checkRuntime(dockerfile) {
  const bases = dockerfile.match(/^FROM .+$/gm) ?? [];
  if (bases.length !== 3 ||
      !PINNED.test(bases[0].replace(/ AS runtime$/, '')) ||
      !PINNED.test(bases[1].replace(/ AS staging$/, '')) ||
      bases[2] !== 'FROM runtime' ||
      !bases[0].endsWith(' AS runtime') || !bases[1].endsWith(' AS staging')) {
    throw Error('Every runtime base must be pinned by digest');
  }
  const bundleCheck = /echo '[a-f0-9]{64}  \/base\/etc\/ssl\/certs\/ca-certificates\.crt' \| sha256sum -c -;/;
  if (/\bapk\s+add\b/.test(dockerfile) || !bundleCheck.test(dockerfile)) {
    throw Error('Verify the certificate bundle by SHA-256 from the pinned base; no live APK resolution');
  }
}

/**
 * Every stage the build reads must be digest-pinned — `nodedev` included: it is the toolchain base
 * now, so a retag there would put an unpinned image under the whole toolchain and CI.
 */
function checkStages(pins, stages) {
  for (const image of stages) {
    if (!new RegExp(`^FROM .+@sha256:[a-f0-9]{64} AS ${image}$`, 'm').test(pins)) {
      throw Error(`${image} toolchain must be pinned by digest`);
    }
  }
}

/**
 * The Wolfi packages of `TOOLCHAIN_APK` carry exact versions (`name=x.y.z-rN`). Wolfi is rolling and
 * prunes old builds, so an unpinned package would silently resolve to another version on the next
 * rebuild; an exact one fails loudly instead, which is the bump signal.
 */
function checkPackages(makefile) {
  const list = /^TOOLCHAIN_APK :=\s*(\S.*)$/m.exec(makefile)?.[1];
  if (!list) throw Error('Makefile: TOOLCHAIN_APK is missing');
  const packages = list.trim().split(/\s+/);
  for (const pkg of packages) {
    if (!/^[a-z0-9][a-z0-9.+-]*=\d[^\s=]*$/.test(pkg)) {
      throw Error(`Wolfi package is not pinned to an exact version: ${pkg}`);
    }
  }
  return packages;
}

const RUST_PACKAGE = /^rust-(\d+\.\d+)=(\d+\.\d+\.\d+)-r\d+$/;
const RUST_COMPONENTS = ['clippy', 'rustfmt'];

/**
 * The image installs rustc, cargo, clippy and rustfmt from one Wolfi package and has no rustup, so
 * a build never reads rust-toolchain.toml: the pin is the source of truth. This keeps the file and
 * the package in agreement — a channel or component edit now fails here instead of doing nothing —
 * without needing the network. Whether the pinned series is the current `stable` one can only be
 * checked against the Wolfi index, at bump time (docs/notes/toolchain-image-2026-12-14.md,
 * "Pinned inputs, the rolling Wolfi repository, and how to bump").
 */
function checkToolchainAgreement(packages, toml) {
  const rust = packages.map((pkg) => RUST_PACKAGE.exec(pkg)).filter(Boolean);
  if (rust.length !== 1) {
    throw Error(`the toolchain image needs exactly one versioned rust-<major>.<minor> package, found ${rust.length}`);
  }
  const [, series, version] = rust[0];
  const versionSeries = version.split('.').slice(0, 2).join('.');
  if (series !== versionSeries) throw Error(`rust package rust-${series} does not match its version ${version}`);
  const channel = /^channel\s*=\s*"([^"]+)"$/m.exec(toml)?.[1];
  if (!channel) throw Error('rust-toolchain.toml: no channel');
  if (channel !== 'stable' && channel !== series) {
    throw Error(`rust-toolchain.toml channel ${channel} does not match the image's rust-${series}`);
  }
  const requested = [...(/^components\s*=\s*\[([^\]]*)\]/m.exec(toml)?.[1] ?? '').matchAll(/"([^"]+)"/g)].map((m) => m[1]);
  for (const component of requested) {
    if (!RUST_COMPONENTS.includes(component)) {
      throw Error(`rust-toolchain.toml asks for ${component}, which the rust-${series} package does not provide`);
    }
  }
  for (const component of RUST_COMPONENTS) {
    if (!requested.includes(component)) {
      throw Error(`rust-toolchain.toml must keep ${component}: the image's rust package provides it`);
    }
  }
}

/**
 * Reads the four inputs as text and throws on the first violation. Exported so the gate has a test
 * (`tools/check-image-inputs.test.mjs`) that mutates one input at a time instead of the repository.
 */
export function checkImageInputs({ dockerfile, pins, makefile, toml }) {
  checkRuntime(dockerfile);
  checkStages(pins, ['nodedev', 'rust', 'node', 'musl', 'actionlint']);
  const packages = checkPackages(makefile);
  checkToolchainAgreement(packages, toml);
  return 'image-inputs: runtime and toolchain digests pinned; Wolfi packages exact and agreeing with rust-toolchain.toml';
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  console.log(checkImageInputs({
    dockerfile: readFileSync('Dockerfile.alpine', 'utf8'),
    pins: readFileSync('tools/Dockerfile.pins', 'utf8'),
    makefile: readFileSync('Makefile', 'utf8'),
    toml: readFileSync('rust-toolchain.toml', 'utf8'),
  }));
}
