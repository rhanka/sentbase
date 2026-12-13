// Guard the pgwire dependency refresh (BR01-EX1).
//
// Lot 1 gives the opendb-node package five new edges in Cargo.lock: base64
// 0.22.1, ring, rustls-pki-types, subtle and tokio-rustls. Every one of them is
// already locked, so the refresh must touch nothing but that package entry.
// This guard rebuilds the expected lockfile from LOCK_BASE with exactly those
// five edges and compares the whole file, so an unrelated resolution, a version
// bump or a checksum change fails the gate instead of slipping into the branch.
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';

const LOCK = 'Cargo.lock';
const NODE_PACKAGE = 'opendb-node';
// The dependency line cargo writes for each edge, with the package entry the
// lockfile must already carry. base64 is the only crate locked twice, so it is
// the only line cargo disambiguates with the version.
const EDGES = [
  { line: 'base64 0.22.1', name: 'base64', version: '0.22.1' },
  { line: 'ring', name: 'ring', version: '0.17.14' },
  { line: 'rustls-pki-types', name: 'rustls-pki-types', version: '1.14.1' },
  { line: 'subtle', name: 'subtle', version: '2.6.1' },
  { line: 'tokio-rustls', name: 'tokio-rustls', version: '0.26.4' },
];

const base = process.env.LOCK_BASE ?? 'HEAD';
const fail = (message) => {
  console.error(`pgwire-lock: ${message}`);
  process.exit(1);
};

const readBase = () => {
  try {
    return execFileSync('git', ['show', `${base}:${LOCK}`], { encoding: 'utf8' });
  } catch (error) {
    return fail(`cannot read ${LOCK} at ${base}: ${error.message.split('\n')[0]}`);
  }
};

// The lockfile is a header followed by `[[package]]` blocks separated by one
// blank line; splitting and re-joining preserves every byte of the untouched
// blocks.
const split = (text) => text.split('\n\n');

const packageName = (block) => /^name = "([^"]+)"$/m.exec(block)?.[1];

const dependencyLines = (block) => {
  const match = /^dependencies = \[\n([\s\S]*?)^\]$/m.exec(block);
  if (!match) fail(`the ${NODE_PACKAGE} entry has no dependency list`);
  return match[1]
    .split('\n')
    .filter((line) => line.length > 0)
    .map((line) => /^ "(.*)",$/.exec(line)?.[1] ?? fail(`unexpected dependency line ${line.trim()}`));
};

const addEdge = (block, edge) => {
  const deps = dependencyLines(block);
  if (deps.includes(edge.line)) return block;
  const list = [...deps, edge.line].sort().map((dep) => ` "${dep}",\n`).join('');
  return block.replace(/^dependencies = \[\n[\s\S]*?^\]$/m, `dependencies = [\n${list}]`);
};

const baseBlocks = split(readBase());
const nodeIndex = baseBlocks.findIndex((block) => packageName(block) === NODE_PACKAGE);
if (nodeIndex === -1) fail(`${LOCK} at ${base} has no ${NODE_PACKAGE} entry`);
const expectedBlocks = baseBlocks.map((block, index) =>
  index === nodeIndex ? EDGES.reduce((current, edge) => addEdge(current, edge), block) : block,
);

const actual = readFileSync(LOCK, 'utf8');
const expected = expectedBlocks.join('\n\n');
if (actual === expected) {
  for (const { name, version } of EDGES) {
    const locked = new RegExp(`^name = "${name}"\\nversion = "${version}"$`, 'm');
    if (!locked.test(actual)) fail(`${name} ${version} is not locked in ${LOCK}`);
  }
  console.log(`pgwire-lock: ${LOCK} carries exactly the five pgwire edges over ${base}`);
  process.exit(0);
}

const expectedLines = expected.split('\n');
const actualLines = actual.split('\n');
const index = expectedLines.findIndex((line, position) => line !== actualLines[position]);
console.error(`pgwire-lock: ${LOCK} differs from ${base} beyond the five pgwire edges`);
console.error(`  ${actualLines.length} lines, expected ${expectedLines.length}`);
console.error(`  first difference at line ${index + 1}`);
console.error(`    expected: ${JSON.stringify(expectedLines[index] ?? '<end of file>')}`);
console.error(`    found:    ${JSON.stringify(actualLines[index] ?? '<end of file>')}`);
process.exit(1);
