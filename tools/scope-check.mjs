import { readFileSync } from 'node:fs';
import { execFileSync } from 'node:child_process';
import { pathToFileURL } from 'node:url';
import { resolve } from 'node:path';

// Tooling is installed at an exact version by Make, separately from product dependencies.
const harnessPath = process.env.HARNESS_MODULE ??
  'tmp/toolchain/harness/node_modules/@sentropic/harness/dist/index.js';
const { parseBranchMd, checkScope } = await import(pathToFileURL(resolve(harnessPath)).href);
const git = (...args) => execFileSync('git', args, { encoding: 'utf8' });
const branch = git('branch', '--show-current').trim();
if (!branch && !process.env.CI) throw Error('Detached HEAD is only supported in CI');
const range = process.env.SCOPE_RANGE ?? 'main...HEAD';
const files = [...new Set([
  git('diff', '--name-only', '-z', range, '--'),
  git('diff', '--cached', '--name-only', '-z', '--'),
  git('diff', '--name-only', '-z', '--'),
  git('ls-files', '--others', '--exclude-standard', '-z'),
].flatMap(output => output.split('\0').filter(Boolean)))];
// The harness removes BRANCH.md in the last commit before merge. In that case the scope is the last version
// declared in this range; a branch that never declared one, or whose deleting commit changes anything else,
// still fails.
function lastDeclaredScope() {
  const match = /^(.*?)(\.{2,3})(.*)$/.exec(range);
  if (!match) throw Error(`BRANCH.md missing and SCOPE_RANGE is not a range: ${range}`);
  const head = match[3] || 'HEAD';
  const base = match[2] === '...' ? git('merge-base', match[1] || 'HEAD', head).trim() : match[1];
  const deleted = git('log', '--full-history', '--format=%H', '--diff-filter=D', '-1', `${base}..${head}`, '--', 'BRANCH.md').trim();
  if (!deleted) throw Error('BRANCH.md missing: this branch declares no scope');
  const changed = git('show', '--name-only', '--format=', deleted).split('\n').filter(Boolean);
  if (changed.length !== 1 || changed[0] !== 'BRANCH.md') {
    throw Error(`Commit ${deleted.slice(0, 7)} removes BRANCH.md together with other paths`);
  }
  console.log(`scope-check: BRANCH.md removed in ${deleted.slice(0, 7)}; using its last declared version`);
  return git('show', `${deleted}^:BRANCH.md`);
}
let text;
try {
  text = readFileSync('BRANCH.md', 'utf8');
} catch (error) {
  if (error.code !== 'ENOENT') throw error;
  // A push to the default branch after a merge diffs main against itself: no changed path and no BRANCH.md.
  // There is nothing to scope, so the check passes. Any changed path without a declared scope still fails.
  if (files.length === 0) {
    console.log(`scope-check: no changed path in ${range}; nothing to check`);
    process.exit(0);
  }
  text = lastDeclaredScope();
}
const parsed = parseBranchMd(text);
if (!parsed.allowedPaths.length || !parsed.forbiddenPaths.length) throw Error('Incomplete BRANCH.md scope');
const profile = JSON.parse(readFileSync('harness.profile.json', 'utf8'));
profile.exceptionIdPattern = new RegExp(profile.exceptionIdPattern);
// The harness API accepts the project profile directly; no built-in-profile substitution.
const result = checkScope({
  stagedFiles: files, profile,
  boundary: { allowed: parsed.allowedPaths, forbidden: parsed.forbiddenPaths, conditional: parsed.conditionalPaths },
  declaredExceptions: parsed.exceptions,
});
for (const violation of result.violations) console.error(`${violation.code}: ${violation.message}`);
if (!result.pass) process.exit(1);
console.log(`scope-check: OK (${files.length} paths; ${range} plus staged, unstaged and untracked)`);
