import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createReceipt, verifyReceipt } from './image-receipt.mjs';

const sha = 'a'.repeat(40);
const imageId = `sha256:${'b'.repeat(64)}`;
const imageDigest = `sha256:${'c'.repeat(64)}`;
const context = { repo: 'example/sentbase', sha, sourceSha: sha, workflow: 'CI', runId: '123', attempt: '1' };
const metadata = { 'containerimage.digest': imageDigest, 'containerimage.config.digest': imageId };
const jobs = ['attribution', 'no-python', 'lint', 'test', 'ts'];
const checks = () => Object.fromEntries(jobs.map(job => [job, { result: 'success', outputs: { sha } }]));
const integration = { result: 'success', sourceSha: sha, imageDigest, imageId,
  checks: ['sql-write-read', 'restart-recovery'] };
const utcDay = (value) => Math.floor(Date.parse(`${value}T00:00:00Z`) / 86_400_000);
const status = (overrides = {}) => ({
  sourceSha: sha,
  policySha256: 'e'.repeat(64),
  verdictsSha256: 'f'.repeat(64),
  ourImage: { verdict: 'conforming', earliestExpiry: null },
  gate: 'pass',
  ...overrides,
});
const today = utcDay('2026-12-07');
const inputs = () => [context, checks(), metadata, imageId, integration, status(), today];
// Replaces the admission element of the input vector.
const withStatus = (value, day = today) => [...inputs().slice(0, 5), value, day];
const receipt = () => createReceipt(...inputs());

test('should bind a receipt to the built image and successful jobs for one SHA', () => {
  const result = receipt();
  assert.equal(result.imageDigest, imageDigest);
  assert.deepEqual(result.testedJobs, jobs.map(job => ({ job, sha })));
  assert.deepEqual(verifyReceipt(JSON.parse(JSON.stringify(result)), ...inputs()), result);
});

test('should accept the manifest image ID returned by Docker containerd stores', () => {
  const result = createReceipt(context, checks(), { "containerimage.digest": imageDigest }, imageDigest,
    { ...integration, imageId: imageDigest }, status(), today);
  assert.equal(result.imageId, imageDigest);
});

test('should reject missing, failed, skipped, cancelled and stale checks', () => {
  for (const job of jobs) {
    for (const result of ['failure', 'skipped', 'cancelled', undefined]) {
      const needs = checks();
      needs[job] = { result, outputs: { sha } };
      assert.throws(() => createReceipt(context, needs, metadata, imageId, integration, status(), today), /Required job/);
    }
    const needs = checks();
    delete needs[job];
    assert.throws(() => createReceipt(context, needs, metadata, imageId, integration, status(), today), /Required job/);
    needs[job] = { result: 'success', outputs: { sha: 'd'.repeat(40) } };
    assert.throws(() => createReceipt(context, needs, metadata, imageId, integration, status(), today), /Required job/);
  }
});

test('should reject missing identity, checkout mismatch and image substitution', () => {
  for (const key of Object.keys(context)) {
    assert.throws(() => createReceipt({ ...context, [key]: "" }, checks(), metadata, imageId, integration, status(), today), /identity/);
  }
  assert.throws(() => createReceipt({ ...context, sourceSha: 'd'.repeat(40) }, checks(), metadata, imageId, integration, status(), today), /identity/);
  assert.throws(() => createReceipt(context, checks(), {}, imageId, integration, status(), today), /digest/);
  assert.throws(() => createReceipt(context, checks(), metadata, `sha256:${'d'.repeat(64)}`, integration, status(), today), /digest/);
});

test('should reject receipt reuse across runs, attempts, source commits and images', () => {
  for (const key of ['repo', 'sourceSha', 'workflow', 'runId', 'attempt', 'imageDigest', 'imageId', 'testedJobs']) {
    assert.throws(() => verifyReceipt({ ...receipt(), [key]: 'stale' }, ...inputs()), /does not match/);
  }
});

test('should accept reordered JSON keys while validating all expected evidence', () => {
  const result = receipt();
  const reordered = Object.fromEntries(Object.entries(result).reverse());
  reordered.imageIntegration = Object.fromEntries(Object.entries(integration).reverse());
  assert.deepEqual(verifyReceipt(reordered, ...inputs()), result);
  assert.throws(() => verifyReceipt(result, { ...context, sha: 'invalid' }, checks(), metadata, imageId, integration), /identity/);
});

test('should reject absent failed stale substituted or incomplete image integration', () => {
  for (const evidence of [undefined, { ...integration, result: 'failure' },
    { ...integration, sourceSha: 'd'.repeat(40) }, { ...integration, imageId: imageDigest },
    { ...integration, imageDigest: imageId }, { ...integration, checks: ['sql-write-read'] }]) {
    assert.throws(() => createReceipt(context, checks(), metadata, imageId, evidence, status(), today), /Image integration/);
  }
});

// The admission gate of design lot 0.2 §5.4 is a fifth input: `tmp/ci/admission-status.json`.

test('should refuse a missing admission status', () => {
  assert.throws(() => createReceipt(...withStatus(undefined)), /admission/i);
});

test('should refuse a failed admission gate', () => {
  assert.throws(() => createReceipt(...withStatus(status({ gate: 'fail' }))), /admission/i);
});

test('should refuse an admission status for another source SHA', () => {
  assert.throws(() => createReceipt(...withStatus(status({ sourceSha: 'd'.repeat(40) }))), /admission/i);
});

test('should refuse a blocked or unknown image verdict', () => {
  for (const verdict of ['blocked', 'unknown', undefined]) {
    assert.throws(
      () => createReceipt(...withStatus(status({ ourImage: { verdict, earliestExpiry: null } }))),
      /admission/i,
    );
  }
});

test('should refuse an exception that has no expiry or expires today or earlier', () => {
  const none = status({ ourImage: { verdict: 'exception-received', earliestExpiry: null } });
  assert.throws(() => createReceipt(...withStatus(none)), /admission/i);
  for (const expiry of ['2026-12-07', '2026-12-06']) {
    const expired = status({ ourImage: { verdict: 'exception-received', earliestExpiry: expiry } });
    assert.throws(() => createReceipt(...withStatus(expired)), /expir/i);
  }
  const tomorrow = status({ ourImage: { verdict: 'exception-received', earliestExpiry: '2026-12-08' } });
  assert.doesNotThrow(() => createReceipt(...withStatus(tomorrow)));
});

test('should record the admission block and bump the schema', () => {
  const result = createReceipt(...withStatus(status()));
  assert.equal(result.schema, 3);
  assert.deepEqual(result.admission, {
    policySha256: 'e'.repeat(64),
    verdictsSha256: 'f'.repeat(64),
    status: 'conforming',
    earliestExpiry: null,
  });
  assert.deepEqual(verifyReceipt(JSON.parse(JSON.stringify(result)), ...withStatus(status())), result);
  assert.throws(
    () => verifyReceipt(result, ...withStatus(status({ policySha256: 'a'.repeat(64) }))),
    /does not match/,
  );
});
