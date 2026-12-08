import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createReceipt, verifyReceipt } from './image-receipt.mjs';

const sha = 'a'.repeat(40);
const imageId = `sha256:${'b'.repeat(64)}`;
const imageDigest = `sha256:${'c'.repeat(64)}`;
const policySha256 = `sha256:${'e'.repeat(64)}`;
const verdictsSha256 = `sha256:${'f'.repeat(64)}`;
const context = { repo: 'example/sentbase', sha, sourceSha: sha, workflow: 'CI', runId: '123', attempt: '1' };
const metadata = { 'containerimage.digest': imageDigest, 'containerimage.config.digest': imageId };
const jobs = ['attribution', 'no-python', 'lint', 'test', 'ts'];
const checks = () => Object.fromEntries(jobs.map(job => [job, { result: 'success', outputs: { sha } }]));
const integration = { result: 'success', sourceSha: sha, imageDigest, imageId,
  checks: ['sql-write-read', 'restart-recovery'] };
const admission = () => ({ sourceSha: sha, policySha256, verdictsSha256, gate: 'pass',
  ourImage: { verdict: 'exception-received', earliestExpiry: '2027-03-08' } });
const today = '2026-12-08';
const inputs = () => [context, checks(), metadata, imageId, integration, admission(), today];
const receipt = () => createReceipt(...inputs());

test('should bind a receipt to the built image, the jobs and the admission status for one SHA', () => {
  const result = receipt();
  assert.equal(result.schema, 3);
  assert.equal(result.imageDigest, imageDigest);
  assert.deepEqual(result.testedJobs, jobs.map(job => ({ job, sha })));
  assert.deepEqual(result.admission, {
    policySha256, verdictsSha256, status: 'pass', earliestExpiry: '2027-03-08' });
  assert.deepEqual(verifyReceipt(JSON.parse(JSON.stringify(result)), ...inputs()), result);
});

test('should accept the manifest image ID returned by Docker containerd stores', () => {
  const result = createReceipt(context, checks(), { 'containerimage.digest': imageDigest }, imageDigest,
    { ...integration, imageId: imageDigest }, admission(), today);
  assert.equal(result.imageId, imageDigest);
});

test('should reject a register that did not pass, a foreign status and an unadmitted image', () => {
  assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration,
    { ...admission(), gate: 'fail' }, today), /did not pass/);
  assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration,
    { ...admission(), sourceSha: 'd'.repeat(40) }, today), /another source/);
  for (const verdict of ['blocked', 'candidate', undefined]) {
    assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration,
      { ...admission(), ourImage: { verdict, earliestExpiry: null } }, today), /not admitted/);
  }
  for (const field of ['policySha256', 'verdictsSha256']) {
    assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration,
      { ...admission(), [field]: 'not-a-digest' }, today), /hashes/);
  }
  assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration,
    undefined, today), /did not pass/);
});

test('should reject an exception that lapsed before verification', () => {
  const lapsed = createReceipt(context, checks(), metadata, imageId, integration,
    { ...admission(), ourImage: { verdict: 'exception-received', earliestExpiry: '2027-03-08' } }, today);
  assert.throws(() => verifyReceipt(lapsed, context, checks(), metadata, imageId, integration,
    { ...admission(), ourImage: { verdict: 'exception-received', earliestExpiry: '2027-03-08' } },
    '2027-03-08'), /lapsed/);
  assert.throws(() => verifyReceipt(lapsed, context, checks(), metadata, imageId, integration,
    { ...admission(), ourImage: { verdict: 'exception-received', earliestExpiry: '2027-03-08' } },
    '2027-04-01'), /lapsed/);
  assert.deepEqual(verifyReceipt(lapsed, ...inputs()), lapsed);
});

test('should reject missing, failed, skipped, cancelled and stale checks', () => {
  for (const job of jobs) {
    for (const result of ['failure', 'skipped', 'cancelled', undefined]) {
      const needs = checks();
      needs[job] = { result, outputs: { sha } };
      assert.throws(() => createReceipt(context, needs, metadata, imageId), /Required job/);
    }
    const needs = checks();
    delete needs[job];
    assert.throws(() => createReceipt(context, needs, metadata, imageId), /Required job/);
    needs[job] = { result: 'success', outputs: { sha: 'd'.repeat(40) } };
    assert.throws(() => createReceipt(context, needs, metadata, imageId), /Required job/);
  }
});

test('should reject missing identity, checkout mismatch and image substitution', () => {
  for (const key of Object.keys(context)) {
    assert.throws(() => createReceipt({ ...context, [key]: '' }, checks(), metadata, imageId), /identity/);
  }
  assert.throws(() => createReceipt({ ...context, sourceSha: 'd'.repeat(40) }, checks(), metadata, imageId), /identity/);
  assert.throws(() => createReceipt(context, checks(), {}, imageId), /digest/);
  assert.throws(() => createReceipt(context, checks(), metadata, `sha256:${'d'.repeat(64)}`), /digest/);
});

test('should reject receipt reuse across runs, attempts, source commits, images and registers', () => {
  for (const key of ['repo', 'sourceSha', 'workflow', 'runId', 'attempt', 'imageDigest', 'imageId',
    'testedJobs', 'admission']) {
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
    assert.throws(() => createReceipt(context, checks(), metadata, imageId, evidence), /Image integration/);
  }
});
