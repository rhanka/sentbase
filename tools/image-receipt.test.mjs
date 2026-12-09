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
  ourImage: { verdict: 'exception-received', earliestExpiry: '2027-03-08' },
  exceptions: [{ id: 'EX-20261208-01', expires: '2027-03-08' }], earliestExpiry: '2027-03-08' });
const today = '2026-12-08';
const inputs = () => [context, checks(), metadata, imageId, integration, admission(), today];
const receipt = () => createReceipt(...inputs());

test('should bind a receipt to the built image, the jobs and the admission status for one SHA', () => {
  const result = receipt();
  assert.equal(result.schema, 3);
  assert.equal(result.imageDigest, imageDigest);
  assert.deepEqual(result.testedJobs, jobs.map(job => ({ job, sha })));
  assert.deepEqual(result.admission, {
    policySha256, verdictsSha256, status: 'pass', earliestExpiry: '2027-03-08',
    exceptions: [{ id: 'EX-20261208-01', expires: '2027-03-08' }] });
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
  for (const verdict of ['blocked', 'candidate']) {
    assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration,
      { ...admission(), ourImage: { verdict, earliestExpiry: null } }, today), /not admitted/);
  }
  // A missing verdict is an incomplete status, refused before any verdict rule reads it.
  assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration,
    { ...admission(), ourImage: { earliestExpiry: null } }, today), /incomplete/);
  for (const field of ['policySha256', 'verdictsSha256']) {
    assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration,
      { ...admission(), [field]: 'not-a-digest' }, today), /incomplete/);
    // A bare hex digest is refused too: the status must write `sha256:<hex>`, which is what the
    // admission status writer emits. A producer drifting back to bare hex breaks the receipt here.
    assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration,
      { ...admission(), [field]: 'e'.repeat(64) }, today), /incomplete/);
  }
  assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration,
    undefined, today), /incomplete/);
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

// A cross review found the receipt not fail-closed on expiry: `createReceipt` compared no date at
// all, an explicitly undefined verification day skipped the comparison through `expiry <= undefined`
// being false, and an `exception-received` verdict with a null expiry was admitted. The receipt now
// carries the earliest expiry across every exception the release relies on, and both creation and
// verification refuse on or after it.

const DAY = (date) => date;
test('should carry the earliest expiry across every exception the release relies on', () => {
  const result = createReceipt(context, checks(), metadata, imageId, integration, { ...admission(),
    exceptions: [{ id: 'EX-20261208-01', expires: '2027-03-08' }, { id: 'EX-20261208-02', expires: '2027-03-08' }],
    earliestExpiry: '2027-03-08' }, DAY('2027-03-07'));
  assert.equal(result.admission.earliestExpiry, '2027-03-08');
  assert.deepEqual(result.admission.exceptions, [
    { id: 'EX-20261208-01', expires: '2027-03-08' }, { id: 'EX-20261208-02', expires: '2027-03-08' }]);
});

test('should bind the receipt to the earliest expiry, not to our own image alone', () => {
  // Our image itself is covered until June, but a shipped dependency's exception lapses in March:
  // the receipt must carry March, so a later verification cannot outlive the dependency.
  const reliedOn = {
    ourImage: { verdict: 'exception-received', earliestExpiry: '2027-06-01' },
    exceptions: [{ id: 'EX-20261208-02', expires: '2027-03-08' }],
    earliestExpiry: '2027-03-08',
  };
  const result = createReceipt(context, checks(), metadata, imageId, integration,
    { ...admission(), ...reliedOn }, DAY('2026-12-08'));
  assert.equal(result.admission.earliestExpiry, '2027-03-08');
  assert.throws(() => verifyReceipt(result, context, checks(), metadata, imageId, integration,
    { ...admission(), ...reliedOn }, DAY('2027-03-08')), /lapsed/);
  assert.deepEqual(verifyReceipt(result, context, checks(), metadata, imageId, integration,
    { ...admission(), ...reliedOn }, DAY('2027-03-07')), result);
});

test('should refuse to create a receipt for a lapsed exception', () => {
  for (const day of ['2027-03-08', '2027-03-09', '2027-06-01']) {
    assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration,
      { ...admission(), ourImage: { verdict: 'exception-received', earliestExpiry: '2027-03-08' } },
      DAY(day)), /lapsed|verified/);
  }
  // The day before the expiry is still admitted.
  assert.ok(createReceipt(context, checks(), metadata, imageId, integration,
    { ...admission(), ourImage: { verdict: 'exception-received', earliestExpiry: '2027-03-08' } },
    DAY('2027-03-07')));
});

// A second cross review found this test time-dependent: it relied on the real clock being before
// 2027-03-08, so it would fail on or after the expiry. The clock is frozen around a fixed instant and
// both sides of the boundary are covered without depending on the day the suite runs.
const freezeClock = (iso) => {
  const RealDate = Date;
  const FrozenDate = function (...args) {
    return args.length === 0 ? new RealDate(iso) : new RealDate(...args);
  };
  FrozenDate.prototype = RealDate.prototype;
  FrozenDate.now = () => new RealDate(iso).getTime();
  FrozenDate.parse = RealDate.parse;
  FrozenDate.UTC = RealDate.UTC;
  globalThis.Date = FrozenDate;
  return () => { globalThis.Date = RealDate; };
};

test('should require a verification day and default it to the current UTC day', () => {
  const lapsed = { ...admission(), ourImage: { verdict: 'exception-received', earliestExpiry: '2027-03-08' } };
  // Frozen before the expiry: the default day is 2027-03-07, so a receipt created and verified now
  // is accepted on both paths.
  let restore = freezeClock('2027-03-07T12:00:00.000Z');
  try {
    const now = createReceipt(context, checks(), metadata, imageId, integration, lapsed);
    assert.doesNotThrow(() => verifyReceipt(now, context, checks(), metadata, imageId, integration, lapsed));
    // An explicitly undefined day is the same as no day: it must not silently bypass the comparison.
    const explicit = createReceipt(context, checks(), metadata, imageId, integration, lapsed, undefined);
    assert.deepEqual(explicit, now);
    // A malformed day is refused by both entry points.
    for (const bad of ['', 'soon', '2027-3-8']) {
      assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration, lapsed, bad),
        /UTC day/);
      assert.throws(() => verifyReceipt(now, context, checks(), metadata, imageId, integration, lapsed, bad),
        /UTC day/);
    }
  } finally {
    restore();
  }
  // Frozen on the expiry day itself: the same status, with no explicit day, is now refused.
  restore = freezeClock('2027-03-08T00:00:00.000Z');
  try {
    assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration, lapsed), /lapsed/);
    const earlier = createReceipt(context, checks(), metadata, imageId, integration, lapsed, '2027-03-07');
    assert.throws(() => verifyReceipt(earlier, context, checks(), metadata, imageId, integration, lapsed), /lapsed/);
  } finally {
    restore();
  }
});

// Review P2: a caller that supplies no day used to have the create step default it and then the
// verify step read the clock a second time, so a verification straddling midnight compared the stored
// expiry against a day the create step never saw. The day is now resolved once, for both steps.
test('should verify a defaulted day against the same day the receipt was created with', () => {
  // Created on 2027-03-07 with an expiry of 2027-03-08: accepted.
  const create = freezeClock('2027-03-07T23:59:59.000Z');
  let now;
  try {
    now = createReceipt(context, checks(), metadata, imageId, integration,
      { ...admission(), ourImage: { verdict: 'exception-received', earliestExpiry: '2027-03-08' } });
  } finally {
    create();
  }
  // Verified a moment later, past midnight: still the same day from the caller's point of view only
  // if the caller injects it, so the clock read is the single day both steps share.
  const verifyLater = freezeClock('2027-03-08T00:00:01.000Z');
  try {
    assert.throws(() => verifyReceipt(now, context, checks(), metadata, imageId, integration,
      { ...admission(), ourImage: { verdict: 'exception-received', earliestExpiry: '2027-03-08' } }), /lapsed/);
  } finally {
    verifyLater();
  }
});

test('should refuse an exception-received verdict with no expiry, malformed or otherwise', () => {
  for (const expiry of [null, undefined, '', '2027-03-08T00:00:00Z', 'next-year']) {
    assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration,
      { ...admission(), ourImage: { verdict: 'exception-received', earliestExpiry: expiry } },
      DAY('2026-12-08')), /expiry/);
  }
  // A conforming image needs no expiry at all.
  assert.ok(createReceipt(context, checks(), metadata, imageId, integration,
    { ...admission(), ourImage: { verdict: 'conforming', earliestExpiry: null } }, DAY('2026-12-08')));
});

test('should refuse a status that understates the earliest expiry of its exceptions', () => {
  // The status names two exceptions but reports a later expiry: the receipt refuses the mismatch.
  assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration, { ...admission(),
    exceptions: [{ id: 'EX-20261208-02', expires: '2027-03-08' }],
    earliestExpiry: '2027-06-01' }, DAY('2026-12-08')), /inconsistent/);
});

test('should refuse a status whose exception list has no headline expiry', () => {
  // The headline is the only place the status states what a reader can rely on: a non-empty list with
  // no headline leaves the receipt to derive an expiry the status never published, so it is refused —
  // an absent headline is an incomplete status, a null one with a non-empty list an inconsistent one.
  assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration, { ...admission(),
    ourImage: { verdict: 'conforming', earliestExpiry: null },
    exceptions: [{ id: 'EX-20261208-02', expires: '2027-06-01' }],
    earliestExpiry: undefined }, DAY('2026-12-08')), /incomplete/);
  assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration, { ...admission(),
    ourImage: { verdict: 'conforming', earliestExpiry: null },
    exceptions: [{ id: 'EX-20261208-02', expires: '2027-06-01' }],
    earliestExpiry: null }, DAY('2026-12-08')), /inconsistent/);
  // An empty list with a null headline is a conforming status: there is nothing to bound.
  assert.ok(createReceipt(context, checks(), metadata, imageId, integration, { ...admission(),
    ourImage: { verdict: 'conforming', earliestExpiry: null }, exceptions: [], earliestExpiry: null },
  DAY('2026-12-08')));
});

// A second cross review found the day check was a shape check only: `2027-13-99` matched the
// pattern, and an injected verification day of `2027-00-00` compared as later than every expiry,
// which skipped the refusal. Every day — an exception expiry, our own image expiry, the reported
// earliest and the injected verification day — must be a real calendar day.
test('should refuse a date that is not a real calendar day', () => {
  for (const bad of ['2027-13-99', '2027-00-00', '2027-02-30', '2027-04-31', '2027-1-01']) {
    // As an injected verification day, through both entry points.
    assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration, admission(), bad),
      /UTC day/);
    assert.throws(() => verifyReceipt(receipt(), context, checks(), metadata, imageId, integration, admission(), bad),
      /UTC day/);
  }
  // That day cannot bypass an expired exception either: the comparison never happens.
  assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration,
    { ...admission(), ourImage: { verdict: 'exception-received', earliestExpiry: '2027-03-08' },
      exceptions: [], earliestExpiry: null },
    DAY('2027-00-00')), /UTC day/);
  // As an expiry, of an exception and of our own image.
  assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration, { ...admission(),
    exceptions: [{ id: 'EX-20261208-02', expires: '2027-13-99' }],
    earliestExpiry: '2027-13-99' }, DAY('2026-12-08')), /expiry|incomplete/);
  // A leap day is a real day, so it passes the calendar check. With no exception listed, the image
  // is the only source the release relies on, and the headline is that day.
  assert.ok(createReceipt(context, checks(), metadata, imageId, integration, { ...admission(),
    ourImage: { verdict: 'exception-received', earliestExpiry: '2028-02-29' },
    exceptions: [], earliestExpiry: '2028-02-29' }, DAY('2028-02-28')));
  assert.ok(createReceipt(context, checks(), metadata, imageId, integration, { ...admission(),
    ourImage: { verdict: 'exception-received', earliestExpiry: '2028-02-29' },
    exceptions: [{ id: 'EX-20261208-01', expires: '2028-02-29' }],
    earliestExpiry: '2028-02-29' }, DAY('2028-02-28')));
  assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration, { ...admission(),
    ourImage: { verdict: 'exception-received', earliestExpiry: '2027-03-08' },
    exceptions: [{ id: 'EX-20261208-01', expires: '2028-02-30' }],
    earliestExpiry: '2028-02-29' }, DAY('2028-02-28')), /expiry|incomplete/);
});
// The headline is the global minimum over every source the release relies on — our own image and
// every exception — not the minimum of the exception list alone. Round 4 narrowed it to the list, so
// the reviewer's March image, June dependency and March headline became a refused status while a June
// headline bounding nothing became acceptable (review round 5, P1). The earlier regression is
// restored: a headline at the global minimum is accepted, a later one is refused.
test('should never extend the receipt past our own image expiry', () => {
  // The reviewer's exact case: the list is later than our own image, so March is the global minimum
  // and stays the binding expiry.
  const reviewer = {
    ourImage: { verdict: 'exception-received', earliestExpiry: '2027-03-08' },
    exceptions: [{ id: 'EX-20261208-02', expires: '2027-06-01' }],
    earliestExpiry: '2027-03-08',
  };
  const result = createReceipt(context, checks(), metadata, imageId, integration,
    { ...admission(), ...reviewer }, DAY('2026-12-08'));
  assert.equal(result.admission.earliestExpiry, '2027-03-08');
  // The image is refused on its own expiry, not on June's.
  assert.throws(() => verifyReceipt(result, context, checks(), metadata, imageId, integration,
    { ...admission(), ...reviewer }, DAY('2027-03-08')), /lapsed/);
  // A headline that claims June, with our image on March, overstates the release's validity: it is
  // later than a source the status names, so the status is inconsistent and the receipt refused.
  assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration,
    { ...admission(), ...reviewer, earliestExpiry: '2027-06-01' }, DAY('2026-12-08')), /earliest expiry/);
  // A headline earlier than every source is refused as well: the status would bound the release to a
  // day nothing it names states, and the receipt never invents an expiry.
  assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration,
    { ...admission(), ...reviewer, earliestExpiry: '2027-01-01' }, DAY('2026-12-08')), /earliest expiry/);
  // A headline equal to the global minimum is accepted whichever source states it.
  assert.ok(createReceipt(context, checks(), metadata, imageId, integration, { ...admission(),
    ourImage: { verdict: 'conforming', earliestExpiry: null },
    exceptions: [{ id: 'EX-20261208-01', expires: '2027-03-08' },
      { id: 'EX-20261208-02', expires: '2027-06-01' }],
    earliestExpiry: '2027-03-08' }, DAY('2026-12-08')));
  assert.ok(createReceipt(context, checks(), metadata, imageId, integration, { ...admission(),
    ourImage: { verdict: 'exception-received', earliestExpiry: '2027-03-08' },
    exceptions: [{ id: 'EX-20261208-02', expires: '2027-06-01' }],
    earliestExpiry: '2027-03-08' }, DAY('2026-12-08')));
});

test('should validate our own image expiry on its own', () => {
  // A malformed own-image expiry cannot be masked by a well-formed exception list.
  for (const expiry of ['2027-13-99', '2027-00-00', 'March', '2027-03-08T00:00:00Z']) {
    assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration, { ...admission(),
      ourImage: { verdict: 'exception-received', earliestExpiry: expiry },
      exceptions: [{ id: 'EX-20261208-02', expires: '2027-06-01' }],
      earliestExpiry: '2027-06-01' }, DAY('2026-12-08')), /expiry/);
  }
  // An exception-received image with no expiry is refused even when a later exception is reported.
  assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration, { ...admission(),
    ourImage: { verdict: 'exception-received', earliestExpiry: null },
    exceptions: [{ id: 'EX-20261208-02', expires: '2027-06-01' }],
    earliestExpiry: '2027-06-01' }, DAY('2026-12-08')), /expiry/);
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

// A P2 review found the clock test of the last round proved the wrong thing: it crossed midnight
// between two separate calls, so it never showed that one verification reads the clock once. The
// verification day is now resolved before `createReceipt` runs and handed to it, so a clock that
// advances while the receipt is being created cannot make verification judge two different days.
test('should judge a verification against the one day it resolved, even if the clock moves', () => {
  const written = receipt();
  assert.deepEqual(verifyReceipt(JSON.parse(JSON.stringify(written)), ...inputs()), written);
  // The clock is instrumented next: `createReceipt` must receive the day `verifyReceipt` resolved,
  // and an explicit day passed by the caller must never be replaced by a fresh clock read.
  const RealDate = globalThis.Date;
  let reads = 0;
  class MovingDate extends RealDate {
    constructor(...args) {
      super(...(args.length === 0 ? ['2027-03-07T23:59:59Z'] : args));
      if (args.length === 0) reads += 1;
    }
    static now() {
      reads += 1;
      return RealDate.parse('2027-03-07T23:59:59Z');
    }
  }
  globalThis.Date = MovingDate;
  try {
    // Two clock reads would straddle the expiry; one read, passed down, keeps the receipt valid.
    assert.doesNotThrow(() => verifyReceipt(written, context, checks(), metadata, imageId, integration, admission()));
  } finally {
    globalThis.Date = RealDate;
  }
  assert.equal(reads, 1, 'verification must read the clock exactly once');
});

// The round-3 review kept the expiry reconciliation PARTIAL: "incomplete status can still be
// accepted". A status missing a field the receipt relies on must be refused by name rather than
// skipped over, so the fields the receipt requires are listed here, one test per field.
test('should refuse a status missing any field the receipt relies on', () => {
  const complete = { sourceSha: sha, policySha256, verdictsSha256, gate: 'pass',
    ourImage: { verdict: 'exception-received', earliestExpiry: '2027-03-08' },
    exceptions: [], earliestExpiry: '2027-03-08' };
  for (const field of ['sourceSha', 'policySha256', 'verdictsSha256', 'gate', 'ourImage', 'exceptions', 'earliestExpiry']) {
    const { [field]: _omitted, ...incomplete } = complete;
    assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration, incomplete, DAY('2026-12-08')),
      /admission status/, `a status without ${field} must be refused`);
  }
  // The verdict is what decides every expiry rule below it.
  assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration,
    { ...complete, ourImage: { earliestExpiry: '2027-03-08' } }, DAY('2026-12-08')), /admission status/);
  // An incomplete status is refused whichever entry point is used.
  assert.throws(() => verifyReceipt(receipt(), context, checks(), metadata, imageId, integration,
    { ...complete, gate: undefined }, DAY('2026-12-08')), /admission status/);
  // The complete status still passes, so the check refuses only what is missing.
  assert.ok(createReceipt(context, checks(), metadata, imageId, integration, complete, DAY('2026-12-08')));
});

// A fourth review found the exception summary still optional: a status that omitted `exceptions` and
// `earliestExpiry` altogether was read as "nothing to bound", so a release whose dependencies carry
// exceptions could pass with a receipt of unbounded validity. Both fields are now required — present,
// with `exceptions` an array (possibly empty) and `earliestExpiry` a day or null — and their
// consistency is enforced: an empty list carries a null headline, a non-empty one carries exactly the
// minimum of its expiries.
test('should refuse a status that does not publish its exception summary', () => {
  const complete = { ...admission(),
    ourImage: { verdict: 'exception-received', earliestExpiry: '2027-03-08' },
    exceptions: [], earliestExpiry: '2027-03-08' };
  // The complete status, with both fields present, still passes.
  assert.ok(createReceipt(context, checks(), metadata, imageId, integration, complete, DAY('2026-12-08')));
  for (const field of ['exceptions', 'earliestExpiry']) {
    const { [field]: _omitted, ...incomplete } = complete;
    assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration, incomplete,
      DAY('2026-12-08')), /incomplete/, `a status without ${field} must be refused`);
    // Whichever entry point reads the status refuses it.
    assert.throws(() => verifyReceipt(receipt(), context, checks(), metadata, imageId, integration,
      incomplete, DAY('2026-12-08')), /incomplete/);
    // An explicit `undefined` is the same omission as an absent key.
    assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration,
      { ...complete, [field]: undefined }, DAY('2026-12-08')), /incomplete/);
  }
  // A malformed pair is refused as well: `exceptions` is a list of named expiries, never another type.
  for (const exceptions of [{}, 'none', 0, [{ id: 'EX-1' }], [{ expires: '2027-03-08' }]]) {
    assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration,
      { ...complete, exceptions }, DAY('2026-12-08')), /incomplete|malformed/);
  }
  // And the headline is a day or an explicit null.
  for (const earliestExpiry of ['March', '2027-13-99', 0, {}]) {
    assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration,
      { ...complete, earliestExpiry }, DAY('2026-12-08')), /incomplete|malformed/);
  }
});

test('should enforce the consistency of the exception summary', () => {
  const own = { verdict: 'conforming', earliestExpiry: null };
  // An empty list carries a null headline: a headline with nothing to summarize is an inconsistent
  // status, so it is refused rather than trusted.
  assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration, { ...admission(),
    ourImage: own, exceptions: [], earliestExpiry: '2027-03-08' }, DAY('2026-12-08')), /inconsistent/);
  // A non-empty list carries the minimum of its own expiries, never a later one and never an earlier
  // one the list does not state.
  const list = [{ id: 'EX-20261208-01', expires: '2027-03-08' }, { id: 'EX-20261208-02', expires: '2027-06-01' }];
  assert.ok(createReceipt(context, checks(), metadata, imageId, integration, { ...admission(),
    ourImage: own, exceptions: list, earliestExpiry: '2027-03-08' }, DAY('2026-12-08')));
  assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration, { ...admission(),
    ourImage: own, exceptions: list, earliestExpiry: '2027-06-01' }, DAY('2026-12-08')), /inconsistent/);
  assert.throws(() => createReceipt(context, checks(), metadata, imageId, integration, { ...admission(),
    ourImage: own, exceptions: list, earliestExpiry: '2027-01-01' }, DAY('2026-12-08')), /inconsistent/);
  // A single exception still states itself.
  assert.ok(createReceipt(context, checks(), metadata, imageId, integration, { ...admission(),
    ourImage: own, exceptions: [list[1]], earliestExpiry: list[1].expires }, DAY('2026-12-08')));
  // The same inconsistent pair is refused through verification too.
  assert.throws(() => verifyReceipt(receipt(), context, checks(), metadata, imageId, integration,
    { ...admission(), ourImage: own, exceptions: [], earliestExpiry: '2027-03-08' },
    DAY('2026-12-08')), /inconsistent/);
});
