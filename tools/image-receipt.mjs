import { readFileSync, writeFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';
import { deepStrictEqual } from 'node:assert';

const requiredJobs = ['attribution', 'no-python', 'lint', 'test', 'ts'];
const digest = /^sha256:[a-f0-9]{64}$/;
const admittedVerdicts = ['conforming', 'exception-received'];
const utcDayPattern = /^\d{4}-\d{2}-\d{2}$/;

/**
 * A real calendar day, not just four digits: the string must survive a round trip through `Date`.
 * `2027-13-99` and `2027-00-00` match the shape and are not days, and accepting them would let a
 * malformed expiry compare as "later" than a genuine one (review P1).
 */
function isUtcDay(value) {
  if (typeof value !== 'string' || !utcDayPattern.test(value)) return false;
  const date = new Date(`${value}T00:00:00.000Z`);
  return !Number.isNaN(date.getTime()) && date.toISOString().slice(0, 10) === value;
}

/** A `Date` by its internal tag, so a frozen or sub-classed clock is still recognised as one. */
function isDateValue(value) {
  return Object.prototype.toString.call(value) === '[object Date]';
}

function utcDay(value = new Date()) {
  const date = isDateValue(value) ? value : new Date(value);
  if (Number.isNaN(date.getTime())) throw Error('Invalid UTC day');
  return date.toISOString().slice(0, 10);
}

// A day is either an injected `YYYY-MM-DD` day or nothing at all, in which case the current UTC day
// is used. An unparsable value is refused rather than coerced: `expiry <= undefined` is false, and a
// silently skipped comparison is exactly how an expired exception used to pass verification.
function resolveDay(value) {
  if (value === undefined || value === null) return utcDay();
  const day = isDateValue(value) ? utcDay(value) : String(value);
  if (!isUtcDay(day)) throw Error('Invalid UTC day: expected a real YYYY-MM-DD day');
  return day;
}

/**
 * The expiry the receipt is bound to: the global minimum over every source the release relies on —
 * our own image and each exception — never only one of them. Every source is validated on its own
 * first, so a list of later exceptions cannot mask a malformed or absent own-image expiry, and the
 * reported headline must be that same global minimum: a later one overstates the release's validity,
 * an earlier one bounds it to a day no source states, and both are refused as inconsistent (review
 * P0: the returned expiry used to come from the exception list alone; review round 5, P1: the
 * headline was narrowed to the exception list, so a March image under a June headline passed while a
 * correct March headline was refused).
 */
function earliestReliedOnExpiry(admission) {
  const exceptions = admission.exceptions;
  if (!Array.isArray(exceptions)) throw Error('The admission status carries a malformed exception list');
  const sources = [];
  for (const exception of exceptions) {
    const expires = exception?.expires;
    if (typeof expires !== 'string' || !isUtcDay(expires)) {
      throw Error(`The admission status carries a malformed expiry for ${String(exception?.id)}`);
    }
    sources.push(expires);
  }
  // Our own image is validated on its own: an admitted own image that carries an exception must
  // state a usable expiry, and a stated one must be a real day, whatever the list says.
  const own = admission.ourImage ?? {};
  const ownExpiry = own.earliestExpiry ?? null;
  if (ownExpiry !== null && (typeof ownExpiry !== 'string' || !isUtcDay(ownExpiry))) {
    throw Error('The admission status carries a malformed expiry for our own image');
  }
  if (admittedVerdicts.includes(own.verdict) && own.verdict !== 'conforming' && ownExpiry === null) {
    throw Error('Our own image carries no expiry: the receipt cannot bound its validity');
  }
  if (ownExpiry !== null) sources.push(ownExpiry);
  // The headline is the global minimum over the sources above, exactly: no source to bound carries
  // `null`, and any other status carries the earliest day it names. A headline that disagrees is a
  // status whose summary overstates or understates the release's validity, and is refused as
  // inconsistent rather than quietly corrected.
  const reported = admission.earliestExpiry;
  if (reported !== null && !isUtcDay(reported)) {
    throw Error('The admission status carries a malformed expiry');
  }
  const earliest = sources.length === 0 ? null : sources.reduce((low, day) => (day < low ? day : low));
  if (reported !== earliest) {
    throw Error('The admission status is inconsistent: its headline expiry is not the earliest expiry the release relies on');
  }
  return earliest;
}

/**
 * The admission status fields the receipt requires, each with the rule its value must satisfy. They
 * are named here, once: `sourceSha`, `policySha256`, `verdictsSha256`, `gate`, `ourImage.verdict`,
 * and the exception summary itself — `exceptions` (an array, possibly empty) and `earliestExpiry` (a
 * day, or `null`). A status that omits or malforms one is refused by name, before any expiry rule
 * reads it: every expiry rule below decides on `ourImage.verdict`, and every comparison on the source
 * and the hashes, so an incomplete status must never reach them (round-3 review: "reject inconsistent
 * or incomplete status" was still only partly done). The summary is required because an omitted one
 * reads as "nothing to bound": a release whose dependencies carry exceptions would then pass with a
 * receipt of unbounded validity (review round 4, P0).
 */
const REQUIRED_STATUS_FIELDS = [
  ['sourceSha', (value) => typeof value === 'string' && /^[a-f0-9]{40}$/.test(value)],
  ['policySha256', (value) => typeof value === 'string' && /^sha256:[a-f0-9]{64}$/.test(value)],
  ['verdictsSha256', (value) => typeof value === 'string' && /^sha256:[a-f0-9]{64}$/.test(value)],
  ['gate', (value) => typeof value === 'string' && value.trim().length > 0],
  ['ourImage', (value) => Boolean(value) && typeof value === 'object' && typeof value.verdict === 'string'],
  ['exceptions', (value) => Array.isArray(value)
    && value.every(exception => Boolean(exception) && typeof exception === 'object'
      && typeof exception.id === 'string' && exception.id.trim().length > 0
      && typeof exception.expires === 'string' && isUtcDay(exception.expires))],
  ['earliestExpiry', (value) => value === null || isUtcDay(value)],
];

function refuseIncompleteStatus(admission) {
  for (const [field, present] of REQUIRED_STATUS_FIELDS) {
    if (!admission || !present(admission[field])) {
      throw Error(`The admission status is incomplete: ${field} is missing or malformed`);
    }
  }
}

function refuseExpired(expiry, day) {
  // On or after the expiry day the exception no longer holds: the receipt is refused, not touched up.
  if (expiry !== null && expiry <= day) throw Error('An admitted exception lapsed before this receipt was verified');
}

// Source checks and exact-image integration are separate evidence.
// This JSON is not an authenticated attestation; consumers must obtain a trusted CI artifact.
export function createReceipt(context, needs, metadata, imageId, integration, admission, verificationDay) {
  const { repo, sha, sourceSha, workflow, runId, attempt } = context;
  const day = resolveDay(verificationDay);
  if (!/^[\w.-]+\/[\w.-]+$/.test(repo ?? '') || !/^[a-f0-9]{40}$/.test(sha ?? '')
    || sourceSha !== sha || !workflow?.trim()
    || !/^[1-9]\d*$/.test(runId ?? '') || !/^[1-9]\d*$/.test(attempt ?? '')) {
    throw Error('Missing or inconsistent workflow identity');
  }
  if (!digest.test(metadata['containerimage.digest'] ?? '') || !digest.test(imageId ?? '')
    || ![metadata['containerimage.digest'], metadata['containerimage.config.digest']].includes(imageId)) {
    throw Error('Invalid digest or loaded image does not match build metadata');
  }
  for (const job of requiredJobs) {
    if (needs[job]?.result !== 'success' || needs[job]?.outputs?.sha !== sha) {
      throw Error(`Required job ${job} did not successfully test ${sha}`);
    }
  }
  if (integration?.result !== 'success' || integration.sourceSha !== sha
    || integration.imageId !== imageId || integration.imageDigest !== metadata['containerimage.digest']
    || !['sql-write-read', 'restart-recovery'].every(check => integration.checks?.includes(check))) {
    throw Error('Image integration did not successfully exercise this exact source and digest');
  }
  refuseIncompleteStatus(admission);
  if (admission.gate !== 'pass') throw Error('The admission register did not pass for this source');
  if (admission.sourceSha !== sha) throw Error('The admission status was computed for another source');
  if (!admittedVerdicts.includes(admission.ourImage.verdict)) {
    throw Error('Our own image is not admitted by the register');
  }
  const earliestExpiry = earliestReliedOnExpiry(admission);
  if (admission.ourImage.verdict === 'exception-received' && earliestExpiry === null) {
    throw Error('An exception-received image carries no expiry: the receipt cannot bound its validity');
  }
  refuseExpired(earliestExpiry, day);
  return {
    schema: 3, repo, sourceSha, workflow, runId, attempt,
    imageDigest: metadata['containerimage.digest'], imageId,
    testedJobs: requiredJobs.map(job => ({ job, sha })),
    imageIntegration: { ...integration },
    admission: {
      policySha256: admission.policySha256,
      verdictsSha256: admission.verdictsSha256,
      status: admission.gate,
      earliestExpiry,
      ...(Array.isArray(admission.exceptions)
        ? { exceptions: admission.exceptions.map(exception => ({ id: exception.id, expires: exception.expires })) }
        : {}),
    },
  };
}

export function verifyReceipt(receipt, ...inputs) {
  // The verification day is resolved once, here, and handed to `createReceipt` in place of whatever
  // the caller passed: a second read of the real clock would let a verification straddling midnight
  // compare the stored expiry against a day the create step never saw (review P2).
  const day = resolveDay(explicitDay(inputs));
  const expected = createReceipt(...inputs.slice(0, 6), day);
  try { deepStrictEqual(receipt, expected); } catch {
    throw Error('Image receipt does not match this image, SHA, run and attempt');
  }
  // `createReceipt` already refused a lapsed or absent expiry; the receipt's own expiry is
  // re-checked so a caller that rewrites the stored expiry cannot outlive it.
  refuseExpired(receipt.admission?.earliestExpiry ?? null, day);
  return receipt;
}

/**
 * The verification day the caller supplied, or `undefined`. It sits after the admission status, in
 * the seventh position, and is absent when the caller let `createReceipt` default it: a seventh
 * value that is not a day can only be an admission-shaped object, which is never read as one.
 */
function explicitDay(inputs) {
  return inputs.length > 6 ? inputs[6] : undefined;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const [mode, file, metadataFile, imageIdValue, integrationFile, admissionFile] = process.argv.slice(2);
  if (!['write', 'verify'].includes(mode) || !file || !metadataFile || !imageIdValue || !integrationFile || !admissionFile) {
    throw Error('Usage: image-receipt.mjs write|verify receipt metadata image-id-or-file integration admission-status');
  }
  const env = process.env;
  const inputs = [{
    repo: env.GITHUB_REPOSITORY, sha: env.GITHUB_SHA, sourceSha: env.SOURCE_SHA,
    workflow: env.GITHUB_WORKFLOW, runId: env.GITHUB_RUN_ID, attempt: env.GITHUB_RUN_ATTEMPT,
  }, JSON.parse(env.CI_NEEDS ?? '{}'), JSON.parse(readFileSync(metadataFile, 'utf8')),
  digest.test(imageIdValue) ? imageIdValue : readFileSync(imageIdValue, 'utf8').trim(),
  JSON.parse(readFileSync(integrationFile, 'utf8')),
  JSON.parse(readFileSync(admissionFile, 'utf8')), utcDay()];
  const expected = createReceipt(...inputs);
  if (mode === 'write') writeFileSync(file, `${JSON.stringify(expected, null, 2)}\n`);
  else verifyReceipt(JSON.parse(readFileSync(file, 'utf8')), ...inputs);
  console.log(`Image receipt ${mode}: ${expected.imageDigest}`);
}
