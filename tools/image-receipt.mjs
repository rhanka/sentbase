import { readFileSync, writeFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';
import { deepStrictEqual } from 'node:assert';

const requiredJobs = ['attribution', 'no-python', 'lint', 'test', 'ts'];
const digest = /^sha256:[a-f0-9]{64}$/;
const admittedVerdicts = ['conforming', 'exception-received'];
const utcDayPattern = /^\d{4}-\d{2}-\d{2}$/;

function utcDay(value = new Date()) {
  const date = value instanceof Date ? value : new Date(value);
  if (Number.isNaN(date.getTime())) throw Error('Invalid UTC day');
  return date.toISOString().slice(0, 10);
}

// A day is either an injected `YYYY-MM-DD` day or nothing at all, in which case the current UTC day
// is used. An unparsable value is refused rather than coerced: `expiry <= undefined` is false, and a
// silently skipped comparison is exactly how an expired exception used to pass verification.
function resolveDay(value) {
  if (value === undefined || value === null) return utcDay();
  const day = value instanceof Date ? utcDay(value) : String(value);
  if (!utcDayPattern.test(day)) throw Error('Invalid UTC day: expected YYYY-MM-DD');
  return day;
}

/**
 * The expiry the receipt is bound to: the earliest expiry across every exception the release relies
 * on, never only our own image. A status that reports a later `earliestExpiry` than its own exception
 * list, or an exception-received verdict with no usable expiry, fails closed.
 */
function earliestReliedOnExpiry(admission) {
  const exceptions = admission.exceptions ?? [];
  if (!Array.isArray(exceptions)) throw Error('The admission status carries a malformed exception list');
  let earliest = null;
  for (const exception of exceptions) {
    const expires = exception?.expires;
    if (typeof expires !== 'string' || !utcDayPattern.test(expires)) {
      throw Error(`The admission status carries a malformed expiry for ${String(exception?.id)}`);
    }
    if (earliest === null || expires < earliest) earliest = expires;
  }
  const reported = admission.earliestExpiry ?? admission.ourImage?.earliestExpiry ?? null;
  if (reported !== null && (typeof reported !== 'string' || !utcDayPattern.test(reported))) {
    throw Error('The admission status carries a malformed expiry');
  }
  if (earliest !== null && (reported === null || earliest < reported)) {
    throw Error('The admission status understates the earliest expiry of its exceptions');
  }
  // A status without an exception list still binds the receipt to the expiry its own image reports.
  return earliest ?? reported;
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
  if (admission?.gate !== 'pass') throw Error('The admission register did not pass for this source');
  if (admission.sourceSha !== sha) throw Error('The admission status was computed for another source');
  if (!digest.test(admission.policySha256 ?? '') || !digest.test(admission.verdictsSha256 ?? '')) {
    throw Error('The admission status is missing its policy or verdict hashes');
  }
  if (!admittedVerdicts.includes(admission.ourImage?.verdict)) {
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
  const expected = createReceipt(...inputs);
  try { deepStrictEqual(receipt, expected); } catch {
    throw Error('Image receipt does not match this image, SHA, run and attempt');
  }
  // `createReceipt` already refused a lapsed or absent expiry against the verification day, which it
  // defaults to the current UTC day; the receipt's own expiry is re-checked so a caller that rewrites
  // the stored expiry cannot outlive it. The day is read only when the caller supplied one: the
  // create step owns the default.
  const supplied = inputs.at(-1);
  const day = typeof supplied === 'string' ? resolveDay(supplied) : utcDay();
  refuseExpired(receipt.admission?.earliestExpiry ?? null, day);
  return receipt;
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
