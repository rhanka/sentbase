/**
 * `runOAuthStoreConformanceV1` — the single entry point (§5.1).
 *
 * Steps in a fixed order: preflight, C1 → C8 on the main schema, C9 on the scratch schemas, R when
 * the host mounts an issuer, C10 over everything captured since preflight, then the seal. A
 * preflight failure marks every step `not-covered`; each case starts from a fresh `boot()` and has
 * its subjects closed at the end; the receipt is sealed last, after its own text has been scanned.
 */

import { mkdirSync, writeFileSync } from "node:fs";
import { dirname } from "node:path";
import {
  buildReceipt,
  type CaseReceiptV1,
  type CheckReceiptV1,
  type FailureCode,
  type InadmissibleReason,
  type ReceiptDraftV1,
  type ReceiptFactsV1,
  type ReceiptV1,
} from "../receipt/index.js";
import type { HostFixtureV1, OAuthStoresSubjectV1 } from "../ports/index.js";
import { createGate, type Gate } from "./support/barrier.js";
import {
  caseResult,
  CheckFailure,
  runCheck,
  type CaseDefinition,
} from "./support/check-context.js";
import type { CaseRun, StepId } from "./support/case-run.js";
import { catalogDigest } from "./support/catalog.js";
import { loadFixtures, policyIsWellFormed, type LoadedFixturesV1 } from "./support/fixtures.js";
import { instrumentSqlBranded } from "./support/instrument-sql.js";
import { instrumentKekBranded } from "./support/instrument-kek.js";
import { readLockfile, type LockfileReportV1 } from "./support/lockfile.js";
import { SecretRegistry } from "./support/scan.js";
import { canary, pkceChallenge, pkceVerifier, runId, type PolicyV1, type VectorsV1 } from "./support/run-ids.js";
import { renderError } from "./support/check-context.js";
import { caseC1 } from "./cases/c01-code.js";
import { caseC2 } from "./cases/c02-refresh.js";
import { caseC3 } from "./cases/c03-consent.js";
import { caseC4 } from "./cases/c04-membership.js";
import { caseC5 } from "./cases/c05-jwks.js";
import { caseC6 } from "./cases/c06-kek.js";
import { caseC7 } from "./cases/c07-state.js";
import { caseC8 } from "./cases/c08-transactions.js";
import { caseC9 } from "./cases/c09-migrations.js";
import { caseC10 } from "./cases/c10-secrets.js";
import { ROUTE_PROBE_IDS, runRouteProbes } from "./route-probes.js";

export type { StepId } from "./support/case-run.js";

export interface ConformanceOptionsV1 {
  only?: StepId[];
  writeReceiptPath?: string;
  onStep?: (step: { id: StepId; result: string; checks: CheckReceiptV1[]; durationMs: number }) => void;
}

/** The version compiled into this module; §6 compares it with the locked one. */
export const SUITE_VERSION = "0.1.0-pre.1";
export const SUITE_NAME = "@sentropic/sentbase-oauth-contract";

/** Every case before route probes, in the order of §5.1 (C1 → C9). */
export function preRouteCases(): CaseDefinition[] {
  return [caseC1, caseC2, caseC3, caseC4, caseC5, caseC6, caseC7, caseC8, caseC9];
}

/** Every case the suite owns, in the order of §5.1. */
export function allCases(): CaseDefinition[] {
  return [...preRouteCases(), caseC10];
}

const ALL_STEPS: StepId[] = ["C1", "C2", "C3", "C4", "C5", "C6", "C7", "C8", "C9", "R", "C10"];
const CASE_STEP_IDS: Array<CaseReceiptV1["id"]> = ["C1", "C2", "C3", "C4", "C5", "C6", "C7", "C8", "C9", "C10"];

/** Matches `BEGIN` or `START TRANSACTION` after stripping leading whitespace and SQL comments (§3). */
const TX_OPEN = /^(?:\s|--[^\n]*\n|\/\*[\s\S]*?\*\/)*(BEGIN|START\s+TRANSACTION)\b/i;

interface Prepared {
  run: CaseRun;
  facts: ReceiptFactsV1;
  locks: LockfileReportV1;
  world: {
    schemas: { main: string; c9a: string; c9b: string; c9c: string; extra: string[] };
    migrationHead: string;
    providerId: string;
    versionsSeen: string[];
  };
  catalog: string;
}

/** Builds the one `CaseRun` of this run: schema names, world, registry, captures, boot. */
function prepare(fixture: HostFixtureV1, vectors: VectorsV1, policy: PolicyV1, registry: SecretRegistry): Prepared {
  const runIdValue = runId(vectors.runIdBytes);
  const clientSecret = canary(vectors.secretBytes, vectors.canaryPrefix);
  registry.add("client-secret", clientSecret);
  registry.add("pkce-verifier", vectors.pkce.verifier);
  const schemas = {
    main: `${fixture.schemaPrefix}_${runIdValue}`,
    c9a: `${fixture.schemaPrefix}_${runIdValue}_c9a`,
    c9b: `${fixture.schemaPrefix}_${runIdValue}_c9b`,
    c9c: `${fixture.schemaPrefix}_${runIdValue}_c9c`,
    extra: [] as string[],
  };
  const identity: CaseRun["identity"] = { runId: runIdValue, tenants: {}, workspaces: {}, principals: {}, clients: {} };
  const opened: OAuthStoresSubjectV1[] = [];
  const errors: string[] = [];
  const refusals: string[] = [];
  const capturedLogs: string[] = [];
  const publishedKids = new Set<string>();
  const verifiedKids = new Set<string>();
  const sqlCoverageIssues: string[] = [];
  const versionsSeen: string[] = [];
  const manifest = fixture.manifest({ schema: schemas.main });

  /** Captures every `Result` refusal and thrown rejection into `errors` for `c10.errors` (§5.2 C10). */
  const captureOutcome = async <T>(op: string, fn: () => Promise<T>): Promise<T> => {
    try {
      const result = await fn();
      if (result !== null && typeof result === "object" && "ok" in (result as Record<string, unknown>)) {
        const res = result as unknown as { ok: unknown; error?: unknown };
        if (res.ok === false && res.error !== undefined) {
          errors.push(op + ": " + renderError(res.error));
        }
      }
      return result;
    } catch (error) {
      errors.push(op + ": " + renderError(error));
      throw error;
    }
  };

  /** Wraps host-level entry points once so boot, migrate and recover errors always reach `c10.errors`. */
  const observedFixture: HostFixtureV1 = {
    ...fixture,
    boot: (opts) => captureOutcome("host.boot", () => fixture.boot(opts)),
    migrate: (opts) => captureOutcome("host.migrate", () => fixture.migrate(opts)),
    recover: (opts) => captureOutcome("host.recover", () => fixture.recover(opts)),
  };

  /** Brackets `withTransaction` and mutating operations with `sql.onQuery` (§3) and captures errors/refusals (§5.2 C10). */
  const observeSubject = (subject: OAuthStoresSubjectV1): OAuthStoresSubjectV1 => {
    const bracketMut = async <T>(op: string, fn: () => Promise<T>): Promise<T> => {
      let seen = 0;
      const off = fixture.sql.onQuery(() => {
        seen++;
      });
      try {
        const result = await captureOutcome(op, fn);
        if (seen === 0) sqlCoverageIssues.push("no-sql:" + op);
        return result;
      } finally {
        off();
      }
    };
    return {
      ...subject,
      async withTransaction<T>(fn: (tx: unknown) => Promise<T>): Promise<T> {
        let sawBegin = false;
        const off = fixture.sql.onQuery((entry) => {
          if (entry.connectionId > 0 && TX_OPEN.test(entry.text)) sawBegin = true;
        });
        try {
          const result = await captureOutcome("withTransaction", () => subject.withTransaction(fn));
          if (!sawBegin) sqlCoverageIssues.push("no-tx-begin");
          return result;
        } finally {
          off();
        }
      },
      codes: {
        save: (tx, code, payload) => bracketMut("codes.save", () => subject.codes.save(tx, code, payload)),
        redeem: (tx, q) => bracketMut("codes.redeem", () => subject.codes.redeem(tx, q)),
      },
      refresh: {
        createFamily: (tx, grant) => bracketMut("refresh.createFamily", () => subject.refresh.createFamily(tx, grant)),
        rotate: (tx, q) => bracketMut("refresh.rotate", () => subject.refresh.rotate(tx, q)),
        revokeFamily: (tx, familyId) => bracketMut("refresh.revokeFamily", () => subject.refresh.revokeFamily(tx, familyId)),
        familyStatus: (tx, familyId) => captureOutcome("refresh.familyStatus", () => subject.refresh.familyStatus(tx, familyId)),
      },
      consent: {
        grant: (tx, key, scopes) => bracketMut("consent.grant", () => subject.consent.grant(tx, key, scopes)),
        withdraw: (tx, key, scopes) => bracketMut("consent.withdraw", () => subject.consent.withdraw(tx, key, scopes)),
        read: (tx, key) => captureOutcome("consent.read", () => subject.consent.read(tx, key)),
      },
      membership: {
        invalidate: (tx, key) => bracketMut("membership.invalidate", () => subject.membership.invalidate(tx, key)),
      },
      state: {
        save: (tx, key, payload, ttlSec) => bracketMut("state.save", () => subject.state.save(tx, key, payload, ttlSec)),
        consume: (tx, key) => bracketMut("state.consume", () => subject.state.consume(tx, key)),
      },
      jwks: {
        ...subject.jwks,
        create: () => bracketMut("jwks.create", () => subject.jwks.create()),
        activate: (kid) => bracketMut("jwks.activate", () => subject.jwks.activate(kid)),
        sign: (data) => captureOutcome("jwks.sign", () => subject.jwks.sign(data)),
        prune: () => bracketMut("jwks.prune", () => subject.jwks.prune()),
        rewrap: (opts) => bracketMut("jwks.rewrap", () => subject.jwks.rewrap(opts)),
      },
    };
  };

  const run: CaseRun = {
    fixture: observedFixture,
    vectors,
    policy,
    hostPolicy: fixture.policy,
    identity,
    schema: schemas.main,
    scratchSchemas: { c9a: schemas.c9a, c9b: schemas.c9b, c9c: schemas.c9c },
    allSchemas: () => [schemas.main, schemas.c9a, schemas.c9b, schemas.c9c, ...schemas.extra],
    recordKekVersion(version: string) {
      if (version && !versionsSeen.includes(version)) versionsSeen.push(version);
    },
    recordVerifiedKid(kid: string) {
      publishedKids.add(kid);
      verifiedKids.add(kid);
    },
    publishedKids,
    verifiedKids,
    sqlCoverageIssues,
    capturedLogs,
    manifest,
    registry,
    errors,
    refusals,
    clientSecret,
    knownVerifier: vectors.pkce.verifier,
    knownChallenge: vectors.pkce.challenge,
    opened,
    async boot(schema = schemas.main) {
      const booted = await observedFixture.boot({ schema, kek: "active" });
      if (!booted.ok) throw new Error("boot:" + booted.error.code);
      const wrapped = observeSubject(booted.value);
      opened.push(wrapped);
      return wrapped;
    },
    async close(subject) {
      const index = opened.indexOf(subject);
      if (index !== -1) opened.splice(index, 1);
      await subject.close();
    },
    gate(): Gate {
      return createGate();
    },
    now: () => fixture.clock.now(),
    advance: (ms) => fixture.clock.advance(ms),
    pkce() {
      const verifier = pkceVerifier();
      registry.add("pkce-verifier", verifier);
      return { verifier, challenge: pkceChallenge(verifier) };
    },
    secret(label, value) {
      const generated = value ?? canary(vectors.secretBytes, vectors.canaryPrefix);
      registry.add(label, generated);
      return typeof generated === "string" ? generated : Buffer.from(generated).toString("base64");
    },
    code(overrides = {}) {
      return {
        clientId: identity.clients["c-web"] ?? "c-web",
        principalId: identity.principals["u-ada"] ?? "u-ada",
        tenantId: identity.tenants["t-alpha"] ?? "t-alpha",
        redirectUri: vectors.world.clients.find((client) => client.alias === "c-web")!.redirectUri,
        scope: "tasks.read offline_access",
        codeChallenge: vectors.pkce.challenge,
        codeChallengeMethod: "S256" as const,
        offline: true,
        expiresAt: new Date(fixture.clock.now().getTime() + fixture.policy.authCodeTtlSeconds * 1000),
        ...overrides,
      };
    },
    key(tenant = "t-alpha", workspace) {
      return {
        principalId: identity.principals["u-ada"] ?? "u-ada",
        tenantId: identity.tenants[tenant] ?? tenant,
        ...(workspace === undefined ? {} : { workspaceId: identity.workspaces[workspace] ?? workspace }),
      };
    },
    json: (value) => value as never,
    async isolate(label: string): Promise<string> {
      const name = `${schemas.main}_${label}`;
      if (!schemas.extra.includes(name)) {
        schemas.extra.push(name);
        await observedFixture.schemas.create(name);
        const migrated = await observedFixture.migrate({ schema: name });
        if (!migrated.ok) throw new Error("isolate:" + migrated.error.code);
      }
      return name;
    },
  };
  const locks = safeLockfile(fixture);
  const partial = false;
  return {
    run,
    locks,
    facts: receiptFacts(fixture, locks, partial),
    world: { schemas, migrationHead: "", providerId: "", versionsSeen },
    catalog: "",
  };
}

interface PreflightResult {
  ok: boolean;
  reason?: InadmissibleReason;
  detail?: string;
}

/** §5.1 step 1: everything that must hold before a single case runs. */
function preflight(fixture: HostFixtureV1, fixtures: LoadedFixturesV1, locks: LockfileReportV1): PreflightResult {
  const policy = fixtures.policy;
  if (fixture.v !== 1) return { ok: false, detail: "fixture-v" };
  if (!policyIsWellFormed(policy)) return { ok: false, detail: "policy" };
  const hostPolicyNums = [
    fixture.policy.accessTokenTtlSeconds,
    fixture.policy.refreshTtlSeconds,
    fixture.policy.authCodeTtlSeconds,
    fixture.policy.jwksPropagationSeconds,
  ];
  if (
    hostPolicyNums.some((n) => !Number.isInteger(n) || n <= 0) ||
    !Number.isInteger(fixture.policy.verificationSkewSeconds) ||
    fixture.policy.verificationSkewSeconds < 0
  ) {
    return { ok: false, detail: "host-policy" };
  }
  if (!fixtures.matches) return { ok: false, detail: "fixture-digest" };
  if (!instrumentSqlBranded(fixture.sql)) return { ok: false, detail: "sql-instrument" };
  if (!instrumentKekBranded(fixture.kek.provider)) return { ok: false, detail: "kek-instrument" };
  if (locks.unsupportedLockfile) return { ok: false, reason: "unsupported-lockfile", detail: "lockfile" };
  if (!fixture.routes && !fixture.provenance.routesUnavailableReason) return { ok: false, detail: "routes-reason" };
  if (!/^[a-z][a-z0-9_]{0,39}$/.test(fixture.schemaPrefix)) return { ok: false, detail: "schema-prefix" };
  if (fixture.clock.now().toISOString() !== fixtures.vectors.epoch) return { ok: false, detail: "clock-epoch" };
  return { ok: true };
}

/** Verifies the runtime pool can serve `racers + 2` concurrent checked-out clients (§5.1 step 1). */
async function checkPoolCapacity(fixture: HostFixtureV1, needed: number, timeoutMs: number): Promise<void> {
  const clients: Array<{ release(): void }> = [];
  try {
    await withTimeout(
      Promise.all(
        Array.from({ length: needed }, async () => {
          const client = await fixture.sql.connect();
          clients.push(client);
        }),
      ),
      timeoutMs,
    );
  } finally {
    for (const client of clients) client.release();
  }
}

/** Facts §6 needs about how the run was materialised. */
function receiptFacts(fixture: HostFixtureV1, locks: LockfileReportV1, partial: boolean): ReceiptFactsV1 {
  return {
    workspaceLinks: locks.workspaceLinks,
    missingIntegrity: locks.missingIntegrity,
    ambiguousResolution: locks.ambiguousResolution,
    suiteMismatch: locks.suite !== null && locks.suite.version !== SUITE_VERSION,
    unsupportedLockfile: locks.unsupportedLockfile,
    partialRun: partial,
  };
}

function safeLockfile(fixture: HostFixtureV1): LockfileReportV1 {
  try {
    return readLockfile(fixture.packages.lockfilePath, {
      library: fixture.packages.library,
      suite: fixture.packages.suite,
    });
  } catch {
    return {
      lockfileVersion: 0,
      lockfileSha256: "",
      library: null,
      suite: null,
      workspaceLinks: [],
      missingIntegrity: [],
      ambiguousResolution: [],
      unsupportedLockfile: true,
    };
  }
}

/** Runs one case: setup, each check under the policy timeout, then teardown, closing leftovers. */
async function runCase(
  definition: CaseDefinition,
  run: CaseRun,
  timeoutMs: number,
  note: (line: string) => void,
): Promise<CaseReceiptV1> {
  const started = Date.now();
  const checks: CheckReceiptV1[] = [];
  const guard = async <T>(label: string, work: () => Promise<T>): Promise<T> => {
    try {
      return await withTimeout(work(), timeoutMs);
    } catch (error) {
      note(definition.id + "." + label + ": " + renderError(error));
      throw error;
    }
  };
  try {
    if (definition.setup) await guard("setup", () => definition.setup!(run));
  } catch (error) {
    const code: FailureCode = error instanceof CheckFailure ? error.code : "protocol-error";
    await closeLeftovers(run);
    for (const check of definition.checks) checks.push({ id: check.id, result: "fail", code });
    return { id: definition.id as CaseReceiptV1["id"], result: caseResult(checks), checks, durationMs: Date.now() - started };
  }
  for (const check of definition.checks) checks.push((await runCheck(run, check, timeoutMs)).receipt);
  if (definition.teardown) await guard("teardown", () => definition.teardown!(run)).catch(() => undefined);
  await closeLeftovers(run);
  return { id: definition.id as CaseReceiptV1["id"], result: caseResult(checks), checks, durationMs: Date.now() - started };
}

async function closeLeftovers(run: CaseRun): Promise<void> {
  const leftovers = run.opened.splice(0, run.opened.length);
  for (const subject of leftovers) {
    try {
      await subject.close();
    } catch {
      // A subject that will not close cannot be reported to the receipt; the failure that left it
      // open is already recorded by its own check.
    }
  }
}

async function withTimeout<T>(promise: Promise<T>, timeoutMs: number): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new CheckFailure("timeout")), timeoutMs);
      }),
    ]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

function notCovered(id: StepId, ids: string[]): CaseReceiptV1 {
  return {
    id: id as CaseReceiptV1["id"],
    result: "not-covered",
    checks: ids.map((check) => ({ id: check, result: "not-covered" as const })),
    durationMs: 0,
  };
}

async function peersOf(fixture: HostFixtureV1): Promise<ReceiptDraftV1["peers"]> {
  let postgresServer = "";
  try {
    postgresServer = String((await fixture.adminSql.query("SHOW server_version")).rows[0]?.server_version ?? "");
  } catch {
    postgresServer = "";
  }
  const { readFileSync } = await import("node:fs");
  let pgVersion = "";
  let pgIntegrity = "";
  try {
    const locked = JSON.parse(readFileSync(fixture.packages.lockfilePath, "utf8")) as {
      packages?: Record<string, { version?: string; integrity?: string }>;
    };
    const entry = locked.packages?.["node_modules/" + fixture.packages.driver];
    pgVersion = entry?.version ?? "";
    pgIntegrity = entry?.integrity ?? "";
  } catch {
    pgVersion = "";
    pgIntegrity = "";
  }
  return { node: process.versions.node, pg: { version: pgVersion, integrity: pgIntegrity }, postgresServer };
}

export async function runOAuthStoreConformanceV1(
  fixture: HostFixtureV1,
  opts: ConformanceOptionsV1 = {},
): Promise<ReceiptV1> {
  return runWithFixtures(fixture, loadFixtures(), opts);
}

/** Internal entry point allowing test-pg to exercise alternate frozen policy copies (not re-exported publicly). */
export async function runWithFixtures(
  fixture: HostFixtureV1,
  fixtures: LoadedFixturesV1,
  opts: ConformanceOptionsV1 = {},
): Promise<ReceiptV1> {
  const startedAt = new Date();
  const registry = new SecretRegistry();
  const prepared = prepare(fixture, fixtures.vectors, fixtures.policy, registry);
  const run = prepared.run;
  const selected = new Set<StepId>(opts.only ?? ALL_STEPS);
  const partial = opts.only !== undefined;
  prepared.facts.partialRun = partial;
  const state = preflight(fixture, fixtures, prepared.locks);
  const note = (line: string): void => {
    run.errors.push(line);
  };
  const cases: CaseReceiptV1[] = [];

  if (state.ok) {
    try {
      await checkPoolCapacity(fixture, fixtures.policy.racers + 2, fixtures.policy.checkTimeoutMs);
      for (const schema of [
        prepared.world.schemas.main,
        prepared.world.schemas.c9a,
        prepared.world.schemas.c9b,
        prepared.world.schemas.c9c,
      ]) {
        await fixture.schemas.create(schema);
      }
      const provisioned = await fixture.world.provision({
        runId: run.identity.runId,
        tenants: fixtures.vectors.world.tenants,
        workspaces: fixtures.vectors.world.workspaces,
        principals: fixtures.vectors.world.principals,
        clients: fixtures.vectors.world.clients.map((client) => ({
          alias: client.alias,
          redirectUri: client.redirectUri,
          auth: client.auth,
          ...(client.alias === "c-web" ? { secret: run.clientSecret } : {}),
        })),
      });
      run.identity.tenants = provisioned.tenants;
      run.identity.workspaces = provisioned.workspaces;
      run.identity.principals = provisioned.principals;
      run.identity.clients = provisioned.clients;
      const migrated = await run.fixture.migrate({ schema: prepared.world.schemas.main });
      if (!migrated.ok) throw new Error("migrate:" + migrated.error.code);
      prepared.world.migrationHead = migrated.value.applied.at(-1) ?? "";
      const booted = await run.fixture.boot({ schema: prepared.world.schemas.main, kek: "active" });
      if (!booted.ok) throw new Error("boot:" + booted.error.code);
      await booted.value.close();
      prepared.catalog = await catalogDigest(fixture.adminSql, prepared.world.schemas.main, prepared.world.schemas.main);
      const kekRef = await fixture.kek.provider.activeKeyRef();
      prepared.world.providerId = kekRef.providerId;
      run.recordKekVersion(kekRef.version);
      for (const material of fixture.kek.testMaterial()) registry.add("kek", material);
    } catch (error) {
      state.ok = false;
      state.detail = "setup";
      note("preflight: " + renderError(error));
    }
  }

  // §5.1 step 2 & 3: C1 → C8 on main schema, then C9 on scratch schemas.
  for (const definition of preRouteCases()) {
    if (!state.ok || !selected.has(definition.id)) {
      cases.push(notCovered(definition.id, definition.checks.map((check) => check.id)));
      continue;
    }
    const entry = await runCase(definition, run, fixtures.policy.checkTimeoutMs, note);
    cases.push(entry);
    opts.onStep?.({ id: definition.id, result: entry.result, checks: entry.checks, durationMs: entry.durationMs });
    for (const line of fixture.logs.drain()) run.capturedLogs.push(line);
  }

  // §5.1 step 4: R (route probes) when `routes` is present; otherwise `N-A`.
  let routeProbes: ReceiptDraftV1["routeProbes"];
  if (!fixture.routes) {
    routeProbes = { status: "N-A", reason: fixture.provenance.routesUnavailableReason ?? "routes" };
  } else if (!state.ok || !selected.has("R")) {
    routeProbes = {
      status: "covered",
      checks: ROUTE_PROBE_IDS.map((id) => ({ id, result: "not-covered" as const })),
    };
  } else {
    const probed = await runRouteProbes(run, fixture.routes, fixtures.policy.checkTimeoutMs);
    routeProbes = { status: "covered", checks: probed.checks };
    opts.onStep?.({
      id: "R",
      result: caseResult(probed.checks),
      checks: probed.checks,
      durationMs: probed.durationMs,
    });
    for (const line of fixture.logs.drain()) run.capturedLogs.push(line);
  }

  // §5.1 step 5: C10 runs last over everything captured since preflight (including R).
  if (!state.ok || !selected.has("C10")) {
    cases.push(notCovered("C10", caseC10.checks.map((check) => check.id)));
  } else {
    const entry = await runCase(caseC10, run, fixtures.policy.checkTimeoutMs, note);
    cases.push(entry);
    opts.onStep?.({ id: "C10", result: entry.result, checks: entry.checks, durationMs: entry.durationMs });
  }
  cases.sort((left, right) => CASE_STEP_IDS.indexOf(left.id) - CASE_STEP_IDS.indexOf(right.id));

  const draft: ReceiptDraftV1 = {
    suite: {
      name: SUITE_NAME,
      version: SUITE_VERSION,
      integrity: prepared.locks.suite?.integrity ?? "",
      fixtureDigest: fixtures.digest,
    },
    library: {
      name: fixture.packages.library,
      version: prepared.locks.library?.version ?? "",
      integrity: prepared.locks.library?.integrity ?? "",
    },
    upstream: fixture.provenance.upstream.map((entry) => ({ ...entry })),
    host: { id: fixture.host.id, repository: fixture.host.repo, sha: fixture.host.sha, dirty: fixture.host.dirty },
    peers: await peersOf(fixture),
    closure: {
      lockfileSha256: prepared.locks.lockfileSha256,
      lockfileVersion: prepared.locks.lockfileVersion,
      licenceVerdictRef: fixture.provenance.licenceVerdictRef,
    },
    schema: {
      names: [
        prepared.world.schemas.main,
        prepared.world.schemas.c9a,
        prepared.world.schemas.c9b,
        prepared.world.schemas.c9c,
        ...prepared.world.schemas.extra,
      ],
      migrationHead: prepared.world.migrationHead,
      catalogDigest: prepared.catalog,
    },
    policy: {
      accessTokenTtlSeconds: fixture.policy.accessTokenTtlSeconds,
      maxAccessTokenTtlSeconds: fixtures.policy.maxAccessTokenTtlSeconds,
      refreshTtlSeconds: fixture.policy.refreshTtlSeconds,
      authCodeTtlSeconds: fixture.policy.authCodeTtlSeconds,
      jwksPropagationSeconds: fixture.policy.jwksPropagationSeconds,
      verificationSkewSeconds: fixture.policy.verificationSkewSeconds,
      c2RaceLoserPolicy: fixtures.policy.c2RaceLoserPolicy,
      c3PartialWithdrawal: fixtures.policy.c3PartialWithdrawal,
    },
    kek: {
      providerId: prepared.world.providerId,
      versionsSeen: prepared.world.versionsSeen,
      recoverySource: "live-schema",
    },
    cases,
    routeProbes,
    startedAt: startedAt.toISOString(),
    finishedAt: new Date().toISOString(),
  };

  const sealed = sealAndRedact(draft, prepared.facts, registry);
  // §4.1: drop run schemas only when every executed step passed; keep them on failure for diagnosis.
  const allExecutedPassed =
    state.ok &&
    sealed.cases.filter((entry) => selected.has(entry.id)).every((entry) => entry.result === "pass") &&
    (sealed.routeProbes.status === "N-A" ||
      !selected.has("R") ||
      sealed.routeProbes.checks.every((check) => check.result === "pass"));
  if (allExecutedPassed) {
    for (const schema of run.allSchemas()) {
      await fixture.schemas.drop(schema).catch(() => undefined);
    }
  }
  const text = JSON.stringify(sealed, null, 2) + "\n";
  if (opts.writeReceiptPath) {
    mkdirSync(dirname(opts.writeReceiptPath), { recursive: true });
    writeFileSync(opts.writeReceiptPath, text);
  }
  return sealed;
}

/** Sets a string member addressed by a JSON pointer (RFC 6901) to `REDACTED`. */
function redactPointer(root: unknown, pointer: string): boolean {
  const segments = pointer
    .split("/")
    .slice(1)
    .map((segment) => segment.replace(/~1/g, "/").replace(/~0/g, "~"));
  if (segments.length === 0) return false;
  let current: unknown = root;
  for (let i = 0; i < segments.length - 1; i++) {
    if (current === null || typeof current !== "object") return false;
    current = (current as Record<string, unknown>)[segments[i]!];
  }
  if (current === null || typeof current !== "object") return false;
  const last = segments.at(-1)!;
  const container = current as Record<string, unknown>;
  if (typeof container[last] !== "string" || container[last] === "<redacted>") return false;
  container[last] = "<redacted>";
  return true;
}

/**
 * §5.1 step 6: builds the receipt, scans its serialised text, redacts every offending string
 * member and marks `c10.receipt` + `C10` fail (`receipt-redacted`), repeating until clean before
 * computing the final digest.
 */
export function sealAndRedact(draft: ReceiptDraftV1, facts: ReceiptFactsV1, registry: SecretRegistry): ReceiptV1 {
  const working: ReceiptDraftV1 = structuredClone(draft);
  const workingFacts: ReceiptFactsV1 = { ...facts };
  let receipt = buildReceipt(working, workingFacts);
  const maxPasses = 256;
  for (let pass = 0; pass < maxPasses; pass++) {
    const hits = registry.scanReceipt(receipt);
    if (hits.pointers.length === 0) return receipt;
    let changed = false;
    for (const pointer of hits.pointers) {
      if (redactPointer(working, pointer)) changed = true;
    }
    const c10 = working.cases.find((entry) => entry.id === "C10");
    if (c10) {
      const check = c10.checks.find((item) => item.id === "c10.receipt");
      if (check) {
        check.result = "fail";
        check.code = "secret-found";
      } else {
        c10.checks.push({ id: "c10.receipt", result: "fail", code: "secret-found" });
      }
      c10.result = "fail";
    }
    workingFacts.redacted = true;
    receipt = buildReceipt(working, workingFacts);
    if (!changed) break;
  }
  return receipt;
}
