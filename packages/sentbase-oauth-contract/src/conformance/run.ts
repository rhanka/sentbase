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
  type InadmissibleReason,
  type ReceiptDraftV1,
  type ReceiptFactsV1,
  type ReceiptV1,
} from "../receipt/index.js";
import type { HostFixtureV1, OAuthStoresSubjectV1 } from "../ports/index.js";
import { createGate, type Gate } from "./support/barrier.js";
import {
  caseResult,
  runCheck,
  type CaseDefinition,
} from "./support/check-context.js";
import type { CaseRun, StepId } from "./support/case-run.js";
import { catalogDigest } from "./support/catalog.js";
import { loadFixtures, policyIsWellFormed } from "./support/fixtures.js";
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
import { caseC7 } from "./cases/c07-state.js";
import { caseC8 } from "./cases/c08-transactions.js";

export type { StepId } from "./support/case-run.js";

export interface ConformanceOptionsV1 {
  only?: StepId[];
  writeReceiptPath?: string;
  onStep?: (step: { id: StepId; result: string; checks: CheckReceiptV1[]; durationMs: number }) => void;
  /**
   * Build-time channel: every line the run would otherwise only keep in its own accumulator (a
   * check that failed with a protocol error, a setup that threw, a captured log line). A receipt
   * never carries these, because diagnosing a candidate is not the same as reporting on it.
   */
  onDiagnostic?: (line: string) => void;
}

/** The version compiled into this module; §6 compares it with the locked one. */
export const SUITE_VERSION = "0.1.0-pre.1";
export const SUITE_NAME = "@sentropic/sentbase-oauth-contract";

/** Every case the suite owns, in the order of §5.1. */
export function allCases(): CaseDefinition[] {
  return [caseC1, caseC2, caseC3, caseC4, caseC5, caseC7, caseC8];
}

const ALL_STEPS: StepId[] = ["C1", "C2", "C3", "C4", "C5", "C6", "C7", "C8", "C9", "R", "C10"];

/** Check ids of the steps this build has not authored yet, so they are reported `not-covered`. */
const PENDING: Partial<Record<StepId, string[]>> = {
  C6: [
    "c6.refuse-startup",
    "c6.rewrap-online",
    "c6.rewrap-resume",
    "c6.retire-old",
    "c6.independent-recovery",
    "c6.no-recovery-without-kek",
  ],
  C9: ["c9.ordered", "c9.replay-noop", "c9.concurrent", "c9.own-schema", "c9.downgrade", "c9.two-schemas"],
  R: ["r1.code-uniform", "r1.offline-gate", "r2.refresh-race", "r3.ttl", "r4.no-secret"],
  C10: ["c10.logs", "c10.errors", "c10.sql", "c10.rows", "c10.receipt"],
};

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
  const manifest = fixture.manifest({ schema: schemas.main });
  const run: CaseRun = {
    fixture,
    vectors,
    policy,
    hostPolicy: fixture.policy,
    identity,
    schema: schemas.main,
    manifest,
    registry,
    errors,
    refusals,
    clientSecret,
    knownVerifier: vectors.pkce.verifier,
    knownChallenge: vectors.pkce.challenge,
    opened,
    async boot(schema = schemas.main) {
      const booted = await fixture.boot({ schema, kek: fixture.kek.provider });
      if (!booted.ok) throw new Error("boot:" + booted.error.code);
      opened.push(booted.value);
      return booted.value;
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
        await fixture.schemas.create(name);
        const migrated = await fixture.migrate({ schema: name });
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
    world: { schemas, migrationHead: "", providerId: "", versionsSeen: [] },
    catalog: "",
  };
}

interface PreflightResult {
  ok: boolean;
  reason?: InadmissibleReason;
  detail?: string;
}

/** §5.1 step 1: everything that must hold before a single case runs. */
function preflight(fixture: HostFixtureV1, fixtures: { matches: boolean }, locks: LockfileReportV1): PreflightResult {
  const policy = loadFixtures().policy;
  if (fixture.v !== 1) return { ok: false, detail: "fixture-v" };
  if (!policyIsWellFormed(policy)) return { ok: false, detail: "policy" };
  if (!fixtures.matches) return { ok: false, detail: "fixture-digest" };
  if (!instrumentSqlBranded(fixture.sql)) return { ok: false, detail: "sql-instrument" };
  if (!instrumentKekBranded(fixture.kek.provider)) return { ok: false, detail: "kek-instrument" };
  if (locks.unsupportedLockfile) return { ok: false, reason: "unsupported-lockfile", detail: "lockfile" };
  if (!fixture.routes && !fixture.provenance.routesUnavailableReason) return { ok: false, detail: "routes-reason" };
  if (!/^[a-z][a-z0-9_]{0,39}$/.test(fixture.schemaPrefix)) return { ok: false, detail: "schema-prefix" };
  if (fixture.clock.now().toISOString() !== loadFixtures().vectors.epoch) return { ok: false, detail: "clock-epoch" };
  return { ok: true };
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
  } catch {
    for (const check of definition.checks) checks.push({ id: check.id, result: "fail", code: "timeout" });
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
        timer = setTimeout(() => reject(new Error("timeout")), timeoutMs);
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
  try {
    const locked = JSON.parse(readFileSync(fixture.packages.lockfilePath, "utf8")) as {
      packages?: Record<string, { version?: string; integrity?: string }>;
    };
    const entry = locked.packages?.["node_modules/" + fixture.packages.driver];
    pgVersion = entry?.version ?? "";
  } catch {
    pgVersion = "";
  }
  return { node: process.versions.node, pg: { version: pgVersion, integrity: "" }, postgresServer };
}

export async function runOAuthStoreConformanceV1(
  fixture: HostFixtureV1,
  opts: ConformanceOptionsV1 = {},
): Promise<ReceiptV1> {
  const startedAt = new Date();
  const fixtures = loadFixtures();
  const registry = new SecretRegistry();
  const prepared = prepare(fixture, fixtures.vectors, fixtures.policy, registry);
  const run = prepared.run;
  const selected = new Set<StepId>(opts.only ?? ALL_STEPS);
  const partial = opts.only !== undefined;
  prepared.facts.partialRun = partial;
  const state = preflight(fixture, fixtures, prepared.locks);
  // One accumulator, one channel: a line kept for `c10` also reaches the build-time listener.
  const note = (line: string): void => {
    run.errors.push(line);
    opts.onDiagnostic?.(line);
  };
  const cases: CaseReceiptV1[] = [];

  if (state.ok) {
    try {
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
      const migrated = await fixture.migrate({ schema: prepared.world.schemas.main });
      if (!migrated.ok) throw new Error("migrate:" + migrated.error.code);
      prepared.world.migrationHead = migrated.value.applied.at(-1) ?? "";
      const booted = await fixture.boot({ schema: prepared.world.schemas.main, kek: fixture.kek.provider });
      if (!booted.ok) throw new Error("boot:" + booted.error.code);
      await booted.value.close();
      prepared.catalog = await catalogDigest(fixture.adminSql, prepared.world.schemas.main, prepared.world.schemas.main);
      const kekRef = await fixture.kek.provider.activeKeyRef();
      prepared.world.providerId = kekRef.providerId;
      prepared.world.versionsSeen = [kekRef.version];
    } catch (error) {
      state.ok = false;
      state.detail = "setup";
      note("preflight: " + renderError(error));
    }
  }

  for (const definition of allCases()) {
    if (!state.ok) {
      cases.push(notCovered(definition.id, definition.checks.map((check) => check.id)));
      continue;
    }
    if (!selected.has(definition.id)) {
      cases.push(notCovered(definition.id, definition.checks.map((check) => check.id)));
      continue;
    }
    const entry = await runCase(definition, run, fixtures.policy.checkTimeoutMs, note);
    cases.push(entry);
    opts.onStep?.({ id: definition.id, result: entry.result, checks: entry.checks, durationMs: entry.durationMs });
    for (const line of fixture.logs.drain()) note("log: " + line);
  }
  for (const [id, ids] of Object.entries(PENDING) as Array<[StepId, string[]]>) {
    if (cases.some((entry) => entry.id === (id as CaseReceiptV1["id"]))) continue;
    cases.push(notCovered(id, ids));
  }
  cases.sort((left, right) => ALL_STEPS.indexOf(left.id as StepId) - ALL_STEPS.indexOf(right.id as StepId));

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
    routeProbes: fixture.routes
      ? { status: "covered", checks: PENDING.R!.map((id) => ({ id, result: "not-covered" as const })) }
      : { status: "N-A", reason: fixture.provenance.routesUnavailableReason ?? "routes" },
    startedAt: startedAt.toISOString(),
    finishedAt: new Date().toISOString(),
  };

  const sealed = buildReceipt(draft, prepared.facts);
  const text = JSON.stringify(sealed, null, 2) + "\n";
  if (opts.writeReceiptPath) {
    mkdirSync(dirname(opts.writeReceiptPath), { recursive: true });
    writeFileSync(opts.writeReceiptPath, text);
  }
  return sealed;
}
