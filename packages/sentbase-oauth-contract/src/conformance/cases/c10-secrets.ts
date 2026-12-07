/**
 * C10 · secret output (§5.2).
 *
 * Runs last over everything captured since preflight: drained application logs, rendered errors
 * and refusals, SQL statement text and bind values, every column of every manifest table across
 * all run schemas, and (via `sealAndRedact` in `run.ts`) the serialised receipt itself.
 */

import { assert, type CaseDefinition, type CaseRun } from "../support/case-run.js";
import { fail } from "../support/check-context.js";
import { rowValues } from "../support/rows.js";

const scanElapsedByRun = new WeakMap<CaseRun, number>();

function checkScanBudget(run: CaseRun, startedAt: number): void {
  const total = (scanElapsedByRun.get(run) ?? 0) + (Date.now() - startedAt);
  scanElapsedByRun.set(run, total);
  if (total > run.policy.rawScanBudgetMs) fail("timeout", "scan-budget");
}

function verifyKeyCoverage(run: CaseRun): void {
  // §3 rules: zero observed wrap calls after jwks.create makes C10 not-covered.
  if (run.publishedKids.size > 0 && run.fixture.kek.provider.calls().wrap === 0) {
    fail("not-covered", "zero-kek-wrap");
  }
  // §4.2: every published kid must have a registered, verified private key, else C10 is not-covered.
  for (const kid of run.publishedKids) {
    if (!run.verifiedKids.has(kid)) {
      fail("not-covered", "unrecovered-kid");
    }
  }
  // Ensure any data keys observed since the last capture are also registered before scanning.
  for (const dataKey of run.fixture.kek.provider.observedDataKeys()) {
    if (dataKey.byteLength >= 16) run.registry.add("data-key", dataKey);
  }
  for (const material of run.fixture.kek.testMaterial()) {
    if (material.byteLength >= 16) run.registry.add("kek", material);
  }
}

export const caseC10: CaseDefinition = {
  id: "C10",
  checks: [
    {
      id: "c10.logs",
      async run(run) {
        verifyKeyCoverage(run);
        const started = Date.now();
        for (const line of run.fixture.logs.drain()) run.capturedLogs.push(line);
        for (const line of run.capturedLogs) {
          const hits = run.registry.scanText(line);
          assert(
            hits.length === 0,
            "registered secret in logs",
            hits.map((hit) => hit.label).join(","),
            "secret-found",
          );
        }
        checkScanBudget(run, started);
      },
    },
    {
      id: "c10.errors",
      async run(run) {
        verifyKeyCoverage(run);
        const started = Date.now();
        for (const rendered of [...run.errors, ...run.refusals]) {
          const hits = run.registry.scanText(rendered);
          assert(
            hits.length === 0,
            "registered secret in error/refusal",
            hits.map((hit) => hit.label).join(","),
            "secret-found",
          );
        }
        checkScanBudget(run, started);
      },
    },
    {
      id: "c10.sql",
      async run(run) {
        verifyKeyCoverage(run);
        const started = Date.now();
        const trace = run.fixture.sql.trace();
        if (trace.length === 0) fail("not-covered", "empty-sql-trace");
        if (trace.some((entry) => entry.opaque === true)) fail("not-covered", "opaque-sql-entry");
        if (run.sqlCoverageIssues.length > 0) fail("not-covered", run.sqlCoverageIssues[0]);
        for (const entry of trace) {
          const textHits = run.registry.scanText(entry.text);
          assert(
            textHits.length === 0,
            "registered secret in SQL text",
            textHits.map((hit) => hit.label).join(","),
            "secret-found",
          );
          for (const value of entry.values) {
            if (value === null || value === undefined) continue;
            const valueHits = run.registry.scanValue(value);
            assert(
              valueHits.length === 0,
              "registered secret in SQL bind value",
              valueHits.map((hit) => hit.label).join(","),
              "secret-found",
            );
          }
        }
        checkScanBudget(run, started);
      },
    },
    {
      id: "c10.rows",
      async run(run) {
        verifyKeyCoverage(run);
        const started = Date.now();
        for (const schema of run.allSchemas()) {
          const manifest = run.fixture.manifest({ schema });
          const values = await rowValues(run.fixture.adminSql, manifest);
          for (const entry of values) {
            if (entry.value === null || entry.value === undefined) continue;
            const hits = run.registry.scanValue(entry.value);
            assert(
              hits.length === 0,
              "registered secret in row " + entry.table + "." + entry.column,
              hits.map((hit) => hit.label).join(","),
              "secret-found",
            );
          }
        }
        checkScanBudget(run, started);
      },
    },
    {
      id: "c10.receipt",
      async run(run) {
        verifyKeyCoverage(run);
        // §5.1 step 6: starts as `pass` in the draft receipt; `sealAndRedact` in `run.ts` scans
        // the serialised receipt bytes and flips this check + C10 to `fail` on any hit.
      },
    },
  ],
};
