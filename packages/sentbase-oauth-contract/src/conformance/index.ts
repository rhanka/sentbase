/**
 * The public entry point of `./conformance` (§2).
 *
 * One function owns the run: it fixes the order of the steps, so a host cannot register cases one
 * by one and cannot skip the ones that are inconvenient. `opts.only` exists for the lot-by-lot
 * build and produces an inadmissible receipt (`partial-run`).
 */

export { instrumentSql } from "./support/instrument-sql.js";
export { instrumentKek } from "./support/instrument-kek.js";
export { runOAuthStoreConformanceV1 } from "./run.js";
export type { ConformanceOptionsV1, StepId } from "./run.js";
export { verifyRestoredCopyRecoveryV1 } from "./drill.js";
export type { RecoveryDrillReceiptV1, RestoredCopyDrillV1 } from "./drill.js";
