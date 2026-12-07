/**
 * Compile-only assignability assertion (§3): a `pg.Pool` is a `SqlPort` and a `pg.PoolClient` is
 * a `SqlClientPort`, against the locked `@types/pg`. Nothing here runs against a database.
 *
 * `pg` and `@types/pg` belong to the repository root (§10: no new dependency). This file lives
 * under `test-pg/`, which is never packed and never type-checked by the package's own
 * `tsconfig.json`; it is type-checked by the root `check:ts` project.
 */

import type { SqlClientPort, SqlPort } from "../src/ports/index.js";
import type { Pool, PoolClient } from "pg";

/** Compile-time: the structural ports accept a `pg.Pool`. */
export const poolAsSqlPort: SqlPort = {} as Pool;
export const clientAsSqlClientPort: SqlClientPort = {} as PoolClient;

/** Compile-time: the pinned fields of the locked driver surface. */
export const poolMethods: Pick<Pool, "query" | "connect"> = {} as Pool;

const _assignable = { poolAsSqlPort, clientAsSqlClientPort, poolMethods };
export default _assignable;
