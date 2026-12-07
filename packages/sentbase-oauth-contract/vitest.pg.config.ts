import { defineConfig } from "vitest/config";

/**
 * The model's own suite (§8). It runs against a pinned PostgreSQL container, never in the default
 * `make vitest` pass: the package suite is hermetic, and this one needs a server, a database and a
 * schema it may drop.
 *
 * `L03_PG_URL` names the server. Two workers at most, and no file parallelism across pg suites:
 * one container serves the whole run.
 */
export default defineConfig({
  root: new URL("../../", import.meta.url).pathname,
  envDir: false,
  resolve: { conditions: ["@sentropic/source", "node"] },
  test: {
    globals: true,
    include: ["packages/sentbase-oauth-contract/test-pg/**/*.test.ts"],
    passWithNoTests: false,
    pool: "forks",
    maxWorkers: 2,
    fileParallelism: false,
    testTimeout: 120_000,
    hookTimeout: 120_000,
  },
});
