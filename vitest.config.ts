import { defineConfig } from "vitest/config";

export default defineConfig({
  envDir: false,
  resolve: { conditions: ["@sentropic/source", "node"] },
  ssr: { noExternal: ["@sentropic/sentbase-cloudnative"], resolve: { conditions: ["@sentropic/source", "node"] } },
  test: {
    globals: true,
    include: ["tests/**/*.test.ts", "packages/*/test/**/*.test.ts"],
    passWithNoTests: false,
    pool: "forks",
    testTimeout: 30_000
  }
});
