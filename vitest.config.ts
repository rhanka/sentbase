import { defineConfig } from "vitest/config";

export default defineConfig({
  envDir: false,
  resolve: { conditions: ["development", "node"] },
  ssr: { noExternal: ["@sentropic/opendb-cloudnative"], resolve: { conditions: ["development", "node"] } },
  test: {
    globals: true,
    include: ["tests/**/*.test.ts", "packages/*/test/**/*.test.ts"],
    passWithNoTests: false,
    pool: "forks",
    testTimeout: 30_000
  }
});
