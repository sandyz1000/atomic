import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    include: ["test/**/*.test.ts"],
    // The native addon registers classes per process environment; forked processes keep
    // each test file's binding isolated.
    pool: "forks",
    testTimeout: 30_000,
  },
});
