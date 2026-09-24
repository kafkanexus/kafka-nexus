import { defineConfig } from "@playwright/test";

/**
 * Browser end-to-end tests. They need a REAL Kafka (docker compose -f docker-compose.dev.yml up -d, or set
 * KAFKA_BROKERS) and a built repo (pnpm build). Daemons are started by the tests themselves (support/stack.ts).
 */
export default defineConfig({
  testDir: "./tests",
  timeout: 90_000,
  expect: { timeout: 10_000 },
  fullyParallel: false,
  workers: 1, // tests share one Kafka and start their own daemons on fixed ports
  reporter: process.env.CI ? [["list"], ["github"]] : "list",
  use: { viewport: { width: 1360, height: 860 }, trace: "retain-on-failure", screenshot: "only-on-failure" },
  outputDir: "./test-results",
});
