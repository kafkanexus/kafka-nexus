import "reflect-metadata";
import { existsSync } from "node:fs";
import { resolve } from "node:path";
import { Logger } from "@nestjs/common";
import { createApp } from "./bootstrap";
import { ConfigError, loadConfig } from "./config/config";

function loadDotEnv(): void {
  // Repo-root .env (when run via pnpm from apps/daemon-server) or ./.env. Real env vars win.
  for (const p of [resolve(process.cwd(), "../../.env"), resolve(process.cwd(), ".env")]) {
    if (existsSync(p)) {
      process.loadEnvFile(p);
      return;
    }
  }
}

async function main(): Promise<void> {
  loadDotEnv();
  const logger = new Logger("Bootstrap");
  const config = loadConfig();
  const app = await createApp({ config });
  await app.listen(config.port, config.host);
  logger.log(
    `Kafka Nexus daemon listening on http://${config.host}:${config.port} (clusters: ${config.clusters.map((c) => c.id).join(", ")})`,
  );
  if (!config.apiToken && !["127.0.0.1", "localhost", "::1"].includes(config.host)) {
    logger.warn("Listening on a non-loopback address WITHOUT NEXUS_API_TOKEN: the API is unauthenticated.");
  }
}

main().catch((err: unknown) => {
  // Config errors are already sanitized; anything else is logged by name/message only.
  const message =
    err instanceof ConfigError
      ? err.message
      : err instanceof Error
        ? `${err.name}: ${err.message}`
        : "unknown error";
  new Logger("Bootstrap").error(`Failed to start: ${message}`);
  process.exit(1);
});
