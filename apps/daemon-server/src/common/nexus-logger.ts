import { Logger } from "@nestjs/common";
import { redactSecrets } from "@kafka-nexus/shared-dto";
import type { NexusLogger } from "@kafka-nexus/core";

/** Adapts Nest's Logger to core's logger, redacting metadata as a second line of defense. */
export function createNexusLogger(context: string): NexusLogger {
  const logger = new Logger(context);

  const fmt = (message: string, meta?: Record<string, unknown>) =>
    meta ? `${message} ${JSON.stringify(redactSecrets(meta))}` : message;

  return {
    debug: (m, meta) => logger.debug(fmt(m, meta)),
    info: (m, meta) => logger.log(fmt(m, meta)),
    warn: (m, meta) => logger.warn(fmt(m, meta)),
    error: (m, meta) => logger.error(fmt(m, meta)),
  };
}
