/**
 * Minimal structured logger. Core never logs connection settings; callers must only pass
 * identifiers (cluster id, topic, group id) in `meta`.
 */
export interface NexusLogger {
  debug(message: string, meta?: Record<string, unknown>): void;
  info(message: string, meta?: Record<string, unknown>): void;
  warn(message: string, meta?: Record<string, unknown>): void;
  error(message: string, meta?: Record<string, unknown>): void;
}

const noop = (): void => undefined;

export const noopLogger: NexusLogger = { debug: noop, info: noop, warn: noop, error: noop };
