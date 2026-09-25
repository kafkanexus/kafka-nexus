import { z } from "zod";

/**
 * Stable, machine-readable error codes shared by core, daemon, WebSocket, React and VS Code.
 * Add codes here; never repurpose an existing one.
 */
export const ErrorCodeSchema = z.enum([
  "BROKER_UNAVAILABLE",
  "AUTHENTICATION_FAILED",
  "AUTHORIZATION_FAILED",
  "TIMEOUT",
  "INVALID_TOPIC",
  "TOPIC_NOT_FOUND",
  "GROUP_NOT_FOUND",
  "CLUSTER_NOT_FOUND",
  "INVALID_CONFIGURATION",
  "DESTRUCTIVE_CHANGE_REQUIRES_CONFIRMATION",
  "CONSUMER_DISCONNECTED",
  "MALFORMED_MESSAGE",
  "SCHEMA_REGISTRY_ERROR",
  "SCHEMA_REGISTRY_NOT_CONFIGURED",
  "VALIDATION_ERROR",
  "UNAUTHORIZED",
  "RATE_LIMITED",
  "NOT_FOUND",
  "FORBIDDEN",
  "READ_ONLY",
  "NOT_SUPPORTED",
  "TOPIC_ALREADY_EXISTS",
  "KAFKA_ERROR",
  "INTERNAL_ERROR",
]);

export type ErrorCode = z.infer<typeof ErrorCodeSchema>;

export const ApiErrorBodySchema = z.object({
  code: ErrorCodeSchema,
  message: z.string(),
  retriable: z.boolean().default(false),
  /** Non-sensitive diagnostic detail (Kafka error type, offending field paths, ...). */
  details: z.record(z.string(), z.unknown()).optional(),
});

export type ApiErrorBody = z.infer<typeof ApiErrorBodySchema>;

export const ApiErrorResponseSchema = z.object({ error: ApiErrorBodySchema });

export type ApiErrorResponse = z.infer<typeof ApiErrorResponseSchema>;

/** Suggested HTTP status per error code; the daemon uses this, other clients may use it for UX. */
export const ERROR_HTTP_STATUS: Record<ErrorCode, number> = {
  BROKER_UNAVAILABLE: 503,
  AUTHENTICATION_FAILED: 502,
  AUTHORIZATION_FAILED: 403,
  TIMEOUT: 504,
  INVALID_TOPIC: 400,
  TOPIC_NOT_FOUND: 404,
  GROUP_NOT_FOUND: 404,
  CLUSTER_NOT_FOUND: 404,
  INVALID_CONFIGURATION: 400,
  DESTRUCTIVE_CHANGE_REQUIRES_CONFIRMATION: 409,
  CONSUMER_DISCONNECTED: 502,
  MALFORMED_MESSAGE: 422,
  SCHEMA_REGISTRY_ERROR: 502,
  SCHEMA_REGISTRY_NOT_CONFIGURED: 404,
  VALIDATION_ERROR: 400,
  UNAUTHORIZED: 401,
  RATE_LIMITED: 429,
  NOT_FOUND: 404,
  FORBIDDEN: 403,
  READ_ONLY: 403,
  NOT_SUPPORTED: 501,
  TOPIC_ALREADY_EXISTS: 409,
  KAFKA_ERROR: 502,
  INTERNAL_ERROR: 500,
};
