import type { ApiErrorBody } from "@kafka-nexus/shared-dto";
import { DaemonError } from "./daemon-client";

/** Anything thrown while serving the webview becomes a safe, structured error (no stack traces or internals). */
export function toApiError(err: unknown): ApiErrorBody {
  if (err instanceof DaemonError) return err.body;
  return {
    code: "INTERNAL_ERROR",
    message: "Unexpected error in the Kafka Nexus extension",
    retriable: false,
  };
}
