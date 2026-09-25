import { z } from "zod";
import { ClusterIdSchema } from "./common.js";
import { ConnectionStateSchema } from "./cluster.js";

/** Successful REST responses are always wrapped: `{ "data": ... }`. Errors use `{ "error": ... }`. */
export interface ApiResponse<T> {
  data: T;
}

export const HealthStatusSchema = z.enum(["ok", "degraded", "down"]);

export type HealthStatus = z.infer<typeof HealthStatusSchema>;

export const HealthStatus = HealthStatusSchema.enum;

export const HealthResponseSchema = z.object({
  /** ok: every cluster reachable; degraded: some; down: none (or none configured). The daemon itself is up either way. */
  status: HealthStatusSchema,
  version: z.string(),
  uptimeSeconds: z.number(),
  clusters: z.array(z.object({ id: ClusterIdSchema, state: ConnectionStateSchema })),
});

export type HealthResponse = z.infer<typeof HealthResponseSchema>;

export const ClusterQuerySchema = z.object({ cluster: ClusterIdSchema.optional() });

export type ClusterQuery = z.infer<typeof ClusterQuerySchema>;

export const SchemaSubjectsSchema = z.object({ subjects: z.array(z.string()) });

export type SchemaSubjects = z.infer<typeof SchemaSubjectsSchema>;
