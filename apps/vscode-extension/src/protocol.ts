import { z } from "zod";
import {
  ClusterIdSchema,
  TopicNameSchema,
  TopicSubscribeSchema,
  type ApiErrorBody,
  type KafkaMessagePayload,
} from "@kafka-nexus/shared-dto";

/**
 * Message protocol between the extension host and the webview. The webview is treated as untrusted:
 * every inbound message is validated, and only allow-listed read operations are proxied to the daemon.
 * The transport is deliberately generic so the React app can later run inside the webview by
 * implementing its data layer over this same protocol.
 */

const Cluster = ClusterIdSchema.optional();

export const WebviewRequestSchema = z.discriminatedUnion("method", [
  z.object({ method: z.literal("health") }),
  z.object({ method: z.literal("clusters") }),
  z.object({ method: z.literal("topics"), cluster: Cluster }),
  z.object({ method: z.literal("topic"), name: TopicNameSchema, cluster: Cluster }),
  z.object({ method: z.literal("topicConfigs"), name: TopicNameSchema, cluster: Cluster }),
  z.object({ method: z.literal("consumerGroups"), cluster: Cluster }),
]);
export type WebviewRequest = z.infer<typeof WebviewRequestSchema>;

export const WebviewToHostSchema = z.discriminatedUnion("type", [
  z.object({ type: z.literal("ready") }),
  z.object({ type: z.literal("request"), id: z.number().int().min(0), request: WebviewRequestSchema }),
  z.object({ type: z.literal("tail.start"), id: z.string().min(1).max(64), params: TopicSubscribeSchema }),
  z.object({ type: z.literal("tail.stop"), id: z.string().min(1).max(64) }),
]);
export type WebviewToHost = z.infer<typeof WebviewToHostSchema>;

export type ConnectionState = "connecting" | "connected" | "reconnecting" | "disconnected";

export type HostToWebview =
  | { type: "response"; id: number; ok: true; data: unknown }
  | { type: "response"; id: number; ok: false; error: ApiErrorBody }
  | { type: "connection"; state: ConnectionState; message?: string }
  | { type: "tail.message"; id: string; message: KafkaMessagePayload }
  | { type: "tail.ended"; id: string; reason: string }
  | { type: "tail.error"; id: string; error: ApiErrorBody };
