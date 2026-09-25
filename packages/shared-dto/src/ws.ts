import { z } from "zod";
import { ApiErrorBodySchema } from "./errors.js";
import { ClusterIdSchema, ConsumerGroupIdSchema, PartitionIdSchema, TopicNameSchema } from "./common.js";
import { ClusterStatusSchema } from "./cluster.js";
import { ConsumerGroupLagSchema } from "./consumer-group.js";
import { KafkaMessagePayloadSchema } from "./message.js";

/** Namespace + path the daemon serves Socket.IO on. */
export const WS_NAMESPACE = "/ws";

/** Client → server events (each is acknowledged with a {@link WsAck}). */
export const WS_CLIENT_EVENTS = {
  topicSubscribe: "topic.subscribe",
  topicUnsubscribe: "topic.unsubscribe",
  lagSubscribe: "consumer.lag.subscribe",
  lagUnsubscribe: "consumer.lag.unsubscribe",
  clusterSubscribe: "cluster.subscribe",
  clusterUnsubscribe: "cluster.unsubscribe",
} as const;

/** Server → client events. */
export const WS_SERVER_EVENTS = {
  topicMessage: "topic.message",
  topicEnded: "topic.ended",
  consumerLag: "consumer.lag",
  clusterStatus: "cluster.status",
  error: "nexus.error",
} as const;

export const TailStartSchema = z.discriminatedUnion("type", [
  z.object({ type: z.literal("latest") }),
  z.object({ type: z.literal("earliest") }),
  /** Start `count` records before the current end of each partition (like `tail -n`). */
  z.object({ type: z.literal("last"), count: z.number().int().min(1).max(10_000) }),
]);

export type TailStart = z.infer<typeof TailStartSchema>;

export const TopicSubscribeSchema = z.object({
  cluster: ClusterIdSchema.optional(),
  topic: TopicNameSchema,
  partition: PartitionIdSchema.optional(),
  /** Stop after this many records; omit to stream until unsubscribed. */
  limit: z.number().int().min(1).max(1_000_000).optional(),
  start: TailStartSchema.default({ type: "latest" }),
});

export type TopicSubscribe = z.infer<typeof TopicSubscribeSchema>;

export type TopicSubscribeInput = z.input<typeof TopicSubscribeSchema>;

export const SubscriptionRefSchema = z.object({ subscriptionId: z.string().min(1).max(64) });

export type SubscriptionRef = z.infer<typeof SubscriptionRefSchema>;

export const LagSubscribeSchema = z.object({
  cluster: ClusterIdSchema.optional(),
  groupId: ConsumerGroupIdSchema,
  intervalMs: z.number().int().min(1000).max(60_000).default(5000),
});

export type LagSubscribe = z.infer<typeof LagSubscribeSchema>;

export type LagSubscribeInput = z.input<typeof LagSubscribeSchema>;

export const ClusterSubscribeSchema = z.object({
  cluster: ClusterIdSchema.optional(),
  intervalMs: z.number().int().min(1000).max(60_000).default(5000),
});

export type ClusterSubscribe = z.infer<typeof ClusterSubscribeSchema>;

export type ClusterSubscribeInput = z.input<typeof ClusterSubscribeSchema>;

export type WsAck<T = Record<string, never>> =
  ({ ok: true } & T) | { ok: false; error: z.infer<typeof ApiErrorBodySchema> };

// ---- Server → client payloads -------------------------------------------------------------------

export const TopicMessageEventSchema = z.object({
  subscriptionId: z.string(),
  message: KafkaMessagePayloadSchema,
});

export type TopicMessageEvent = z.infer<typeof TopicMessageEventSchema>;

export const TopicEndReasonSchema = z.enum(["limit_reached", "unsubscribed", "error"]);

export type TopicEndReason = z.infer<typeof TopicEndReasonSchema>;

export const TopicEndReason = TopicEndReasonSchema.enum;

export const TopicEndedEventSchema = z.object({
  subscriptionId: z.string(),
  reason: TopicEndReasonSchema,
  delivered: z.number().int(),
});

export type TopicEndedEvent = z.infer<typeof TopicEndedEventSchema>;

export const ConsumerLagEventSchema = z.object({
  subscriptionId: z.string(),
  clusterId: ClusterIdSchema,
  lag: ConsumerGroupLagSchema,
});

export type ConsumerLagEvent = z.infer<typeof ConsumerLagEventSchema>;

export const ClusterStatusEventSchema = z.object({
  subscriptionId: z.string(),
  status: ClusterStatusSchema,
});

export type ClusterStatusEvent = z.infer<typeof ClusterStatusEventSchema>;

export const NexusErrorEventSchema = z.object({
  subscriptionId: z.string().optional(),
  error: ApiErrorBodySchema,
});

export type NexusErrorEvent = z.infer<typeof NexusErrorEventSchema>;

/** Realtime link state as seen by a client (browser or webview): the socket lifecycle, not a Kafka concept. */
export const LinkStatusSchema = z.enum(["connecting", "connected", "reconnecting", "disconnected"]);

export type LinkStatus = z.infer<typeof LinkStatusSchema>;

export const LinkStatus = LinkStatusSchema.enum;
