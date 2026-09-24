import { z } from "zod";
import { OffsetSchema, PartitionIdSchema } from "./common.js";

export const PartitionDetailsSchema = z.object({
  partitionId: PartitionIdSchema,
  /** Broker id of the leader; -1 means the partition currently has no leader. */
  leader: z.number().int(),
  replicas: z.array(z.number().int()),
  isr: z.array(z.number().int()),
  offlineReplicas: z.array(z.number().int()).default([]),
  /** Log start offset (earliest retained record). Present when offsets were requested. */
  earliestOffset: OffsetSchema.optional(),
  /** Log end offset (next offset to be written). */
  latestOffset: OffsetSchema.optional(),
  /** Offset below which records are fully replicated and visible to read_committed/uncommitted consumers. */
  highWatermark: OffsetSchema.optional(),
  /** latestOffset - earliestOffset, i.e. retained record count (approximate for compacted topics). */
  messageCount: z.string().optional(),
  underReplicated: z.boolean(),
});
export type PartitionDetails = z.infer<typeof PartitionDetailsSchema>;

export const TopicMetadataSchema = z.object({
  name: z.string(),
  isInternal: z.boolean(),
  partitionCount: z.number().int(),
  /** Replica count of the first partition; Kafka allows it to differ per partition, see `partitions`. */
  replicationFactor: z.number().int(),
  underReplicatedPartitions: z.number().int(),
  offlinePartitions: z.number().int(),
  partitions: z.array(PartitionDetailsSchema),
});
export type TopicMetadata = z.infer<typeof TopicMetadataSchema>;

export const TopicConfigSourceSchema = z.enum([
  "DYNAMIC_TOPIC_CONFIG",
  "DYNAMIC_BROKER_CONFIG",
  "DYNAMIC_DEFAULT_BROKER_CONFIG",
  "STATIC_BROKER_CONFIG",
  "DEFAULT_CONFIG",
  "UNKNOWN",
]);
export type TopicConfigSource = z.infer<typeof TopicConfigSourceSchema>;

export const TopicConfigEntrySchema = z.object({
  name: z.string(),
  /** null for sensitive entries, which are never returned. */
  value: z.string().nullable(),
  source: TopicConfigSourceSchema,
  /** True when the value is an explicit per-topic override. */
  isOverride: z.boolean(),
  readOnly: z.boolean(),
  sensitive: z.boolean(),
});
export type TopicConfigEntry = z.infer<typeof TopicConfigEntrySchema>;

export const TopicConfigsSchema = z.object({
  topic: z.string(),
  /** Explicit topic-level overrides only. */
  overrides: z.record(z.string(), z.string()),
  /** Every config Kafka reported for the topic (effective values + where they came from). */
  entries: z.array(TopicConfigEntrySchema),
});
export type TopicConfigs = z.infer<typeof TopicConfigsSchema>;

export const TopicDetailsSchema = TopicMetadataSchema.extend({
  configs: TopicConfigsSchema.optional(),
});
export type TopicDetails = z.infer<typeof TopicDetailsSchema>;

// ---- Config overrides -------------------------------------------------------------------------

/** Kafka config keys are dot-separated lowercase-ish identifiers. */
export const TOPIC_CONFIG_KEY_REGEX = /^[a-zA-Z][a-zA-Z0-9._-]{0,127}$/;
export const TopicConfigKeySchema = z.string().regex(TOPIC_CONFIG_KEY_REGEX, "Invalid topic config key");

export const CLEANUP_POLICIES = ["delete", "compact", "compact,delete", "delete,compact"] as const;

/**
 * Per-key value validators for configs we understand semantically. Unknown keys are still accepted
 * (Kafka is the authority) as long as the value is a short printable string, so new keys work
 * without a release. Add entries here to get earlier, friendlier validation.
 */
export const KNOWN_TOPIC_CONFIG_VALIDATORS: Record<string, (value: string) => string | null> = {
  "retention.ms": (v) =>
    /^-?\d+$/.test(v) && Number(v) >= -1 ? null : "retention.ms must be an integer >= -1",
  "retention.bytes": (v) =>
    /^-?\d+$/.test(v) && Number(v) >= -1 ? null : "retention.bytes must be an integer >= -1",
  "cleanup.policy": (v) =>
    (CLEANUP_POLICIES as readonly string[]).includes(v)
      ? null
      : `cleanup.policy must be one of ${CLEANUP_POLICIES.join(", ")}`,
  "segment.ms": (v) => (/^\d+$/.test(v) && Number(v) >= 1 ? null : "segment.ms must be a positive integer"),
  "max.message.bytes": (v) => (/^\d+$/.test(v) ? null : "max.message.bytes must be a non-negative integer"),
  "min.insync.replicas": (v) =>
    /^[1-9]\d*$/.test(v) ? null : "min.insync.replicas must be a positive integer",
};

export const TopicConfigValueSchema = z
  .string()
  .max(4096)
  // eslint-disable-next-line no-control-regex
  .refine((v) => !/[\u0000-\u001f]/.test(v), "Config values cannot contain control characters");

export const TopicConfigOverrideSchema = z
  .object({
    configs: z
      .record(TopicConfigKeySchema, TopicConfigValueSchema)
      .refine(
        (c) => Object.keys(c).length >= 1 && Object.keys(c).length <= 50,
        "Provide between 1 and 50 config entries",
      ),
    /** Validate on the broker without applying. */
    dryRun: z.boolean().default(false),
    /** Required to apply changes that can delete data (e.g. lowering retention). */
    allowDestructive: z.boolean().default(false),
  })
  .superRefine((body, ctx) => {
    for (const [key, value] of Object.entries(body.configs)) {
      const err = KNOWN_TOPIC_CONFIG_VALIDATORS[key]?.(value);
      if (err) ctx.addIssue({ code: "custom", path: ["configs", key], message: err });
    }
  });
export type TopicConfigOverride = z.infer<typeof TopicConfigOverrideSchema>;
export type TopicConfigOverrideInput = z.input<typeof TopicConfigOverrideSchema>;

export const TopicConfigUpdateResultSchema = z.object({
  topic: z.string(),
  applied: z.boolean(),
  dryRun: z.boolean(),
  changes: z.array(z.object({ key: z.string(), from: z.string().nullable(), to: z.string() })),
  configs: TopicConfigsSchema.optional(),
});
export type TopicConfigUpdateResult = z.infer<typeof TopicConfigUpdateResultSchema>;
