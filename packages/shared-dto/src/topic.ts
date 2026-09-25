import { z } from "zod";
import { OffsetSchema, PartitionIdSchema, TopicNameSchema } from "./common.js";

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
      .refine((c) => Object.keys(c).length <= 50, "At most 50 config entries")
      .default({}),
    /** Remove these topic-level overrides so the broker default applies again. */
    reset: z.array(TopicConfigKeySchema).max(50).default([]),
    /** Validate on the broker without applying. */
    dryRun: z.boolean().default(false),
    /** Required to apply changes that can delete data (e.g. lowering retention). */
    allowDestructive: z.boolean().default(false),
  })
  .superRefine((body, ctx) => {
    if (Object.keys(body.configs).length + body.reset.length < 1) {
      ctx.addIssue({
        code: "custom",
        path: ["configs"],
        message: "Provide at least one config to set or reset",
      });
    }

    for (const key of body.reset) {
      if (key in body.configs)
        ctx.addIssue({ code: "custom", path: ["reset", key], message: "A key cannot be both set and reset" });
    }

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
  /** `to: null` means the override was removed (reset to the broker default). */
  changes: z.array(z.object({ key: z.string(), from: z.string().nullable(), to: z.string().nullable() })),
  configs: TopicConfigsSchema.optional(),
});

export type TopicConfigUpdateResult = z.infer<typeof TopicConfigUpdateResultSchema>;

// ---- Topic lifecycle ---------------------------------------------------------------------------

export const CreateTopicSchema = z.object({
  name: TopicNameSchema,
  partitions: z.number().int().min(1).max(10_000).default(1),
  replicationFactor: z.number().int().min(1).max(20).default(1),
  configs: z.record(TopicConfigKeySchema, TopicConfigValueSchema).default({}),
});

export type CreateTopic = z.infer<typeof CreateTopicSchema>;

export type CreateTopicInput = z.input<typeof CreateTopicSchema>;

/** Deleting a topic destroys its data: the caller must type the topic name back. */
export const DeleteTopicSchema = z.object({ confirmName: z.string() });

export type DeleteTopic = z.infer<typeof DeleteTopicSchema>;

export const IncreasePartitionsSchema = z.object({ totalCount: z.number().int().min(2).max(10_000) });

export type IncreasePartitions = z.infer<typeof IncreasePartitionsSchema>;

export const ReassignPartitionsSchema = z.object({
  partitions: z
    .array(
      z.object({
        partition: z.number().int().min(0),
        replicas: z.array(z.number().int().min(0)).min(1).max(20),
      }),
    )
    .min(1)
    .max(1000),
});

export type ReassignPartitions = z.infer<typeof ReassignPartitionsSchema>;

export const PartitionReassignmentSchema = z.object({
  topic: z.string(),
  partition: z.number().int(),
  replicas: z.array(z.number().int()),
  addingReplicas: z.array(z.number().int()),
  removingReplicas: z.array(z.number().int()),
});

export type PartitionReassignment = z.infer<typeof PartitionReassignmentSchema>;

// ---- Producing ---------------------------------------------------------------------------------

export const MAX_PRODUCE_BYTES = 1024 * 1024;

export const ProduceRequestSchema = z.object({
  key: z.string().nullable().optional(),
  value: z.string().nullable(),
  /** How `key`/`value` are encoded: plain UTF-8 text, or base64 for binary payloads. */
  encoding: z.enum(["utf8", "base64"]).default("utf8"),
  headers: z.record(z.string().min(1).max(256), z.string().max(8192)).default({}),
  partition: z.number().int().min(0).optional(),
});

export type ProduceRequest = z.infer<typeof ProduceRequestSchema>;

export type ProduceRequestInput = z.input<typeof ProduceRequestSchema>;

export const ProduceResultSchema = z.object({
  topic: z.string(),
  partition: z.number().int(),
  offset: z.string(),
  timestamp: z.string(),
  sizeBytes: z.number().int(),
});

export type ProduceResult = z.infer<typeof ProduceResultSchema>;

// ---- ACLs --------------------------------------------------------------------------------------

export const AclResourceTypeSchema = z.enum(["topic", "group", "cluster", "transactionalId"]);

export const AclPatternTypeSchema = z.enum(["literal", "prefixed"]);

export const AclOperationSchema = z.enum([
  "all",
  "read",
  "write",
  "create",
  "delete",
  "alter",
  "describe",
  "clusterAction",
  "describeConfigs",
  "alterConfigs",
  "idempotentWrite",
]);

export const AclPermissionSchema = z.enum(["allow", "deny"]);

export const AclEntrySchema = z.object({
  resourceType: AclResourceTypeSchema,
  resourceName: z.string().min(1).max(256),
  patternType: AclPatternTypeSchema.default("literal"),
  principal: z
    .string()
    .regex(/^[A-Za-z]+:.+$/, 'Principal must look like "User:alice"')
    .max(256),
  host: z.string().min(1).max(256).default("*"),
  operation: AclOperationSchema,
  permission: AclPermissionSchema,
});

export type AclEntry = z.infer<typeof AclEntrySchema>;

export type AclEntryInput = z.input<typeof AclEntrySchema>;

export const AclFilterSchema = z.object({
  resourceType: AclResourceTypeSchema.optional(),
  resourceName: z.string().max(256).optional(),
  principal: z.string().max(256).optional(),
});

export type AclFilter = z.infer<typeof AclFilterSchema>;
