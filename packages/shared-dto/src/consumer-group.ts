import { z } from "zod";
import { ConsumerGroupIdSchema, OffsetSchema, PartitionIdSchema } from "./common.js";

/**
 * Group states as reported by the broker. The wire value stays a free string (brokers and future Kafka versions
 * may add states); these are the ones the platform reasons about.
 */
export const ConsumerGroupState = {
  Stable: "Stable",
  Empty: "Empty",
  Dead: "Dead",
  PreparingRebalance: "PreparingRebalance",
  CompletingRebalance: "CompletingRebalance",
} as const;

export const ConsumerGroupSummarySchema = z.object({
  groupId: ConsumerGroupIdSchema.or(z.string()),
  protocolType: z.string(),
  state: z.string().optional(),
});

export type ConsumerGroupSummary = z.infer<typeof ConsumerGroupSummarySchema>;

export const ConsumerGroupMemberSchema = z.object({
  memberId: z.string(),
  clientId: z.string(),
  clientHost: z.string(),
  assignments: z.array(z.object({ topic: z.string(), partitions: z.array(z.number().int()) })),
});

export const PartitionLagSchema = z.object({
  topic: z.string(),
  partition: PartitionIdSchema,
  /** null when the group has never committed for this partition. */
  committedOffset: OffsetSchema.nullable(),
  logEndOffset: OffsetSchema,
  /** logEndOffset - committedOffset (or - logStartOffset when nothing is committed). */
  lag: z.number(),
});

export type PartitionLag = z.infer<typeof PartitionLagSchema>;

export const ConsumerGroupLagSchema = z.object({
  groupId: z.string(),
  totalLag: z.number(),
  topics: z.array(z.object({ topic: z.string(), lag: z.number() })),
  partitions: z.array(PartitionLagSchema),
  checkedAt: z.string(),
});

export type ConsumerGroupLag = z.infer<typeof ConsumerGroupLagSchema>;

export const ConsumerGroupDetailsSchema = z.object({
  groupId: z.string(),
  state: z.string(),
  protocolType: z.string(),
  protocol: z.string(),
  members: z.array(ConsumerGroupMemberSchema),
  lag: ConsumerGroupLagSchema.optional(),
});

export type ConsumerGroupDetails = z.infer<typeof ConsumerGroupDetailsSchema>;
