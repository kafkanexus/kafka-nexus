import { z } from "zod";

/** Kafka topic names: 1-249 chars of [a-zA-Z0-9._-], and never "." or "..". */
export const TOPIC_NAME_REGEX = /^[a-zA-Z0-9._-]{1,249}$/;

export const TopicNameSchema = z
  .string()
  .regex(TOPIC_NAME_REGEX, "Topic names must be 1-249 characters of [a-zA-Z0-9._-]")
  .refine((n) => n !== "." && n !== "..", 'Topic name cannot be "." or ".."');

/** Cluster identifiers are used in URLs and WebSocket rooms, so keep them conservative. */
export const ClusterIdSchema = z
  .string()
  .regex(/^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$/, "Cluster ids must be 1-64 characters of [a-zA-Z0-9_.-]");

export const ConsumerGroupIdSchema = z
  .string()
  .regex(/^[a-zA-Z0-9._-]{1,255}$/, "Consumer group ids must be 1-255 characters of [a-zA-Z0-9._-]");

/** Kafka offsets are 64-bit; they travel as decimal strings to avoid precision loss in JSON/JS. */
export const OffsetSchema = z.string().regex(/^-?\d+$/, "Offsets are decimal integer strings");

export const PartitionIdSchema = z.number().int().min(0).max(2_147_483_647);

/** Coerces query-string numbers ("3") for REST input while staying strict for real numbers. */
export const QueryIntSchema = z.coerce.number().int();
