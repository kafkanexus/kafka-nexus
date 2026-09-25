import { z } from "zod";
import { ClusterIdSchema, OffsetSchema, PartitionIdSchema } from "./common.js";

/** Kafka keys/values/headers are bytes. Valid UTF-8 travels as text; everything else as base64. */
export const MessageDataSchema = z.object({
  encoding: z.enum(["utf8", "base64"]),
  data: z.string(),
  /** Size of the original bytes. */
  sizeBytes: z.number().int().min(0),
  /** True when `data` was cut at the server's per-message payload limit. */
  truncated: z.boolean().default(false),
});

export type MessageData = z.infer<typeof MessageDataSchema>;

export const MessageHeaderSchema = z.object({ key: z.string(), value: MessageDataSchema.nullable() });

export const MessageFormatSchema = z.enum(["json", "text", "binary", "empty"]);

export type MessageFormat = z.infer<typeof MessageFormatSchema>;

/** Result of decoding a Schema Registry-framed value (Avro / Protobuf / JSON Schema). */
export const DecodedValueSchema = z.object({
  format: z.enum(["avro", "protobuf", "json"]),
  schemaId: z.number().int(),
  /** Pretty JSON text of the decoded record. Absent when decoding failed. */
  json: z.string().optional(),
  /** Why decoding failed (schema unavailable, unsupported references, corrupt payload, ...). */
  error: z.string().optional(),
});

export type DecodedValue = z.infer<typeof DecodedValueSchema>;

export const KafkaMessagePayloadSchema = z.object({
  clusterId: ClusterIdSchema,
  topic: z.string(),
  partition: PartitionIdSchema,
  offset: OffsetSchema,
  /** ISO-8601 record timestamp (CreateTime or LogAppendTime, depending on topic config). */
  timestamp: z.string(),
  timestampMs: z.number(),
  key: MessageDataSchema.nullable(),
  value: MessageDataSchema.nullable(),
  headers: z.array(MessageHeaderSchema),
  /** Hint for the UI's renderer; computed by core, never trusted for security decisions. */
  valueFormat: MessageFormatSchema,
  /** Confluent wire-format schema id (magic byte 0 + 4-byte id), when the value carries one. */
  schemaId: z.number().int().optional(),
  /** Present when the value uses the Confluent wire format and a Schema Registry is configured. */
  decoded: DecodedValueSchema.optional(),
});

export type KafkaMessagePayload = z.infer<typeof KafkaMessagePayloadSchema>;
