/**
 * Kafka wire-protocol enum values that KafkaJS exposes as runtime exports.
 *
 * They are duplicated here on purpose: KafkaJS is CommonJS, and Node's ESM loader can only see a CJS module's
 * named exports that its lexer detects: `ConfigResourceTypes`, the ACL enums and `ResourcePatternTypes` are NOT
 * detected, so `import { AclOperationTypes } from "kafkajs"` crashes real ESM consumers of this package (bundlers
 * and Vitest hide it). The numbers are Kafka protocol constants and never change; `test/kafka-enums.test.ts`
 * asserts they still equal KafkaJS's own values.
 */
export const ConfigResourceTypes = { UNKNOWN: 0, TOPIC: 2, BROKER: 4, BROKER_LOGGER: 8 } as const;

export const AclResourceTypes = {
  UNKNOWN: 0,
  ANY: 1,
  TOPIC: 2,
  GROUP: 3,
  CLUSTER: 4,
  TRANSACTIONAL_ID: 5,
  DELEGATION_TOKEN: 6,
} as const;

export const ResourcePatternTypes = { UNKNOWN: 0, ANY: 1, MATCH: 2, LITERAL: 3, PREFIXED: 4 } as const;

export const AclOperationTypes = {
  UNKNOWN: 0,
  ANY: 1,
  ALL: 2,
  READ: 3,
  WRITE: 4,
  CREATE: 5,
  DELETE: 6,
  ALTER: 7,
  DESCRIBE: 8,
  CLUSTER_ACTION: 9,
  DESCRIBE_CONFIGS: 10,
  ALTER_CONFIGS: 11,
  IDEMPOTENT_WRITE: 12,
} as const;

export const AclPermissionTypes = { UNKNOWN: 0, ANY: 1, DENY: 2, ALLOW: 3 } as const;
