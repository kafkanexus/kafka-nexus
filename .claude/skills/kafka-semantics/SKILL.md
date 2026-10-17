---
name: kafka-semantics
description: Kafka correctness reference for Kafka Nexus (offsets, ISR/replication, lag, config alteration, ephemeral consumers, Schema Registry wire format, error mapping). Use when writing or reviewing anything in packages/core or any Kafka-facing contract.
---

# Kafka semantics used in this codebase

## Cluster & topics

- **Leader `-1`** = partition offline (no leader). **Under-replicated** = `isr.length < replicas.length`. Show them separately.
- `replicationFactor` in `TopicMetadata` is the first partition's replica count; per-partition arrays are authoritative.
- Internal topics start with `__` (e.g. `__consumer_offsets`, `__transaction_state`).
- **Offsets are 64-bit**: DTOs carry them as decimal strings; use `BigInt` for arithmetic. `low` = log start, `high` = log end (next offset). Retained count ≈ `high − low` (approximate for compacted topics).

## Configs

- KafkaJS exposes only legacy **AlterConfigs**, which **replaces all topic overrides**. `AdminService.updateTopicConfigs` reads current overrides and sends current ∪ requested (and refuses if sensitive overrides exist because they can't be read back). `validateOnly` = dry run.
- `configSource` 1 = `DYNAMIC_TOPIC_CONFIG` (an explicit topic override); 5 = `DEFAULT_CONFIG`. Sensitive values are returned as null.
- Data-affecting changes: lower `retention.ms`/`retention.bytes`, retention < 60 s, any `cleanup.policy` change ⇒ require `allowDestructive`.
- `cleanup.policy` values: `delete`, `compact`, `compact,delete` (order-insensitive when comparing).

## Consumer groups & lag

- `lag = logEnd − committed`; never-committed partitions count from the log start; clamp at 0.
- `OffsetFetch` for an unknown group returns empty (no error) → check `describeGroups` state (`Dead` ⇒ not found).
- Member assignments arrive as the consumer-protocol `MemberAssignment` blob: int16 version, array of (string topic, int32[] partitions), userData.

## Tailing (live consumption)

- Ephemeral group `kafka-nexus-tail-<uuid>`, `autoCommit: false`, group deleted on close. Never reuse a real group id.
- Start positions: latest (default), earliest, or last-N per partition by seeking to `max(low, high − N)` **inside the `GROUP_JOIN` handler** (KafkaJS requires seek after join).
- A single partition is tailed by pausing the others on join (KafkaJS can't assign manually) and filtering defensively.
- Backpressure = `consumer.pause/resume` with a bounded queue; an in-flight batch may overshoot slightly, so a hard cap drops oldest and counts `dropped`.

## Real-broker pitfalls (each has a regression test)

- **Shared client poisoning:** admin `fetchTopicOffsets` and producer `send` add topics to the client's permanent metadata targets; once a topic is deleted every later call fails. `KafkaClientManager.withAdmin` and the producer retry loop recycle the client on `UNKNOWN_TOPIC_OR_PARTITION`.
- **Eventual consistency (multi-broker):** after create / alter / delete other brokers still serve the old state; `createTopics` returns `false` for its own retried request. Check existence first; poll (bounded) until visible (`untilReadable`, `readTopicConfigs`; delete waits for the listing).
- **Non-monotonic config reads (KRaft):** KafkaJS sends every `DescribeConfigs`/`AlterConfigs` to the metadata "controller", which a KRaft broker reports as a _random_ live broker, so a fresh read can be followed by a stale one. Never merge against a single read: `AdminService` remembers its last written override set per topic (`CONFIG_WRITE_MEMORY_MS`) and `readTopicConfigs` re-reads until a broker agrees. The fake's `laggingBrokerReads` reproduces it.
- **Leader-election window:** offsets right after `createPartitions` give `NOT_LEADER_FOR_PARTITION`; wait until readable.
- **`deleteGroups` returns codes** (`GROUP_NOT_EMPTY` = 68 right after LeaveGroup): inspect and retry; sweep orphaned `kafka-nexus-tail-*` groups (member-less and not owned by a live stream).
- **`KafkaJSAggregateError.errors[]`** holds the real protocol errors from `createTopics`.
- **CJS/ESM:** import enums from `src/kafka-enums.ts`, never by name from `kafkajs` (Node's ESM loader can't see them).

## Payloads

- Key/value/header bytes → UTF-8 text when valid, else base64; truncated at a per-message cap (flag `truncated`). Never throw on a bad record.
- **Confluent wire format**: byte 0 = `0x00`, bytes 1–4 = big-endian schema id → `schemaId`. `SchemaDecoder` (`packages/core/src/schema-decoder.ts`) decodes Avro, Protobuf (message-index path after the schema id) and JSON Schema payloads with schemas fetched from the registry, compiled once per id; it never throws (failures become `{ error }`).

## Errors (`toNexusError`)

Connection/`NumBrokersAvailable` → `BROKER_UNAVAILABLE`; SASL failures → `AUTHENTICATION_FAILED`; `*_AUTHORIZATION_FAILED` → `AUTHORIZATION_FAILED`; `UNKNOWN_TOPIC_OR_PARTITION` → `TOPIC_NOT_FOUND`; request timeouts → `TIMEOUT`; `INVALID_CONFIG` → `INVALID_CONFIGURATION`; registry problems → `SCHEMA_REGISTRY_ERROR`.
