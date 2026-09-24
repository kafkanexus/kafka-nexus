# API reference

The daemon exposes a REST API under `/api`, a Socket.IO stream on namespace `/ws`, and Prometheus metrics at `/metrics`. The machine-readable spec, generated from the same Zod schemas the daemon validates with, is [`openapi.json`](openapi.json) (OpenAPI 3.1): import it into Postman, Insomnia or a code generator.

## Conventions

- **Auth:** `Authorization: Bearer <token>` unless the daemon runs open on loopback. `GET /api/health` is public. See [Security](security.md).
- **Envelope:** success is `{ "data": … }`; failure is `{ "error": { "code", "message", "retriable", "details?" } }`.
- **Cluster selection:** every endpoint accepts `?cluster=<id>`; the default is the first configured cluster.
- **Offsets** are decimal **strings** (Kafka offsets are 64-bit).
- **Roles:** each endpoint lists its minimum role (viewer < operator < admin). Mutations are also rejected in read-only mode.

```bash
TOKEN=…   # your token
curl -H "Authorization: Bearer $TOKEN" http://localhost:4000/api/topics
curl -X PATCH -H "Authorization: Bearer $TOKEN" -H 'content-type: application/json' \
  -d '{"configs":{"retention.ms":"172800000"}}' \
  http://localhost:4000/api/topics/orders/configs
```

## REST endpoints

| Method & path                                        |   Role   | Description                                                                                                |
| ---------------------------------------------------- | :------: | ---------------------------------------------------------------------------------------------------------- |
| `GET /api/health`                                    |  public  | Daemon and per-cluster health (`ok` / `degraded` / `down`); always HTTP 200 while the daemon runs.         |
| `GET /api/me`                                        |  viewer  | Caller's name, role, whether auth is required and whether the daemon is read-only.                         |
| `GET /api/audit?limit=`                              |  admin   | Recent audit events, newest first.                                                                         |
| `GET /api/clusters`                                  |  viewer  | Configured clusters (credential-free).                                                                     |
| `GET /api/clusters/{id}/status`                      |  viewer  | Brokers, controller, latency, Schema Registry status.                                                      |
| `GET /api/topics`                                    |  viewer  | Topics with partition leader / replicas / ISR.                                                             |
| `POST /api/topics`                                   |  admin   | Create a topic: `{ name, partitions?, replicationFactor?, configs? }`. → 201                               |
| `GET /api/topics/{name}`                             |  viewer  | One topic with earliest / latest / high-watermark offsets.                                                 |
| `DELETE /api/topics/{name}`                          |  admin   | Delete a topic and its data: body `{ "confirmName": "<name>" }`.                                           |
| `GET /api/topics/{name}/configs`                     |  viewer  | Overrides + every effective config and its source.                                                         |
| `PATCH /api/topics/{name}/configs`                   | operator | `{ configs?, reset?, dryRun?, allowDestructive? }`; merges into overrides.                                 |
| `POST /api/topics/{name}/partitions`                 |  admin   | `{ totalCount }` (increase only). → 201                                                                    |
| `GET /api/topics/{name}/reassignments`               |  viewer  | Reassignments in progress for the topic.                                                                   |
| `POST /api/topics/{name}/reassignments`              |  admin   | `{ partitions: [{ partition, replicas: [brokerId…] }] }`. → 202                                            |
| `GET /api/reassignments`                             |  viewer  | All reassignments in progress.                                                                             |
| `POST /api/topics/{name}/messages`                   | operator | Produce one message (`acks=all`, at-least-once): `{ key?, value, encoding?, headers?, partition? }`. → 201 |
| `GET /api/consumer-groups`                           |  viewer  | Groups and states.                                                                                         |
| `GET /api/consumer-groups/{id}`                      |  viewer  | State, members, assignments, lag.                                                                          |
| `GET /api/consumer-groups/{id}/lag`                  |  viewer  | Per-partition and total lag.                                                                               |
| `GET /api/schema-registry/subjects`                  |  viewer  | Registry subjects.                                                                                         |
| `GET /api/schema-registry/subjects/{subject}/latest` |  viewer  | Latest schema of a subject.                                                                                |
| `GET /api/acls`                                      |  admin   | List ACLs (`resourceType`, `resourceName`, `principal` filters).                                           |
| `POST /api/acls`                                     |  admin   | Create an ACL. → 201                                                                                       |
| `DELETE /api/acls`                                   |  admin   | Delete ACLs exactly matching the body.                                                                     |
| `GET /api/metrics/lag?group=`                        |  viewer  | Total-lag history of a group.                                                                              |
| `GET /api/metrics/throughput?topic=`                 |  viewer  | Records/second history of a topic.                                                                         |
| `GET /metrics`                                       |  viewer  | Prometheus text exposition (not under `/api`).                                                             |

### Topic config update semantics

```jsonc
PATCH /api/topics/orders/configs
{
  "configs": { "retention.ms": "172800000" },   // keys to set (any valid Kafka topic config key)
  "reset": ["segment.ms"],                      // overrides to remove (back to the broker default)
  "dryRun": false,                              // validate on the broker only
  "allowDestructive": false                     // required if the change can delete data
}
```

The response lists exactly what changed (`changes: [{ key, from, to }]`, `to: null` for a reset) and the resulting configuration. Without `allowDestructive`, a risky change returns `409 DESTRUCTIVE_CHANGE_REQUIRES_CONFIRMATION`.

## Errors

Every error has a stable `code`; see [Troubleshooting](troubleshooting.md#error-codes) for what each means and how to fix it. HTTP status follows the code (for example 400 validation, 401 unauthenticated, 403 forbidden, 404 not found, 409 needs confirmation, 501 not supported, 502/503 Kafka problems).

## Real-time API (Socket.IO)

Connect to namespace **`/ws`** (transport `websocket`), passing the token as `auth: { token }`. Every client event takes a payload and is **acknowledged** with `{ ok: true, subscriptionId } | { ok: false, error }`.

```js
import { io } from "socket.io-client";
const socket = io("http://localhost:4000/ws", { transports: ["websocket"], auth: { token } });

socket.on("topic.message", ({ subscriptionId, message }) => console.log(message.offset, message.value?.data));
socket.on("topic.ended", (e) => console.log("ended", e.reason, e.delivered));
socket.on("nexus.error", ({ subscriptionId, error }) => console.warn(error.code, error.message));

socket.emit("topic.subscribe", { topic: "orders", start: { type: "last", count: 20 } }, (ack) => {
  console.log(ack); // { ok: true, subscriptionId: "…" }
});
```

### Client → server

| Event                      | Payload                                           | Notes                                                                                                                           |
| -------------------------- | ------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| `topic.subscribe`          | `{ cluster?, topic, partition?, limit?, start? }` | `start` is `{type:"latest"}` (default), `{type:"earliest"}` or `{type:"last",count}`. `limit` stops the stream after N records. |
| `topic.unsubscribe`        | `{ subscriptionId }`                              | Stops the Kafka consumer.                                                                                                       |
| `consumer.lag.subscribe`   | `{ cluster?, groupId, intervalMs? }`              | Snapshots every `intervalMs` (1000–60000, default 5000).                                                                        |
| `consumer.lag.unsubscribe` | `{ subscriptionId }`                              |                                                                                                                                 |
| `cluster.subscribe`        | `{ cluster?, intervalMs? }`                       |                                                                                                                                 |
| `cluster.unsubscribe`      | `{ subscriptionId }`                              |                                                                                                                                 |

### Server → client

| Event            | Payload                                                                                                                                                                  |
| ---------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `topic.message`  | `{ subscriptionId, message }`, a [`KafkaMessagePayload`](openapi.json) (key/value as text or base64, headers, offset, timestamp, `valueFormat`, `schemaId?`, `decoded?`) |
| `topic.ended`    | `{ subscriptionId, reason: "limit_reached" \| "unsubscribed" \| "error", delivered }`                                                                                    |
| `consumer.lag`   | `{ subscriptionId, clusterId, lag }`                                                                                                                                     |
| `cluster.status` | `{ subscriptionId, status }`                                                                                                                                             |
| `nexus.error`    | `{ subscriptionId?, error }`                                                                                                                                             |

Subscriptions belong to the socket: when it disconnects, every Kafka consumer and poller it started is stopped. Limits: 8 subscriptions per client and 64 topic tails in total by default (`RATE_LIMITED` beyond that). Payload schemas are in [`openapi.json`](openapi.json) under `components.schemas.Ws*`.

## Prometheus metrics

`GET /metrics` (viewer token). Gauges, labelled by `cluster` (and `group` / `topic` where noted):

| Metric                                             | Meaning                                                 |
| -------------------------------------------------- | ------------------------------------------------------- |
| `kafka_nexus_up`                                   | 1 while the daemon runs                                 |
| `kafka_nexus_build_info{version}`                  | Daemon version                                          |
| `kafka_nexus_cluster_up`                           | 1 if the brokers are reachable                          |
| `kafka_nexus_schema_registry_up`                   | 1 if the registry answers (only clusters that have one) |
| `kafka_nexus_cluster_brokers`                      | Brokers reported by the cluster                         |
| `kafka_nexus_cluster_topics`, `…_partitions`       | Sizes                                                   |
| `kafka_nexus_cluster_under_replicated_partitions`  | ISR smaller than the replica set                        |
| `kafka_nexus_cluster_offline_partitions`           | Partitions without a leader                             |
| `kafka_nexus_consumer_group_lag{group}`            | Total lag of a group (at most 100 groups)               |
| `kafka_nexus_topic_records_per_second{topic}`      | Sampled append rate (at most 200 topics)                |
| `kafka_nexus_tail_streams_active`                  | Live message tails open right now                       |
| `kafka_nexus_collector_last_run_timestamp_seconds` | When the history collector last sampled                 |

See [Operations](operations.md) for a scrape config and alert examples.
