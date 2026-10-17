# Architecture

## The big picture

```mermaid
flowchart LR
  subgraph clients["Clients"]
    B["Browser dashboard<br/>(React)"]
    V["VS Code extension<br/>(same dashboard in a sandboxed webview)"]
    P["Prometheus / curl / scripts"]
  end
  subgraph daemon["Kafka Nexus daemon (NestJS)"]
    API["REST /api<br/>Socket.IO /ws<br/>/metrics"]
    CORE["@kafka-nexus/core<br/>KafkaClientManager · AdminService<br/>ConsumerService · ProducerService<br/>SchemaDecoder"]
  end
  K[(Kafka cluster(s))]
  SR[(Schema Registry)]
  B -- "HTTPS + WebSocket" --> API
  V -- "via extension host" --> API
  P --> API
  API --> CORE
  CORE -- "KafkaJS<br/>SASL / TLS" --> K
  CORE -- "HTTP" --> SR
```

One process, one port. The daemon is the **only** component that talks to Kafka. Clients only ever speak the daemon's API, and no credentials leave it.

## Packages and dependency rules

```mermaid
flowchart TD
  dto["@kafka-nexus/shared-dto<br/><i>Zod contracts, error codes, WS + webview protocols</i>"]
  core["@kafka-nexus/core<br/><i>all Kafka code (KafkaJS)</i>"]
  daemon["apps/daemon-server<br/><i>NestJS: REST, Socket.IO, auth, audit</i>"]
  ui["packages/ui-components<br/><i>presentational React</i>"]
  web["apps/web-ui<br/><i>dashboard</i>"]
  ext["apps/vscode-extension<br/><i>host + bridge</i>"]
  dto --> core --> daemon
  dto --> web
  ui --> web
  dto --> ui
  dto --> ext
```

| Package            | Responsibility                                                                                                                                                                                                                                                                     | May import                    |
| ------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------- |
| `shared-dto`       | Zod schemas and types for everything that crosses a boundary: cluster config (with a credential-free public projection), topics, partitions, consumer groups, messages, roles, audit entries, error codes, WebSocket events, the webview message protocol. No Kafka, no framework. | –                             |
| `core`             | **All** Kafka implementation: connection lifecycle, admin, consumption, production, Schema Registry, SASL/OAuth, error mapping, and an in-memory fake broker for tests (`@kafka-nexus/core/testing`).                                                                              | `shared-dto`, `kafkajs`       |
| `daemon-server`    | HTTP/WebSocket surface, auth and roles, audit, history collector, Prometheus, serving the dashboard.                                                                                                                                                                               | `core`, `shared-dto`          |
| `ui-components`    | Presentational components (tables, message viewer, indicators). No fetching. Consumed as source.                                                                                                                                                                                   | `shared-dto` (types)          |
| `web-ui`           | The dashboard. REST through React Query, realtime through a dedicated client, UI through components.                                                                                                                                                                               | `shared-dto`, `ui-components` |
| `vscode-extension` | Extension host and the postMessage bridge.                                                                                                                                                                                                                                         | `shared-dto`                  |
| `e2e`              | Playwright tests; seeds data through `core`. Nothing depends on it.                                                                                                                                                                                                                | `core`, `shared-dto`          |

These rules are **enforced**: ESLint `no-restricted-imports` blocks `kafkajs`/Nest/React imports in the wrong places, and `node .claude/tools/check-boundaries.mjs` (run in CI) checks the workspace dependency graph. Only `core` may depend on a Kafka client.

## A live tail, end to end

```mermaid
sequenceDiagram
  participant UI as Dashboard
  participant GW as ClusterGateway
  participant CS as ConsumerService
  participant K as Kafka
  UI->>GW: topic.subscribe {topic, start}
  GW->>GW: validate (Zod), check caps
  GW->>CS: tailMessages(topic, partition, limit, {start})
  CS->>K: read offsets, join ephemeral group<br/>(kafka-nexus-tail-uuid, autoCommit off)
  GW-->>UI: ack {ok, subscriptionId}
  loop while subscribed
    K-->>CS: records
    CS->>CS: encode (utf8/base64), decode via Schema Registry
    Note over CS: bounded queue: pause consumer when full,<br/>resume when drained
    CS-->>GW: MessageStream (async iterator)
    GW-->>UI: topic.message
  end
  UI->>GW: topic.unsubscribe  (or socket disconnects)
  GW->>CS: close()
  CS->>K: stop, leave group, delete group (retry)
```

Every Kafka consumer is owned by a subscription, which is owned by a socket. Disconnect, unsubscribe, shutdown, a client abort and a one-hour safety timer all funnel into the same idempotent `close()`.

## Design decisions

- **KafkaJS, one Kafka client.** Pure JavaScript, easy to embed and to fake in tests, sufficient for admin, consumption and production. Its limits are handled explicitly (below). `@kafka-nexus/core` is the only place that knows it exists; switching clients later touches one package.
- **Contracts first.** A new endpoint or event starts as a Zod schema in `shared-dto`. The daemon validates with it, the clients parse responses with it, and `docs/openapi.json` is generated from it, so the API reference cannot drift.
- **Offsets are strings in every DTO.** Kafka offsets are 64-bit; JSON numbers aren't.
- **Stable error codes** mapped from KafkaJS errors in exactly one place (`toNexusError`), with secrets scrubbed from messages.
- **Credentials never cross the daemon boundary.** `ClusterConfig` (with secrets) exists only in core/daemon memory; everything outward uses `PublicClusterConfig`.
- **Streams are bounded and owned** (see the diagram). Client buffers are bounded too.
- **Ephemeral consumer groups for tailing**, with auto-commit off, so inspecting a topic never moves any real group.
- **Auth is deliberately simple:** tokens compared by digest, three roles, enforced in one guard, with an optional read-only switch. No sessions, no database, nothing to migrate.
- **One image of the truth for packaging:** the Docker image installs the same tarball that `pnpm release:pack` produces.
- **The VS Code webview runs the real dashboard**, with only its data layer swapped for a postMessage bridge, so there is one UI to maintain and the webview can stay network-less.

## Kafka pitfalls we hit, and how they're handled

Found by running against real brokers (the fake broker now reproduces each one, so unit tests guard them). Read this before touching `packages/core`.

| Pitfall                                                            | What KafkaJS / Kafka does                                                                                                                                                                                                                                                               | What we do                                                                                                                                                                                                |
| ------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **AlterConfigs replaces all overrides**                            | Setting one topic config with the legacy API silently resets every key you didn't send.                                                                                                                                                                                                 | Read current overrides, send `current ∪ requested`. Refuse if sensitive overrides exist (they can't be read back).                                                                                        |
| **Consumer lag hides uncommitted partitions**                      | `OffsetFetch` returns only partitions with a commit.                                                                                                                                                                                                                                    | Include every partition of every topic the group committed to or is assigned.                                                                                                                             |
| **Shared clients get "poisoned"**                                  | `fetchTopicOffsets` (admin) and `send` (producer) add topics to the client's permanent metadata targets; delete one and every later call on that client fails.                                                                                                                          | Recycle the client and retry (`withAdmin`, producer retry loop).                                                                                                                                          |
| **Eventual consistency on multi-broker clusters**                  | After create / alter / delete, reads on another broker can still see the old state; `createTopics` also answers `false` for its _own_ retried request.                                                                                                                                  | Check existence up front; after writes, poll (bounded) until the change is visible.                                                                                                                       |
| **Config reads alternate between fresh and stale brokers (KRaft)** | Each `DescribeConfigs` goes to a random live broker (KRaft reports one as "controller"), so a fresh read can be followed by a stale one. Merging an edit against a stale read re-sent old values and reverted a change made a moment before (about 1 in 5 tries on a 3-broker cluster). | Remember the override set we last wrote per topic (30 s); re-read (bounded) until a broker agrees with it before merging or answering. If none does, someone else changed the topic and their state wins. |
| **New partitions have no leader for a moment**                     | Reading offsets straight after `createPartitions` fails with `NOT_LEADER_FOR_PARTITION`.                                                                                                                                                                                                | Wait (bounded) until the topic is fully readable.                                                                                                                                                         |
| **`deleteGroups` reports failure as a code, not an exception**     | `GROUP_NOT_EMPTY` right after a consumer leaves; a crashed process leaves the group behind.                                                                                                                                                                                             | Inspect the result and retry; a janitor sweeps orphaned tail groups.                                                                                                                                      |
| **Errors wrapped in `KafkaJSAggregateError`**                      | `createTopics` failures (authorization, replication factor…) hide inside `errors[]`.                                                                                                                                                                                                    | Look inside when mapping to error codes.                                                                                                                                                                  |
| **KafkaJS is CommonJS**                                            | Node's ESM loader can't see some of its named exports (`AclOperationTypes`, `ConfigResourceTypes`, …), so ESM consumers of core crashed.                                                                                                                                                | Local protocol constants, guarded by a test against KafkaJS's real values, plus smoke tests that load the built package in real Node ESM and CJS.                                                         |
| **Seek only works after the group join**                           | Starting a tail "N records back" must seek inside the `GROUP_JOIN` handler.                                                                                                                                                                                                             | Resolve start offsets first, seek in the handler; pause other partitions the same way.                                                                                                                    |

## Testing strategy

| Layer              | How                                                                            | Where                                  |
| ------------------ | ------------------------------------------------------------------------------ | -------------------------------------- |
| Unit / integration | Vitest against the in-memory fake broker (including the pitfalls above)        | every package                          |
| Contracts and docs | Route ↔ OpenAPI, env vars, error codes, links all cross-checked                | `apps/daemon-server/test/docs.test.ts` |
| Real Kafka         | Full suite against real brokers: plain, secured, multi-broker, Schema Registry | `.claude/tools/verify-*.mjs`           |
| Browser            | Playwright: dashboard, roles, the VS Code webview with its real CSP            | `e2e/`                                 |
| Packaging          | Install the tarballs (also offline) and the Docker image, then run them        | CI + `pnpm release:pack`               |

See [Development](development.md) for how to run each.
