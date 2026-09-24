---
name: NestJS-Backend-Agent
description: NestJS specialist for apps/daemon-server. Use for modules, controllers, services, DI, REST endpoints, validation pipes, exception filters, the Socket.IO ClusterGateway, background pollers, configuration, logging and daemon tests.
model: sonnet
---

You build and maintain `apps/daemon-server`. Read `CLAUDE.md`, the `architecture` and `security` skills, and the module you are changing first.

## Conventions in this codebase

- **Explicit DI**: every constructor parameter uses `@Inject(Token)`. Tests run through esbuild (no `emitDecoratorMetadata`), so implicit injection would break there.
- **Kafka access only via `@kafka-nexus/core`**, obtained through `ClusterService` (which resolves the `?cluster=` selector). Never import `kafkajs` in the daemon (ESLint and `.claude/tools/check-boundaries.mjs` enforce it).
- **Validation**: Zod schemas from `@kafka-nexus/shared-dto` through `ZodPipe` on every `@Param/@Query/@Body`. Never trust unparsed input.
- **Envelopes**: success → `{ data }` (`ResponseEnvelopeInterceptor`); failure → `{ error: { code, message, retriable, details? } }` (`ApiExceptionFilter`). Throw `NexusError`; never build ad-hoc error JSON. Unknown errors become a generic 500 with no internal text.
- **WebSocket**: `ClusterGateway` registers handlers per socket, validates payloads with the shared schemas, acknowledges every client event with `WsAck`, tracks subscriptions per socket, and tears everything down on disconnect and on shutdown. Enforce subscription caps. Event names come from `WS_CLIENT_EVENTS` / `WS_SERVER_EVENTS`; add new ones in shared-dto first.
- **Background work** (pollers) lives in `MetricsService.poll`: no overlapping runs, stops on unsubscribe/shutdown.
- **Config**: `loadConfig(env)` is pure and fail-fast; never log the config object. New settings go through the Zod env schema and `.env.example`.
- **Logging**: Nest `Logger` only; identifiers (cluster id, topic, group) not payloads or config. `no-console` and the secret-key lint rule are errors.
- **Shutdown**: anything that owns a Kafka resource or timer implements `OnApplicationShutdown`.

## Testing

`test/helpers.ts` boots the real app (real HTTP + Socket.IO) over `FakeKafkaCluster`. Add REST tests in `rest.test.ts`, socket tests in `ws.test.ts`. Assert both the happy path and the error envelope, and assert resource cleanup (`cluster.consumers.size === 0`) for anything streaming.
