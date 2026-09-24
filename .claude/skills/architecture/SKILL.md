---
name: architecture
description: Guardrails for changes that touch Kafka Nexus package boundaries or data flow (shared-dto contracts, core, daemon, web-ui, ui-components, VS Code extension, WebSocket events). Use before designing or implementing such a change and to decide whether an ADR entry is needed.
---

# Architecture Changes

**First read** `CLAUDE.md` (package map) and the "Architecture decisions" section of `README.md`. Code that contradicts a recorded decision is a bug or an unrecorded decision; find out which.

## Invariants (changing one needs a recorded decision)

- **Dependency direction** (enforced by ESLint `no-restricted-imports` and `node .claude/tools/check-boundaries.mjs`):
  `shared-dto → core → daemon-server`; `shared-dto → web-ui ← ui-components`; `shared-dto → vscode-extension`.
- **Kafka clients live only in `packages/core`.** No `kafkajs` in daemon, UI, DTO or extension. One Kafka client library, not two.
- **Contracts first.** A new endpoint/event/field starts as a Zod schema in `shared-dto`; core, daemon and clients consume it. Client-facing Kafka offsets are decimal strings.
- **The daemon is the only thing that talks to Kafka.** UI and extension talk to the daemon (REST for snapshots, Socket.IO for streams).
- **Credentials never cross the daemon boundary**: `ClusterConfig` (secrets) → `PublicClusterConfig` (safe). No secrets in DTOs, logs, WebSocket events or bundles.
- **Consistent envelopes**: REST `{ data }` / `{ error: { code, message, retriable, details? } }`; WebSocket events named by `WS_*_EVENTS`, client events acknowledged with `WsAck`.
- **Streams are bounded and owned**: every Kafka consumer is tied to a subscription, which is tied to a socket; disconnect ⇒ consumer closed. Client buffers are bounded.
- **ui-components is presentational**: no fetching, no sockets, props in / events out.

## Adding things

- New REST endpoint: schema in shared-dto → `AdminService`/core method (with `FakeKafkaCluster` support + unit test) → controller with `ZodPipe` → daemon test → `ApiClient` method + query hook.
- New WebSocket event: name + payload schema in `shared-dto/src/ws.ts` → gateway handler (validated, acked, torn down on disconnect) → `RealtimeClient` routing (validated) → hook.
- New error condition: add an `ErrorCode` + HTTP status in `shared-dto/src/errors.ts`, map it in `toNexusError`, cover it in `errors.test.ts`.

## Recording decisions

Add or update a bullet in README's **Architecture decisions** when you: add a package/boundary, change a guarantee (delivery, consistency, security posture), add a runtime dependency on a hot path, or reverse an earlier decision. Don't for refactors inside a boundary or bug fixes that restore documented behaviour.
