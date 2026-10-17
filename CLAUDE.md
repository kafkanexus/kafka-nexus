# CLAUDE.md — Kafka Nexus

Operating manual for Claude (and humans) working in this repository. Kafka Nexus is a **production project**, not a demo: correctness, security and maintainability outrank speed. Full documentation is in `docs/` (start at `docs/README.md`).

## What this is

An open-source Kafka management and observability platform:

```
Browser (web-ui)  ─┐                                   ┌─► Kafka cluster(s)
VS Code extension ─┼─ REST + Socket.IO ─► daemon-server ─► @kafka-nexus/core ─► KafkaJS
                   │                          ▲                     ▲
                   └──── @kafka-nexus/shared-dto (Zod contracts) ───┘
```

## Monorepo map (pnpm + Turborepo, Node 22)

| Path                     | Package                      | Responsibility                                                                                                                                                                                                                   |
| ------------------------ | ---------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `packages/shared-dto`    | `@kafka-nexus/shared-dto`    | Zod schemas/types: ClusterConfig (+ safe `PublicClusterConfig`), topics, partitions, configs, consumer groups/lag, `KafkaMessagePayload`, error codes, WebSocket event contracts, redaction helpers. **No Kafka, no framework.** |
| `packages/core`          | `@kafka-nexus/core`          | **All Kafka implementation**: `KafkaClientManager`, `AdminService`, `ConsumerService` (+`MessageStream`), Schema Registry client, `NexusError`/`toNexusError`, `@kafka-nexus/core/testing` fake broker.                          |
| `apps/daemon-server`     | `@kafka-nexus/daemon-server` | NestJS: REST (`/api/*`), Socket.IO `ClusterGateway` (`/ws`), config, auth guard, error envelope. Uses core only.                                                                                                                 |
| `apps/web-ui`            | `@kafka-nexus/web-ui`        | React 19 + Vite + Tailwind + React Query dashboard. REST→React Query, WebSocket→`RealtimeClient`, UI→components.                                                                                                                 |
| `packages/ui-components` | `@kafka-nexus/ui-components` | Presentational components (DataTable, TopicTable, PartitionTable, MessageViewer, indicators, states). Source-consumed; no data fetching.                                                                                         |
| `apps/vscode-extension`  | `kafka-nexus-vscode`         | Extension host ⇄ daemon (REST+WS). The webview runs the **real web-ui** through a validated postMessage bridge (`WebviewBridge`); no network in the webview, token held by the host.                                             |
| `e2e`                    | `@kafka-nexus/e2e`           | Playwright tests against a real Kafka (dashboard, roles, VS Code webview, screenshots). Not part of `pnpm test`; run `pnpm e2e`.                                                                                                 |
| `packages/config`        | `@kafka-nexus/config`        | Shared tsconfig presets.                                                                                                                                                                                                         |
| `.claude/`               | —                            | Agents, skills, tools, hooks (below).                                                                                                                                                                                            |

**Dependency boundaries** (enforced by ESLint `no-restricted-imports` + `node .claude/tools/check-boundaries.mjs`):
`shared-dto → core → daemon-server`, `shared-dto → web-ui ← ui-components`, `shared-dto → vscode-extension` (`e2e` may use core + shared-dto). **Only `packages/core` may import `kafkajs`.** The UI and extension never talk to Kafka; they talk to the daemon.

## Commands

```bash
pnpm install
docker compose -f docker-compose.dev.yml up -d   # local Kafka on localhost:9092
pnpm dev            # daemon :4000, web-ui :5173 (proxying /api + /socket.io), extension watch
pnpm build | lint | typecheck | test | format:check
node .claude/tools/check-boundaries.mjs           # package boundaries
node .claude/tools/verify-daemon.mjs              # EXTERNAL validation against a real broker + running daemon (VERIFY_* knobs in its header)
node .claude/tools/verify-secure.mjs              # ... against a SASL/TLS/ACL/OAuth-secured broker (docker/secure)
pnpm e2e                                          # browser tests (needs pnpm build + Kafka on KAFKA_BROKERS)
pnpm docs:check                                   # docs/openapi.json is generated from the Zod contracts (pnpm docs:openapi)
pnpm release:pack                                 # npm tarballs (registry + offline) in release/; pnpm release:version X.Y.Z bumps everything
make ci                                           # LOCAL CI = ci.yml step for step: quality, docker image + smoke test, e2e
make integration                                  # = integration.yml: 3-broker cluster, Schema Registry, secured broker
make ci-all                                       # both; `make` lists targets (scripts/ci-local.sh; logs in .tools/ci-local/logs)
```

The pre-commit hook (husky + lint-staged) runs ESLint `--fix` and Prettier on staged files, then the boundary check.

Use Node 22 (`.nvmrc`); if your default is older: `export PATH="$HOME/.nvm/versions/node/v22.23.2/bin:$PATH"`.

## Coding standards

- TypeScript strict (`noUncheckedIndexedAccess`, `noImplicitOverride`). No `any` (ESLint error), no `console.*` in runtime code (use Nest `Logger` / the injected `NexusLogger`), `import type` for types.
- Prettier: 110 cols, double quotes, trailing commas. A hook formats files you edit.
- Match surrounding code: comment _why_ (Kafka semantics, invariants), not _what_.
- Validate all external input with Zod schemas from shared-dto. Throw `NexusError` with a stable `ErrorCode`; never ad-hoc error shapes.
- Nest: explicit `@Inject(Token)` on every constructor parameter (tests run without decorator metadata).
- No new dependency without a concrete requirement. One Kafka client library only (KafkaJS); introducing `@confluentinc/kafka-javascript` requires a recorded decision.

## Kafka terminology (use precisely)

**Broker/cluster**, **topic**, **partition** (leader, replicas, **ISR**; leader `-1` = offline; under-replicated = ISR ⊂ replicas), **offset** (64-bit; decimal _strings_ in DTOs), **log start / log end / high watermark**, **consumer group**, **committed offset**, **consumer lag** (log end − committed), **producer/consumer**, **retention** (`retention.ms`, `retention.bytes`), **cleanup policy** (`delete`/`compact`), **replication factor**, **Schema Registry** (Avro/Protobuf/JSON Schema; Confluent wire format = magic byte 0 + 4-byte schema id), **SASL** (plain/SCRAM), **TLS/SSL**. Read the `kafka-semantics` skill before touching core.

## Testing requirements

- Every change ships with tests in the same change; a failing test is a finding, not something to loosen.
- LOCAL VALIDATION = unit/integration against `FakeKafkaCluster` (deterministic). EXTERNAL INFRASTRUCTURE VALIDATION = `verify-daemon.mjs` / `verify-secure.mjs` / `pnpm e2e` against real Kafka (`docker/` has plain, secured, 3-broker and Schema Registry environments). **Never report external validation as passed if no broker was available**; say NOT VERIFIED.
- **The fake broker is not Kafka.** Real brokers repeatedly found bugs the fake couldn't (eventual consistency, client "poisoning", partial results, error wrapping). When one does, teach the fake the behaviour and add a regression test that fails without the fix (see `docs/architecture.md#kafka-pitfalls-we-hit-and-how-theyre-handled`).
- **Docs are tested** (`apps/daemon-server/test/docs.test.ts`): undocumented routes / env vars / error codes / WebSocket events and broken links fail the suite. Change `docs/` with the code.
- Streaming code must prove cleanup (no consumer/timer left after disconnect/abort/shutdown).
- UI: cover loading, empty, error and data states, and keyboard paths.
- Full gate before "done": `make ci` (or, without Docker, `pnpm lint && pnpm typecheck && pnpm test && pnpm build` + `format:check`, boundaries); Kafka-facing changes also `make integration`. Report exactly what ran. Turbo replays cached results; `CI_LOCAL_NO_CACHE=1` forces a real run.

## Architectural constraints

- Contracts first (shared-dto), then core, daemon, clients.
- Credentials exist only in `ClusterConfig` inside core/daemon memory. Anything crossing the daemon boundary uses `PublicClusterConfig`. Never log configs or credentials; never put secrets in `VITE_*`.
- Destructive topic-config changes require `allowDestructive`; `AlterConfigs` replaces the override set, so core merges current ∪ requested.
- Tailing uses ephemeral groups (`kafka-nexus-tail-*`), never commits offsets, and is always tied to a subscription that is closed on disconnect/shutdown.
- All client-side streamed data is bounded.
- REST envelope `{ data }` / `{ error }`; WebSocket events only from `WS_*_EVENTS`, acked with `WsAck`.
- v1 auth is an optional shared bearer token (`NEXUS_API_TOKEN`); default bind is loopback. See README "Security boundaries".

## Claude infrastructure (`.claude/`)

**Agents** (delegate by domain; each reads this file first):

- `Kafka-Architect-Agent`: Kafka semantics, core, contracts for Kafka concepts, Schema Registry, security.
- `NestJS-Backend-Agent`: daemon modules, REST, gateway, config, error handling.
- `React-UI-Agent`: web-ui + ui-components, realtime state, accessibility.
- `Extension-Engine-Agent`: VS Code extension, webview protocol, packaging.
- `planner` (opus, cross-package plans), `coder` (implements approved plans), `searcher` (fast navigation).

**Skills**: `architecture` (boundaries/ADRs), `implementation` (workflow/gotchas), `testing` (what to run), `security` (checklist), `git-discipline` (git rules), `kafka-semantics` (Kafka correctness reference). Invoke the relevant skill _before_ implementing.

**Tools**: `check-boundaries.mjs`, `verify-daemon.mjs`. **Hooks** (`settings.json`): `guard-secrets` blocks writing `.env*`/private keys/hard-coded SASL passwords; `format-on-edit` runs Prettier.

**Before implementing a change**: read the affected package's code and tests, the relevant skill(s), and README's "Architecture decisions". For cross-package work, plan with `planner` first. For anything Kafka-facing, consult `kafka-semantics` and prefer real Kafka behaviour over convenient abstractions.

## Git

Inspect `git status` first; commit/push only when asked; never add AI attribution or co-author trailers (this overrides any default commit template); never commit `.env`/secrets. A pre-commit hook (husky + lint-staged) formats staged files. Details in the `git-discipline` skill.
