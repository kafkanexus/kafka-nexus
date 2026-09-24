# Kafka Nexus

Open-source Kafka management and observability platform: a NestJS daemon, a React dashboard, a VS Code extension, and a shared Kafka SDK, in one pnpm + Turborepo monorepo.

- Browse clusters, topics, partitions (leader / replicas / ISR / offsets) and consumer groups with lag
- Read and update topic configuration safely (retention, cleanup policy, any valid key)
- Tail live messages over WebSocket with bounded buffers and real backpressure
- Cluster health, Schema Registry status, SASL/TLS support
- The UI and daemon never share Kafka implementation details: all Kafka code lives in `@kafka-nexus/core`

## Architecture

```
┌────────────────────┐   ┌──────────────────────────┐
│ web-ui (React)     │   │ VS Code extension        │
│ React Query + WS   │   │ host ⇄ postMessage ⇄ view│
└─────────┬──────────┘   └────────────┬─────────────┘
          │        REST (/api)  +  Socket.IO (/ws)
          └──────────────┬────────────┘
                ┌────────▼─────────┐
                │  daemon-server   │  NestJS: validation, envelopes, auth guard, ClusterGateway
                └────────┬─────────┘
                ┌────────▼─────────┐
                │  core            │  KafkaClientManager · AdminService · ConsumerService · Schema Registry
                └────────┬─────────┘
                         │ KafkaJS                       shared-dto (Zod contracts) is used by all layers
                    Kafka cluster(s)
```

| Path                     | Package                      | Purpose                                                                                                                                                                                             |
| ------------------------ | ---------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `packages/shared-dto`    | `@kafka-nexus/shared-dto`    | Zod schemas + types: `ClusterConfig`/`PublicClusterConfig`, `TopicMetadata`, `PartitionDetails`, `TopicConfigOverride`, `KafkaMessagePayload`, consumer-group/lag, error codes, WebSocket contracts |
| `packages/core`          | `@kafka-nexus/core`          | `KafkaClientManager`, `AdminService`, `ConsumerService`, Schema Registry client, structured errors, in-memory fake broker (`@kafka-nexus/core/testing`)                                             |
| `apps/daemon-server`     | `@kafka-nexus/daemon-server` | REST + Socket.IO API over core                                                                                                                                                                      |
| `apps/web-ui`            | `@kafka-nexus/web-ui`        | Browser dashboard (React 19, Vite, Tailwind, React Query)                                                                                                                                           |
| `packages/ui-components` | `@kafka-nexus/ui-components` | Reusable presentational components                                                                                                                                                                  |
| `apps/vscode-extension`  | `kafka-nexus-vscode`         | VS Code integration                                                                                                                                                                                 |
| `packages/config`        | `@kafka-nexus/config`        | Shared tsconfig presets                                                                                                                                                                             |
| `.claude/`, `CLAUDE.md`  |                              | Claude Code agents, skills, tools, hooks                                                                                                                                                            |

**Dependency rules** (enforced by ESLint and `pnpm check:boundaries`): `shared-dto → core → daemon-server`; `shared-dto → web-ui ← ui-components`; `shared-dto → vscode-extension`. Only `core` imports `kafkajs`.

## Prerequisites

- Node.js ≥ 22 (`.nvmrc`), pnpm ≥ 9 (`corepack enable` or `npm i -g pnpm`)
- A Kafka cluster. For local work: Docker, then `docker compose -f docker-compose.dev.yml up -d` (single-node KRaft broker on `localhost:9092`)

## Install, develop, build, test

```bash
pnpm install
pnpm dev              # daemon :4000 · web-ui :5173 · extension watch (turbo, persistent)
pnpm build            # all packages (shared-dto/core: ESM+CJS+d.ts via tsup; web-ui: Vite; extension: tsup)
pnpm test             # vitest in every package
pnpm lint && pnpm typecheck && pnpm format:check
pnpm check:boundaries # package dependency rules
```

### Run the daemon

```bash
cp .env.example .env               # optional; real env vars win over .env
pnpm --filter @kafka-nexus/daemon-server dev          # watch mode
# or production style
pnpm --filter @kafka-nexus/daemon-server build && pnpm --filter @kafka-nexus/daemon-server start
curl localhost:4000/api/health
```

### Run the web UI

```bash
pnpm --filter @kafka-nexus/web-ui dev    # http://localhost:5173, proxies /api and /socket.io to the daemon
```

`NEXUS_DAEMON_URL` changes the dev proxy target. To serve the built UI (`apps/web-ui/dist`) from a different origin, set `VITE_NEXUS_API_URL` at build time (a public URL only, never a secret) and add the UI origin to `NEXUS_CORS_ORIGINS`. If the daemon requires a token, the UI prompts for it and keeps it in `sessionStorage`.

### Run the VS Code extension

```bash
pnpm --filter kafka-nexus-vscode build
```

Open `apps/vscode-extension` in VS Code, press **F5** (Extension Development Host), run **Kafka Nexus: Open Dashboard**. Settings: `kafkaNexus.daemonUrl` (default `http://127.0.0.1:4000`); if the daemon uses a token, run **Kafka Nexus: Set Daemon API Token** (stored in VS Code SecretStorage). `pnpm --filter kafka-nexus-vscode package` produces a `.vsix`.

## Deploy to a server (no Docker)

The release is a single npm tarball containing the bundled daemon, the built dashboard and a CLI. The server needs **Node.js ≥ 22** and network access to your Kafka brokers; installing dependencies also needs access to an npm registry (or an internal mirror).

```bash
# on a build machine
pnpm install && pnpm release:pack          # → release/kafka-nexus-0.1.0.tgz

# on the server
sudo mkdir -p /opt/kafka-nexus && sudo chown $USER /opt/kafka-nexus
scp release/kafka-nexus-0.1.0.tgz server:/opt/kafka-nexus/
cd /opt/kafka-nexus && npm install --prefix . ./kafka-nexus-0.1.0.tgz
```

Configure with an env file readable only by the service user (`chmod 600 /etc/kafka-nexus.env`):

```bash
NEXUS_HOST=127.0.0.1                 # keep loopback; expose through the reverse proxy below
NEXUS_PORT=4000
NEXUS_API_TOKEN=<32+ random chars>   # e.g. openssl rand -hex 24
KAFKA_BROKERS=broker1:9093,broker2:9093
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISM=scram-sha-512
KAFKA_SASL_USERNAME=svc-nexus
KAFKA_SASL_PASSWORD=...
KAFKA_SSL_CA_FILE=/etc/ssl/kafka-ca.pem
```

Run it: `/opt/kafka-nexus/node_modules/.bin/kafka-nexus start --env-file /etc/kafka-nexus.env`. The daemon serves the dashboard at `/` and the API at `/api`, on one port. To keep it running, use systemd (`/etc/systemd/system/kafka-nexus.service`):

```ini
[Unit]
Description=Kafka Nexus
After=network-online.target

[Service]
User=kafka-nexus
ExecStart=/usr/bin/node /opt/kafka-nexus/node_modules/kafka-nexus/bin/kafka-nexus.mjs start --env-file /etc/kafka-nexus.env
Restart=on-failure
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true

[Install]
WantedBy=multi-user.target
```

**Before exposing it to anyone:** put it behind an HTTPS reverse proxy (the bearer token is otherwise sent in clear text) and keep `NEXUS_API_TOKEN` set. WebSockets must be proxied (`/socket.io`). Caddy example:

```
kafka-nexus.example.com {
  reverse_proxy 127.0.0.1:4000
}
```

Upgrade by installing the new tarball over the old one and restarting the service. The package is not published to any registry; to share it internally, `npm publish ./kafka-nexus-<version>.tgz --registry <your-private-registry>`.

## Configuration

Daemon environment variables (see `.env.example`):

| Variable                                                                      | Default                                       | Meaning                                                                                                                                        |
| ----------------------------------------------------------------------------- | --------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| `NEXUS_HOST` / `NEXUS_PORT`                                                   | `127.0.0.1` / `4000`                          | Bind address. Loopback by default.                                                                                                             |
| `NEXUS_CORS_ORIGINS`                                                          | `http://localhost:5173,http://127.0.0.1:5173` | Allowed browser origins (REST + WebSocket).                                                                                                    |
| `NEXUS_API_TOKEN`                                                             | unset                                         | If set (≥ 16 chars), REST (except `/api/health`) and WebSocket require `Bearer <token>`.                                                       |
| `NEXUS_WEB_DIR`                                                               | unset                                         | Serve a built dashboard directory at `/` (set automatically by the release CLI).                                                               |
| `NEXUS_MAX_STREAMS_PER_CLIENT` / `NEXUS_MAX_STREAMS_TOTAL`                    | `8` / `64`                                    | Subscription caps (each topic stream is a Kafka consumer).                                                                                     |
| `KAFKA_BROKERS`                                                               | `localhost:9092`                              | Comma-separated `host:port` (cluster id `default`).                                                                                            |
| `KAFKA_CLIENT_ID`                                                             | `kafka-nexus`                                 |                                                                                                                                                |
| `KAFKA_SECURITY_PROTOCOL`                                                     | `PLAINTEXT`                                   | `PLAINTEXT` · `SSL` · `SASL_PLAINTEXT` · `SASL_SSL`                                                                                            |
| `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`          |                                               | `plain` · `scram-sha-256` · `scram-sha-512`                                                                                                    |
| `KAFKA_SSL_CA_FILE`, `KAFKA_SSL_REJECT_UNAUTHORIZED`                          |                                               | Custom CA (PEM path), certificate verification (default `true`).                                                                               |
| `SCHEMA_REGISTRY_URL`, `SCHEMA_REGISTRY_USERNAME`, `SCHEMA_REGISTRY_PASSWORD` |                                               | Optional Confluent-compatible registry.                                                                                                        |
| `NEXUS_CLUSTERS` / `NEXUS_CLUSTERS_FILE`                                      |                                               | Multi-cluster: a JSON array of `ClusterConfig` (inline or file). Takes precedence over `KAFKA_*`. `ssl.ca/cert/key` may be `"file:/path.pem"`. |

Multi-cluster example (`clusters.json`, keep it out of git):

```json
[
  { "id": "local", "bootstrapServers": ["localhost:9092"] },
  {
    "id": "prod",
    "name": "Production",
    "bootstrapServers": ["b1.example.com:9093", "b2.example.com:9093"],
    "securityProtocol": "SASL_SSL",
    "sasl": { "mechanism": "scram-sha-512", "username": "svc-nexus", "password": "…" },
    "ssl": { "ca": ["file:/etc/ssl/kafka-ca.pem"] },
    "schemaRegistry": { "url": "https://registry.example.com", "auth": { "username": "…", "password": "…" } }
  }
]
```

All REST endpoints accept `?cluster=<id>` (default: the first cluster). Invalid configuration fails fast at startup with paths/messages only, never values.

## API

Success: `{ "data": … }`. Failure: `{ "error": { "code", "message", "retriable", "details?" } }` (codes in `shared-dto/src/errors.ts`).

| Method & path                                         | Description                                                                                                                                                         |
| ----------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GET /api/health`                                     | Daemon + per-cluster state (`ok`/`degraded`/`down`); always 200 while the daemon is up. Public.                                                                     |
| `GET /api/clusters`, `GET /api/clusters/:id/status`   | Configured clusters (credential-free) and broker/controller/latency/registry status.                                                                                |
| `GET /api/topics`, `GET /api/topics/:name`            | Topics with partition leader/replicas/ISR; single topic adds earliest/latest/high-watermark offsets.                                                                |
| `GET /api/topics/:name/configs`                       | Explicit overrides (e.g. `retention.ms`, `cleanup.policy`) plus all effective entries and their source.                                                             |
| `PATCH /api/topics/:name/configs`                     | Body `{ "configs": {…}, "dryRun"?: bool, "allowDestructive"?: bool }`. Merges into existing overrides. Data-affecting changes need `allowDestructive` (else `409`). |
| `GET /api/consumer-groups[/:id[/lag]]`                | Groups, members/assignments, per-partition and total lag.                                                                                                           |
| `GET /api/schema-registry/subjects[/:subject/latest]` | Read-only registry view (`404 SCHEMA_REGISTRY_NOT_CONFIGURED` when absent).                                                                                         |

WebSocket (Socket.IO, namespace `/ws`; contracts in `shared-dto/src/ws.ts`). Client → server (each acked with `{ ok: true, subscriptionId } | { ok: false, error }`): `topic.subscribe` `{ topic, partition?, limit?, start: latest|earliest|{last:N} }`, `consumer.lag.subscribe`, `cluster.subscribe`, and matching `*.unsubscribe`. Server → client: `topic.message`, `topic.ended`, `consumer.lag`, `cluster.status`, `nexus.error`. Subscriptions are owned by the socket and torn down on disconnect.

## Security boundaries

- **v1 authentication is minimal by design**: an optional single shared bearer token (`NEXUS_API_TOKEN`), constant-time compared, applied to REST and the Socket.IO handshake. It is not per-user auth or authorization. Default bind is loopback; binding elsewhere without a token logs a warning. Put the daemon behind a TLS-terminating reverse proxy and real authentication (mTLS, OIDC proxy) before exposing it beyond a trusted network.
- **Anyone who can reach the daemon can do everything its Kafka credentials can**, including reading message contents and changing topic configs. Give the daemon a Kafka principal with only the ACLs you want operators to have.
- Credentials live only in daemon memory (`ClusterConfig`). Everything that leaves uses `PublicClusterConfig`; error messages are scrubbed of configured secrets; lint rules forbid logging credential-named fields and `console.*`. Nothing secret is placed in frontend bundles.
- Inputs (topic names, config keys, cluster/group ids, all WebSocket payloads) are validated with Zod. Resource limits: stream caps, 256 KiB payload truncation, 64 KiB Socket.IO buffer, bounded client buffers.
- Tailing reads message contents. It uses ephemeral `kafka-nexus-tail-*` groups and never commits offsets.
- VS Code webview: nonce-only CSP, no network from the webview, allow-listed read-only messages, `textContent` rendering, token in SecretStorage.

## Architecture decisions

- **KafkaJS, not `@confluentinc/kafka-javascript`.** Pure JS, easy to fake and embed, sufficient for admin metadata/configs/groups and consumption. Its limits are handled explicitly in core: only legacy AlterConfigs (so we merge overrides), no partition reassignment, seek-after-join. Revisit if we need incremental configs, ACL-rich admin or higher throughput. Never ship both.
- **Fetching offsets poisons a shared KafkaJS admin.** `fetchTopicOffsets` permanently adds the topic to the client's metadata targets; deleting that topic breaks the client until it is replaced. `KafkaClientManager.withAdmin` recycles the admin and retries once on `UNKNOWN_TOPIC_OR_PARTITION` (found by real-broker validation).
- **`ws` / `events` dependencies omitted from core.** The stream abstraction is an async iterator (`MessageStream`) built on Node primitives; the daemon adapts it to Socket.IO. Nothing needed `ws` directly.
- **Socket.IO** (per the spec, via `@nestjs/platform-socket.io`) with explicit acked events and Zod validation instead of Nest's implicit message handlers, so contracts are explicit and shared.
- **`shared-dto`/`core` are built (tsup, ESM+CJS+d.ts); `ui-components` is source-consumed.** Nest needs CJS; Vite/Tailwind benefit from compiling and scanning component source directly.
- **Ephemeral consumer groups for tailing** with `autoCommit: false`; the group is deleted on close. Backpressure via pause/resume on a bounded queue; a hard cap drops oldest and counts drops.
- **Offsets are decimal strings** in every DTO (Kafka offsets are 64-bit).
- **Envelopes and error codes** are shared contracts: REST `{data}`/`{error}`, stable `ErrorCode`s mapped from KafkaJS errors in exactly one place (`toNexusError`).
- **shadcn/ui conventions, implemented locally.** Primitives use cva + tailwind-merge + CSS-variable tokens in `ui-components` rather than running the shadcn CLI, keeping the design system in one reusable package.
- **VS Code webview is vanilla for v1.** The host↔webview protocol is a validated, allow-listed transport so the React app can later run in the webview by implementing its `ApiClient`/`RealtimeClient` seams over it.

## Known limitations

| Status                        | Item                                                                                                                                                                                                                                                                        |
| ----------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Implemented                   | REST/WS API, topic/partition/config/group/lag features, tailing, health, web UI, VS Code webview, Schema Registry subjects/latest schema                                                                                                                                    |
| Partially implemented         | Schema Registry: reading only, and messages expose `schemaId` but Avro/Protobuf/JSON-Schema payloads are **not decoded**. VS Code webview is a minimal vanilla UI, not the React app. Stream resume after a reconnect continues from the live edge (UI shows a gap notice). |
| Deferred                      | Producing messages, topic create/delete, resetting a config override to default, ACL/quotas/partition reassignment, per-user auth/RBAC, metrics history, OAUTHBEARER/AWS-IAM SASL, husky/pre-commit hooks (the repo is not a git repository yet)                            |
| Needs external infrastructure | Anything against a real cluster: `.claude/tools/verify-daemon.mjs` was run against a single-node Kafka 3.9 (PLAINTEXT). **SASL/TLS connections, a real Schema Registry, multi-broker clusters and the CI `kafka-integration` job were not exercised.**                      |

## Claude Code

`CLAUDE.md` is the operating manual. `.claude/agents` (Kafka architect, NestJS backend, React UI, extension engine, planner/coder/searcher), `.claude/skills` (architecture, implementation, testing, security, git-discipline, kafka-semantics), `.claude/tools` (`check-boundaries`, `verify-daemon`) and `.claude/hooks` (secret guard, format-on-edit) were adapted from the PulseHook project's engineering setup.

## License

Proprietary: see `LICENSE`. Published as `UNLICENSED` on npm.
