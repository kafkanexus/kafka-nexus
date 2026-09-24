# Configuration reference

Kafka Nexus is configured **only through environment variables** (plus optional JSON files for clusters and users). The daemon validates everything at startup and **fails fast** with the setting's name and a reason, never echoing a secret value.

- Variables already set in the environment win over a `.env` file.
- `kafka-nexus start --env-file /etc/kafka-nexus.env` loads a file; in a source checkout the daemon also reads `./.env`.
- Booleans are the literal strings `true` or `false`.

## Daemon

| Variable                       | Default                                       | Description                                                                                                                                                                                            |
| ------------------------------ | --------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `NEXUS_HOST`                   | `127.0.0.1`                                   | Address to bind. Anything other than loopback **requires authentication** (see `NEXUS_ALLOW_UNAUTHENTICATED`). Containers use `0.0.0.0`.                                                               |
| `NEXUS_PORT`                   | `4000`                                        | Port for the dashboard, REST API, Socket.IO and `/metrics`.                                                                                                                                            |
| `NEXUS_CORS_ORIGINS`           | `http://localhost:5173,http://127.0.0.1:5173` | Comma-separated browser origins allowed to call the API. Only needed when the dashboard is served from a **different** origin (for example the Vite dev server); the bundled dashboard is same-origin. |
| `NEXUS_WEB_DIR`                | unset                                         | Directory of the built dashboard to serve at `/`. The `kafka-nexus` CLI and the Docker image set this for you.                                                                                         |
| `NEXUS_MAX_STREAMS_PER_CLIENT` | `8`                                           | Live topic tails / lag / status subscriptions one WebSocket client may hold. Each topic tail is a Kafka consumer.                                                                                      |
| `NEXUS_MAX_STREAMS_TOTAL`      | `64`                                          | Live topic tails across all clients.                                                                                                                                                                   |
| `NEXUS_TAIL_SWEEP_INTERVAL_MS` | `600000`                                      | How often orphaned `kafka-nexus-tail-*` consumer groups (left behind by a crashed daemon) are deleted. `0` disables. Only member-less groups that no live stream owns are touched.                     |

## Authentication, roles and safety

See [Security](security.md) for the model. Summary:

| Variable                      | Default | Description                                                                                                            |
| ----------------------------- | ------- | ---------------------------------------------------------------------------------------------------------------------- |
| `NEXUS_API_TOKEN`             | unset   | A shared bearer token (≥ 16 characters) that maps to the **admin** role. Simplest way to protect the daemon.           |
| `NEXUS_USERS_FILE`            | unset   | Path to a JSON file of named users with roles. Create entries with `kafka-nexus token create`.                         |
| `NEXUS_USERS`                 | unset   | The same JSON inline (handy for containers). `NEXUS_USERS_FILE` wins if both are set.                                  |
| `NEXUS_ALLOW_UNAUTHENTICATED` | `false` | Set to `true` to allow a non-loopback `NEXUS_HOST` with **no** token or users. Without it the daemon refuses to start. |
| `NEXUS_READ_ONLY`             | `false` | Reject every mutating operation (produce, config changes, topic/ACL changes) for **every** role.                       |
| `NEXUS_AUDIT_LOG_FILE`        | unset   | Append audit events to this JSON-lines file (created with mode `0600`). Events are also logged and kept in memory.     |
| `NEXUS_AUDIT_MEMORY_ENTRIES`  | `1000`  | Recent audit events kept in memory for `GET /api/audit` (10–100000).                                                   |

## History and monitoring

| Variable                         | Default | Description                                                                                                                                                             |
| -------------------------------- | ------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `NEXUS_METRICS_INTERVAL_MS`      | `15000` | How often each cluster is sampled for lag and throughput history and `/metrics`. `0` disables the collector (charts stay empty; `/metrics` still reports reachability). |
| `NEXUS_METRICS_RETENTION_POINTS` | `240`   | Samples kept per series (10–10000). At the default interval that is one hour. Memory is bounded: at most 200 topics and 100 consumer groups are sampled per cluster.    |

## Kafka: single cluster (`KAFKA_*`)

These describe **one** cluster with the id `default`. For several clusters use [`NEXUS_CLUSTERS`](#multiple-clusters).

| Variable                                                  | Default          | Description                                                                                                   |
| --------------------------------------------------------- | ---------------- | ------------------------------------------------------------------------------------------------------------- |
| `KAFKA_BROKERS`                                           | `localhost:9092` | Comma-separated `host:port` bootstrap servers.                                                                |
| `KAFKA_CLIENT_ID`                                         | `kafka-nexus`    | Client id shown in broker logs and quotas.                                                                    |
| `KAFKA_SECURITY_PROTOCOL`                                 | `PLAINTEXT`      | `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT` or `SASL_SSL`.                                                           |
| `KAFKA_SASL_MECHANISM`                                    | unset            | `plain`, `scram-sha-256`, `scram-sha-512`, `oauthbearer` or `aws`. Required for `SASL_*` protocols.           |
| `KAFKA_SASL_USERNAME` / `KAFKA_SASL_PASSWORD`             | unset            | Credentials for `plain` and `scram-*`.                                                                        |
| `KAFKA_OAUTH_TOKEN_ENDPOINT`                              | unset            | OAuth2 token URL for `oauthbearer` (client-credentials grant).                                                |
| `KAFKA_OAUTH_CLIENT_ID` / `KAFKA_OAUTH_CLIENT_SECRET`     | unset            | OAuth2 client credentials (sent as HTTP Basic auth to the token endpoint).                                    |
| `KAFKA_OAUTH_SCOPE`                                       | unset            | Optional OAuth2 scope.                                                                                        |
| `KAFKA_AWS_AUTHORIZATION_IDENTITY`                        | unset            | AWS MSK IAM: the identity to authorize as.                                                                    |
| `KAFKA_AWS_ACCESS_KEY_ID` / `KAFKA_AWS_SECRET_ACCESS_KEY` | unset            | AWS MSK IAM credentials.                                                                                      |
| `KAFKA_AWS_SESSION_TOKEN`                                 | unset            | Optional AWS session token.                                                                                   |
| `KAFKA_SSL_CA_FILE`                                       | system CAs       | Path to a PEM CA bundle to trust for the brokers' certificates.                                               |
| `KAFKA_SSL_REJECT_UNAUTHORIZED`                           | `true`           | Set `false` **only for testing** to accept any certificate.                                                   |
| `SCHEMA_REGISTRY_URL`                                     | unset            | Base URL of a Confluent-compatible Schema Registry. Enables decoding of Avro / Protobuf / JSON Schema values. |
| `SCHEMA_REGISTRY_USERNAME` / `SCHEMA_REGISTRY_PASSWORD`   | unset            | HTTP Basic credentials for the registry.                                                                      |

## Multiple clusters

Set `NEXUS_CLUSTERS_FILE` (a path) or `NEXUS_CLUSTERS` (inline JSON) to an array of cluster definitions. When either is set, the `KAFKA_*` variables above are ignored. The first cluster is the default; the dashboard has a cluster selector and every API endpoint accepts `?cluster=<id>`.

| Variable              | Default | Description                                                                                   |
| --------------------- | ------- | --------------------------------------------------------------------------------------------- |
| `NEXUS_CLUSTERS_FILE` | unset   | Path to a JSON file (keep it out of git, mode `600`). Takes precedence over `NEXUS_CLUSTERS`. |
| `NEXUS_CLUSTERS`      | unset   | The same JSON inline.                                                                         |

```json
[
  { "id": "local", "name": "Local dev", "bootstrapServers": ["localhost:9092"] },
  {
    "id": "prod",
    "name": "Production",
    "bootstrapServers": ["b1.example.com:9093", "b2.example.com:9093"],
    "clientId": "kafka-nexus",
    "securityProtocol": "SASL_SSL",
    "sasl": { "mechanism": "scram-sha-512", "username": "svc-nexus", "password": "…" },
    "ssl": { "ca": ["file:/etc/ssl/kafka-ca.pem"], "rejectUnauthorized": true },
    "schemaRegistry": {
      "url": "https://registry.example.com",
      "auth": { "username": "…", "password": "…" }
    },
    "connectionTimeoutMs": 10000,
    "requestTimeoutMs": 30000
  }
]
```

Rules enforced at startup: `id` is 1–64 characters of `A–Z a–z 0–9 _ . -` and unique; `SASL_*` protocols need a `sasl` block and `PLAINTEXT` must not have one; `ssl.ca`, `ssl.cert` and `ssl.key` may be `"file:/path.pem"` references that are read at startup.

### SASL mechanism blocks

```json
{ "mechanism": "plain",         "username": "…", "password": "…" }
{ "mechanism": "scram-sha-256", "username": "…", "password": "…" }
{ "mechanism": "scram-sha-512", "username": "…", "password": "…" }
{ "mechanism": "oauthbearer", "tokenEndpoint": "https://idp.example.com/oauth/token",
  "clientId": "…", "clientSecret": "…", "scope": "kafka" }
{ "mechanism": "aws", "authorizationIdentity": "…", "accessKeyId": "…",
  "secretAccessKey": "…", "sessionToken": "…" }
```

## Web dashboard (build time only)

| Variable             | Description                                                                                                                                                                                                                          |
| -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `VITE_NEXUS_API_URL` | Public base URL of the daemon when the dashboard is hosted on a **different** origin. Never put a secret here: `VITE_*` values are compiled into the bundle. The API token is entered at runtime and lives only in `sessionStorage`. |
| `NEXUS_DAEMON_URL`   | Dev server only: where the Vite proxy forwards `/api` and `/socket.io` (default `http://127.0.0.1:4000`).                                                                                                                            |

## VS Code extension

| Setting                             | Default                 | Description                                                          |
| ----------------------------------- | ----------------------- | -------------------------------------------------------------------- |
| `kafkaNexus.daemonUrl`              | `http://127.0.0.1:4000` | Daemon URL (`http` or `https`, no credentials, no path).             |
| _Kafka Nexus: Set Daemon API Token_ | –                       | Command that stores the token in VS Code's encrypted secret storage. |

## Verification-only variables

Used by the tools in `.claude/tools/` and the end-to-end tests, not by the daemon: `NEXUS_URL`, `NEXUS_API_TOKEN`, `KAFKA_BROKERS`, `VERIFY_*`, `E2E_URL`, `E2E_TOKEN`, `SCREENSHOTS`. See [Development](development.md).
