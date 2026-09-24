# Security

Kafka Nexus can read message contents, change topic configuration and (with the right role) delete data, using the Kafka credentials you give the daemon. Treat it like any other operations tool: authenticate it, encrypt the connection, and give it only the Kafka permissions you want operators to have.

## Threat model in one page

| Asset                                                    | Protected by                                                                                                                                                                                                                                                 |
| -------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Kafka credentials (SASL passwords, keys, client secrets) | Held only in the daemon process. Only a credential-free `PublicClusterConfig` ever leaves it. Error messages are scrubbed of configured secrets; lint rules forbid logging credential-named fields and `console.*`; nothing secret reaches a browser bundle. |
| Message contents                                         | Visible to any authenticated user (all roles can tail). Never written to logs or the audit log.                                                                                                                                                              |
| The ability to change or delete things                   | Roles, read-only mode, confirmations for destructive changes, and the audit log.                                                                                                                                                                             |
| The daemon's HTTP surface                                | Token authentication, constant-time comparison, loopback-only default bind, fail-closed startup, strict input validation, request/stream limits.                                                                                                             |

**Anyone who can reach the daemon and authenticate can do everything their role allows with the daemon's Kafka credentials.** Give the daemon a Kafka principal (ACLs) that is no more powerful than the most privileged role you intend to grant.

## Network exposure

- The daemon binds to **loopback** by default.
- If you bind elsewhere (`NEXUS_HOST=0.0.0.0`, which containers must) the daemon **refuses to start** unless authentication is configured or you set `NEXUS_ALLOW_UNAUTHENTICATED=true`. Don't.
- Bearer tokens are sent in an HTTP header: **terminate TLS** in front of the daemon (a reverse proxy) before exposing it beyond a trusted network. See [Deployment](deployment.md#behind-a-tls-reverse-proxy).
- Prefer a private network, VPN or SSH tunnel over the public internet.

## Authentication

There are three modes, chosen by what you configure:

| Configuration                      | Behaviour                                                                                  |
| ---------------------------------- | ------------------------------------------------------------------------------------------ |
| Nothing                            | Open. Every caller is an anonymous **admin**. Only acceptable on loopback.                 |
| `NEXUS_API_TOKEN`                  | One shared token, always the **admin** role.                                               |
| `NEXUS_USERS_FILE` / `NEXUS_USERS` | Named users, each with a role and their own token. Can be combined with `NEXUS_API_TOKEN`. |

Clients send `Authorization: Bearer <token>` (REST, `/metrics`) or `auth: { token }` in the Socket.IO handshake. `GET /api/health` is the only public endpoint (it reports reachability and cluster ids, nothing else).

Tokens are compared by SHA-256 digest in constant time. Named users are stored **only as token hashes**, so a leaked users file does not reveal any token.

### Creating users

```bash
kafka-nexus token create --name alice --role viewer --file /etc/kafka-nexus/users.json
# Added alice (viewer) to /etc/kafka-nexus/users.json. Restart the daemon to load it.
#
# Token for alice (shown once, store it safely):
# nx_9fH2...
```

Without `--file` the entry is printed for you to paste. The file is created with mode `600`; an existing file that isn't valid JSON is never overwritten. Point the daemon at it with `NEXUS_USERS_FILE`.

```json
[
  { "name": "alice", "role": "admin", "tokenHash": "sha256:165d0a09…" },
  { "name": "omar", "role": "operator", "tokenHash": "sha256:9b1c…" },
  { "name": "vera", "role": "viewer", "tokenHash": "sha256:4e7a…" }
]
```

To revoke a user, remove the entry and restart the daemon.

## Roles

| Capability                                                                  | viewer | operator | admin |
| --------------------------------------------------------------------------- | :----: | :------: | :---: |
| Browse clusters, topics, partitions, configs, consumer groups, lag, history |   ✔    |    ✔     |   ✔   |
| Tail live messages (read contents)                                          |   ✔    |    ✔     |   ✔   |
| Produce messages                                                            |        |    ✔     |   ✔   |
| Change / reset topic configuration                                          |        |    ✔     |   ✔   |
| Create / delete topics, add partitions, reassign partitions                 |        |          |   ✔   |
| View and manage ACLs                                                        |        |          |   ✔   |
| Read the audit log                                                          |        |          |   ✔   |

The dashboard hides or disables what the current user can't do (and explains why), but **the daemon enforces roles**; the UI is a convenience, not a control.

## Read-only mode

`NEXUS_READ_ONLY=true` rejects every mutating request with `403 READ_ONLY` regardless of role, and the dashboard shows a _Read-only_ badge. Use it for a shared "look but don't touch" instance, or as a safety net while investigating an incident.

## Destructive-change protection

Several layers stop accidents:

- Changes that can delete data (lower `retention.ms` / `retention.bytes`, retention below one minute, any `cleanup.policy` change, resetting those keys) are refused with `409 DESTRUCTIVE_CHANGE_REQUIRES_CONFIRMATION` unless the request says `allowDestructive: true`. The dashboard asks you to confirm.
- Deleting a topic requires typing its name back (`confirmName`); internal topics (`__*`) can never be deleted.
- Config updates **merge** into the existing overrides. Kafka's underlying AlterConfigs replaces the whole override set, so a naive "set one key" would silently reset all others.
- `dryRun` validates a change on the broker without applying it.

## Audit log

Every mutating request, whether it succeeded, failed or was denied, is recorded with who, what, on which cluster/topic, and the outcome. Message **contents are never recorded** (only facts like partition and whether a key was set). Read it in the dashboard (**Audit log**, admin), via `GET /api/audit`, or persist it with `NEXUS_AUDIT_LOG_FILE` (JSON lines, mode `0600`):

```json
{
  "id": "…",
  "at": "2026-09-25T10:11:12.345Z",
  "actor": "omar",
  "role": "operator",
  "action": "topic.config.update",
  "cluster": "default",
  "target": "orders",
  "outcome": "ok",
  "details": { "set": ["retention.ms"], "reset": [], "dryRun": false, "allowDestructive": true }
}
```

`outcome` is `ok`, `error` (the request was allowed but failed, with `details.code`) or `denied` (wrong role or read-only mode).

## Input validation and limits

- Topic names, config keys, cluster ids, group ids, every REST body/query/param and every WebSocket payload are validated with Zod schemas shared by the daemon and the clients.
- Live streams are capped per client (`NEXUS_MAX_STREAMS_PER_CLIENT`) and globally (`NEXUS_MAX_STREAMS_TOTAL`); each message value is truncated at 256 KiB in transit (flagged as `truncated`); produced messages are capped at 1 MiB; Socket.IO client messages at 64 KiB; the dashboard keeps at most 2000 streamed messages in memory.
- Tailing uses a temporary consumer group and never commits offsets, so it can't move a real group's position. Live tails are closed when the client disconnects, and leftover groups from a crashed daemon are swept.

## Connecting to Kafka securely

Prefer `SASL_SSL` with SCRAM or OAUTHBEARER, and a dedicated Kafka principal with least-privilege ACLs. See [Connecting to Kafka](kafka-connections.md) for tested recipes. Keep secrets in an environment file with mode `600` (or your platform's secret store), never in a compose file, image or repository. The repository's `guard-secrets` hook blocks committing `.env` files and hard-coded credentials.

Kafka permissions the daemon principal needs for each feature:

| Feature                                | Kafka ACL operations                                                                                               |
| -------------------------------------- | ------------------------------------------------------------------------------------------------------------------ |
| Browse topics, configs, groups, lag    | `Describe` and `DescribeConfigs` on topics; `Describe` on groups; `Describe` on the cluster                        |
| Tail messages                          | `Read` on the topic and on groups named `kafka-nexus-tail-*` (prefixed), plus `Delete` on those groups for cleanup |
| Produce                                | `Write` on the topic                                                                                               |
| Change configs                         | `AlterConfigs` on the topic                                                                                        |
| Create / delete topics, add partitions | `Create` (topic or cluster), `Delete` and `Alter` on the topic                                                     |
| Reassign partitions                    | `Alter` on the cluster                                                                                             |
| ACL management                         | `Describe` and `Alter` on the cluster                                                                              |
| Consumer-group lag                     | `Describe` on groups; `Read`/`Describe` on the topics involved                                                     |

A read-only deployment needs only the browse and tail rows.

## The VS Code extension

The dashboard runs inside a webview that is **sandboxed and has no network access**: its content-security policy has no `connect-src`, scripts run only with a per-load nonce, and it can load files only from the extension's own folder. All data flows through the extension host over a validated message protocol: the host accepts only `/api/...` paths on the configured daemon (no redirects, no path tricks), relays only documented Socket.IO events, and **holds the API token itself** (in VS Code's encrypted secret storage), so the webview never sees it. Closing the panel closes the daemon socket, which stops every live Kafka tail.

## Reporting a vulnerability

Please report security issues privately to the maintainers rather than opening a public issue. See [SECURITY.md](../SECURITY.md).

## Hardening checklist

- [ ] Bind to loopback or a private interface; put a TLS reverse proxy in front.
- [ ] Set `NEXUS_USERS_FILE` with least-privilege roles (or a strong `NEXUS_API_TOKEN`).
- [ ] Use a dedicated Kafka principal with only the ACLs from the table above.
- [ ] `SASL_SSL` with a trusted CA (`KAFKA_SSL_CA_FILE`); never `KAFKA_SSL_REJECT_UNAUTHORIZED=false` in production.
- [ ] Keep env files at mode `600`; use your platform's secret store where possible.
- [ ] Enable `NEXUS_AUDIT_LOG_FILE` and ship it to your log system.
- [ ] Consider `NEXUS_READ_ONLY=true` for shared or read-mostly instances.
- [ ] Run as a non-root user (the Docker image does) with a read-only root filesystem (the compose file does).
- [ ] Restrict who can reach `/metrics` (same bearer auth as the API).
