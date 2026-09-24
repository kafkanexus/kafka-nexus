# Troubleshooting

## Start here

```bash
curl -s localhost:4000/api/health                     # is the daemon up? which clusters, in what state?
curl -s -H "Authorization: Bearer $TOKEN" localhost:4000/api/clusters/default/status   # brokers, latency, error
journalctl -u kafka-nexus -f        # or: docker logs -f kafka-nexus
```

`GET /api/health` always answers 200 while the daemon is running. Its `status` tells you about **Kafka**: `ok`, `degraded` (Schema Registry down) or `down`. The cluster status endpoint includes the failure `code` and a secret-free message.

## The daemon won't start

| Message                                                                                 | Cause and fix                                                                                                                                   |
| --------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| `NEXUS_HOST=0.0.0.0 is reachable from the network but no authentication is configured…` | Deliberate. Set `NEXUS_API_TOKEN` or `NEXUS_USERS_FILE`, bind to `127.0.0.1`, or set `NEXUS_ALLOW_UNAUTHENTICATED=true` if you accept the risk. |
| `Invalid environment: NEXUS_API_TOKEN must be at least 16 characters`                   | Use a longer token: `openssl rand -hex 24`.                                                                                                     |
| `Invalid cluster configuration (clusters[0]): sasl SASL_SSL requires sasl settings`     | `SASL_*` protocols need SASL settings and `PLAINTEXT`/`SSL` must not have them. See [Configuration](configuration.md#multiple-clusters).        |
| `Invalid users configuration: tokenHash must be "sha256:<64 hex chars>"`                | Create entries with `kafka-nexus token create`, don't write hashes by hand.                                                                     |
| `NEXUS_WEB_DIR "…" does not contain an index.html`                                      | The dashboard wasn't built or the path is wrong. The CLI and Docker image set this correctly.                                                   |
| `Cannot find module …` after `npm install`                                              | Node.js older than 22, or the install was interrupted. Check `node -v`.                                                                         |

Configuration errors never print secret values, only the setting and the reason.

## The cluster is unavailable but the bootstrap address is correct

Symptoms: health says `down`, error `BROKER_UNAVAILABLE`, the message mentions a **different host** than you configured, or `ECONNREFUSED`/`ETIMEDOUT`.

Kafka's metadata tells clients which addresses to use, and those come from the broker's `advertised.listeners`. The bootstrap connection succeeds, then the daemon tries the advertised address and can't reach it.

- **Daemon in Docker, Kafka on the host:** advertise an address the container can resolve (`host.docker.internal`), or put both on one Docker network and use the service name.
- **Kafka in Docker, daemon on the host:** advertise `localhost:<published port>`.
- **Kafka behind a load balancer / bastion:** each broker needs its own reachable advertised address.

Test from the daemon's own environment: `nc -vz <advertised-host> <port>`.

## TLS problems

| Error                                                                                                            | Meaning                                                                                                                                           |
| ---------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------- |
| `BROKER_UNAVAILABLE` … `self-signed certificate in certificate chain` / `unable to verify the first certificate` | The daemon doesn't trust the brokers' CA. Set `KAFKA_SSL_CA_FILE` to the PEM of your CA (`KAFKA_SSL_REJECT_UNAUTHORIZED=false` only for testing). |
| … `Hostname/IP does not match certificate's altnames`                                                            | The address you connect to isn't in the certificate's subject alternative names. Use a name that is.                                              |
| Works with `openssl s_client` but not the daemon                                                                 | Check the CA file is readable by the service user and is PEM, not a Java keystore.                                                                |

## Authentication and authorization

| Symptom                                                 | Fix                                                                                                                                                                                                                |
| ------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Dashboard keeps asking for the token                    | The token is wrong (`401 UNAUTHORIZED`). Check for trailing whitespace; user tokens are shown once at creation.                                                                                                    |
| Realtime says _Offline_ / _Unauthorized_ but pages load | The Socket.IO handshake was rejected (bad token). Re-enter the token; the dashboard reconnects on its own.                                                                                                         |
| `AUTHENTICATION_FAILED` for Kafka                       | Wrong Kafka username/password/mechanism, or the broker hasn't got that SCRAM credential. Confirm the mechanism matches what the listener enables.                                                                  |
| `AUTHORIZATION_FAILED` (403)                            | Authenticated but Kafka's ACLs deny the operation; `details.kafkaType` says which (for example `TOPIC_AUTHORIZATION_FAILED`). Grant the ACL from the [permission table](security.md#connecting-to-kafka-securely). |
| `FORBIDDEN` (403)                                       | Your **Kafka Nexus role** is too low for the endpoint (`details.required`).                                                                                                                                        |
| `READ_ONLY` (403)                                       | The daemon runs with `NEXUS_READ_ONLY=true`.                                                                                                                                                                       |

## Live messages

| Symptom                                             | Cause                                                                                                                                                                     |
| --------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Tail shows nothing                                  | Nothing new is being produced and you chose _Latest_. Pick _Last 100_ or _Earliest_.                                                                                      |
| `RATE_LIMITED` when starting a tail                 | You hit `NEXUS_MAX_STREAMS_PER_CLIENT` / `NEXUS_MAX_STREAMS_TOTAL`. Stop other tails or raise the limits.                                                                 |
| Values show as _binary_                             | The payload isn't valid UTF-8 (often Avro/Protobuf). Configure `SCHEMA_REGISTRY_URL` to decode them.                                                                      |
| _decode failed_ on a message                        | Hover the badge for the reason: schema not in the registry, schema uses references (unsupported), or the bytes don't match the schema.                                    |
| Dropped-records notice after a reconnect            | Records produced while the connection was down aren't replayed. Tail again from _Last N_.                                                                                 |
| Kafka shows extra groups named `kafka-nexus-tail-…` | Tails use temporary groups and delete them on stop. A crashed daemon can leave some behind; the daemon removes orphans every 10 minutes (`NEXUS_TAIL_SWEEP_INTERVAL_MS`). |

## Behind a reverse proxy

- **Pages load but the header says _Offline_:** the proxy isn't forwarding WebSockets. Forward `Upgrade`/`Connection` for `/socket.io` ([nginx example](deployment.md#nginx)).
- **Live tails cut off after a minute:** raise the proxy's read timeout (`proxy_read_timeout 1h`).
- **401 for everything through the proxy but not directly:** the proxy must pass the `Authorization` header through.

## Consumer lag looks wrong

- A group's lag includes partitions it **never committed** (counted from the log start, an upper bound). They show `—` as committed. If the group is meant to start at the end (`auto.offset.reset=latest`), the real backlog is smaller.
- History charts start empty after a daemon restart; they fill at `NEXUS_METRICS_INTERVAL_MS`.

## Topic changes seem to lag behind

On multi-broker clusters Kafka propagates metadata asynchronously. Kafka Nexus waits (briefly) for creates, deletes and config changes to become visible before answering, but other tools talking to a different broker can lag for a moment.

## Error codes

Every API and WebSocket error carries one of these `code`s (in `error.code`):

| Code                                       | HTTP | Meaning / what to do                                                               |
| ------------------------------------------ | :--: | ---------------------------------------------------------------------------------- |
| `BROKER_UNAVAILABLE`                       | 503  | Can't reach the brokers (network, advertised listeners, TLS). `retriable`.         |
| `AUTHENTICATION_FAILED`                    | 502  | Kafka (or the OAuth token endpoint) rejected the daemon's credentials.             |
| `AUTHORIZATION_FAILED`                     | 403  | Kafka ACLs deny the operation for the daemon's principal.                          |
| `TIMEOUT`                                  | 504  | Kafka didn't answer in time. `retriable`.                                          |
| `INVALID_TOPIC`                            | 400  | Not a valid topic name (or an internal topic can't be deleted).                    |
| `TOPIC_NOT_FOUND`                          | 404  | The topic doesn't exist (yet).                                                     |
| `GROUP_NOT_FOUND`                          | 404  | No such consumer group.                                                            |
| `CLUSTER_NOT_FOUND`                        | 404  | Unknown `?cluster=` id.                                                            |
| `TOPIC_ALREADY_EXISTS`                     | 409  | Creating a topic that exists.                                                      |
| `INVALID_CONFIGURATION`                    | 400  | Kafka or validation rejected a configuration value or request.                     |
| `DESTRUCTIVE_CHANGE_REQUIRES_CONFIRMATION` | 409  | The change can delete data: confirm (`allowDestructive` / typed topic name).       |
| `CONSUMER_DISCONNECTED`                    | 502  | A live tail's consumer crashed or was disconnected. `retriable`: start it again.   |
| `MALFORMED_MESSAGE`                        | 422  | Reserved. Undecodable records never fail a stream; they're shown as binary.        |
| `SCHEMA_REGISTRY_ERROR`                    | 502  | The Schema Registry is unreachable or answered with an error.                      |
| `SCHEMA_REGISTRY_NOT_CONFIGURED`           | 404  | The cluster has no `SCHEMA_REGISTRY_URL`.                                          |
| `VALIDATION_ERROR`                         | 400  | The request didn't match the schema; `details.issues` lists each field.            |
| `UNAUTHORIZED`                             | 401  | Missing or invalid Kafka Nexus token.                                              |
| `FORBIDDEN`                                | 403  | Your role is too low for this endpoint.                                            |
| `READ_ONLY`                                | 403  | The daemon is in read-only mode.                                                   |
| `RATE_LIMITED`                             | 429  | Too many live subscriptions.                                                       |
| `NOT_FOUND`                                | 404  | No such API route.                                                                 |
| `NOT_SUPPORTED`                            | 501  | The broker can't do this (for example ACLs without an authorizer).                 |
| `KAFKA_ERROR`                              | 502  | Another Kafka error; `details.kafkaType` names it.                                 |
| `INTERNAL_ERROR`                           | 500  | Unexpected. The response deliberately contains no internals; check the daemon log. |

## Still stuck?

Collect: the daemon version (`GET /api/health`), the failing endpoint's full JSON error, `GET /api/clusters/<id>/status`, and the log lines around the failure (they never contain secrets). Open an issue with those.
