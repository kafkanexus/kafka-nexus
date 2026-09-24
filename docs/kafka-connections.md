# Connecting to Kafka

Kafka Nexus talks to Kafka through [KafkaJS](https://kafka.js.org). This page has copy-paste recipes for each security setup and states plainly what has and hasn't been verified against real brokers.

## What has been tested

Every row below was exercised **against real brokers** with the verification tools in `.claude/tools/` (full suite: health, topics, offsets, configs, lag, live tails, produce, topic lifecycle, audit, metrics). The environments are in `docker/`.

| Setup                                                        | Result                                                                                                                    |
| ------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------- |
| Apache Kafka 3.9.0 (KRaft), `PLAINTEXT`                      | ✔ full suite                                                                                                              |
| `SASL_SSL` + `SCRAM-SHA-512` (custom CA, ACL authorizer on)  | ✔ full suite incl. ACL management                                                                                         |
| `SASL_SSL` + `PLAIN`                                         | ✔ full suite                                                                                                              |
| `SASL_PLAINTEXT` + `SCRAM-SHA-256`                           | ✔ full suite                                                                                                              |
| `SASL_PLAINTEXT` + `OAUTHBEARER` (OAuth2 client credentials) | ✔ full suite, against a mock identity provider and Kafka's unsecured-token validator                                      |
| Wrong password / untrusted certificate / missing ACLs        | ✔ correct, secret-free errors (`AUTHENTICATION_FAILED`, `BROKER_UNAVAILABLE` with the TLS reason, `AUTHORIZATION_FAILED`) |
| 3-broker cluster, replication factor 3                       | ✔ full suite + partition reassignment + a real broker outage and recovery                                                 |
| Confluent Schema Registry 7.7.1                              | ✔ Avro, Protobuf and JSON Schema decoding                                                                                 |

**Not verified:** AWS MSK IAM (configuration and unit tests only), a real OAuth identity provider, Confluent Cloud, Redpanda, ZooKeeper-mode clusters, Schema Registry with authentication, client TLS certificates (mTLS), and Kafka versions other than 3.9. These should work, since they use standard Kafka protocols, but we haven't seen them run. If you try one, please report how it went.

## Plain (local / trusted network)

```bash
KAFKA_BROKERS=localhost:9092
```

## TLS only

```bash
KAFKA_BROKERS=broker1:9093,broker2:9093
KAFKA_SECURITY_PROTOCOL=SSL
KAFKA_SSL_CA_FILE=/etc/ssl/kafka-ca.pem       # omit if your brokers use a publicly trusted CA
```

## SASL/SCRAM over TLS (recommended)

```bash
KAFKA_BROKERS=broker1:9093,broker2:9093
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISM=scram-sha-512            # or scram-sha-256
KAFKA_SASL_USERNAME=svc-nexus
KAFKA_SASL_PASSWORD=…
KAFKA_SSL_CA_FILE=/etc/ssl/kafka-ca.pem
```

## SASL/PLAIN

```bash
KAFKA_SECURITY_PROTOCOL=SASL_SSL              # always use TLS with PLAIN: the password is otherwise sent in clear
KAFKA_SASL_MECHANISM=plain
KAFKA_SASL_USERNAME=…
KAFKA_SASL_PASSWORD=…
```

## OAUTHBEARER (OAuth2 client credentials)

The daemon fetches tokens from your identity provider with the client-credentials grant (client id and secret as HTTP Basic auth), caches them until 30 seconds before expiry, and shares one in-flight request between concurrent callers.

```bash
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISM=oauthbearer
KAFKA_OAUTH_TOKEN_ENDPOINT=https://idp.example.com/oauth2/token
KAFKA_OAUTH_CLIENT_ID=kafka-nexus
KAFKA_OAUTH_CLIENT_SECRET=…
KAFKA_OAUTH_SCOPE=kafka                       # optional
```

## AWS MSK with IAM

```bash
KAFKA_BROKERS=b-1.mycluster.xxxxxx.c1.kafka.us-east-1.amazonaws.com:9098
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISM=aws
KAFKA_AWS_AUTHORIZATION_IDENTITY=…
KAFKA_AWS_ACCESS_KEY_ID=…
KAFKA_AWS_SECRET_ACCESS_KEY=…
KAFKA_AWS_SESSION_TOKEN=…                     # if using temporary credentials
```

_Configuration and code paths are unit-tested; this has not been run against MSK._

## Schema Registry

```bash
SCHEMA_REGISTRY_URL=https://registry.example.com
SCHEMA_REGISTRY_USERNAME=…                    # optional (HTTP Basic)
SCHEMA_REGISTRY_PASSWORD=…
```

With a registry configured, values in the **Confluent wire format** (a zero byte, a 4-byte schema id, then the payload) are decoded:

| Schema type | Decoding                                                                                                                                           |
| ----------- | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| Avro        | Full (records, unions, logical types as their underlying values). `long` values are shown as JSON numbers, so integers beyond 2^53 lose precision. |
| Protobuf    | Full, using the message-index header to pick the message type; `int64` is shown as a string to keep precision; enums as names.                     |
| JSON Schema | The payload is parsed and pretty-printed.                                                                                                          |

Limits: schemas that use **references/imports** aren't decoded (the row explains why); the value must be framed in the Confluent format (other framings show as raw bytes); decoded output over 256 KiB isn't shown.

## Several clusters

Use `NEXUS_CLUSTERS_FILE` ([format](configuration.md#multiple-clusters)). Each cluster has its own credentials, TLS and Schema Registry settings.

## Kafka permissions

The daemon uses a normal Kafka principal, so Kafka's ACLs apply to everything it does. See the [permission table](security.md#connecting-to-kafka-securely) for what each feature needs. Missing permissions surface as `AUTHORIZATION_FAILED` with the Kafka error type in the details.

## Advertised listeners (the #1 first-run problem)

Kafka returns the broker addresses **it advertises** in its metadata, and clients then connect to those. If `advertised.listeners` isn't reachable from where the daemon runs (a container, another network, a bastion), the bootstrap connection works but everything else times out. Fix the broker's advertised address, or run the daemon where it resolves. See [Troubleshooting](troubleshooting.md#the-cluster-is-unavailable-but-the-bootstrap-address-is-correct).
