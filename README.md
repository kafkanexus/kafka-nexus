<h1 align="center">Kafka Nexus</h1>

<p align="center">
  A fast, secure web UI for Apache Kafka: management and observability in one dashboard.<br>
  Browse clusters, tail and produce messages, tune topics, watch consumer lag, manage ACLs:<br>
  in your browser, in VS Code, or over an API.
</p>

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/overview-dark.png">
  <img alt="Kafka Nexus dashboard: cluster overview" src="docs/images/overview-light.png" width="860">
</picture>
</p>

## Highlights

- **Everything about a cluster at a glance:** brokers and controller, topics with partition leader / replicas / ISR / offsets, consumer groups with per-partition lag and a one-hour trend.
- **Live message tail** with backpressure and bounded memory, JSON pretty-printing, headers, and **Avro / Protobuf / JSON Schema decoding** through your Schema Registry. Tailing never touches a real consumer group's offsets.
- **Safe topic operations:** merge-updates (Kafka's API would silently reset your other overrides), dry-run, confirmation before anything that can delete data, typed-name confirmation to delete a topic, partition add and reassignment.
- **Produce** text, binary or tombstone messages, with keys, headers and partitions.
- **Real security model:** roles (viewer / operator / admin) with per-user tokens, a read-only switch, an audit log of every change, secrets that never leave the daemon, and a daemon that refuses to run open on the network.
- **Secured Kafka:** SASL PLAIN / SCRAM / OAUTHBEARER / AWS IAM, TLS, multiple clusters.
- **Observability:** Prometheus `/metrics`, lag and throughput history, consumer-lag and under-replication signals.
- **Runs anywhere:** one Node process (or one Docker container), an offline-installable tarball, or a tab in VS Code. Light and dark themes, full keyboard support.

<table>
  <tr>
    <td><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/messages-dark.png"><img alt="Live message tail" src="docs/images/messages-light.png"></picture></td>
    <td><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/consumer-groups-dark.png"><img alt="Consumer lag" src="docs/images/consumer-groups-light.png"></picture></td>
  </tr>
  <tr>
    <td align="center"><sub>Live tail with decoded values</sub></td>
    <td align="center"><sub>Consumer lag with trend</sub></td>
  </tr>
</table>

## Screenshots

Every view of the dashboard, shown in your GitHub theme (light or dark). Click a caption for that part of the [feature tour](docs/features.md).

<details>
<summary><b>Show all 13 screenshots</b></summary>
<br>

<table>
  <tr>
    <td width="50%"><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/overview-dark.png"><img alt="Cluster overview: state, brokers, controller, latency, topic and partition counts" src="docs/images/overview-light.png"></picture></td>
    <td width="50%"><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/topics-dark.png"><img alt="Topics table with partition count, replication factor and health" src="docs/images/topics-light.png"></picture></td>
  </tr>
  <tr>
    <td align="center"><sub><a href="docs/features.md#cluster-overview">Cluster overview</a></sub></td>
    <td align="center"><sub><a href="docs/features.md#topics">Topics</a></sub></td>
  </tr>
  <tr>
    <td><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/partitions-dark.png"><img alt="Partition table showing leader, replicas, ISR and offsets, with a throughput trend" src="docs/images/partitions-light.png"></picture></td>
    <td><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/configuration-dark.png"><img alt="Topic configuration editor with overrides listed first" src="docs/images/configuration-light.png"></picture></td>
  </tr>
  <tr>
    <td align="center"><sub><a href="docs/features.md#partitions">Partitions: leader, replicas, ISR, offsets</a></sub></td>
    <td align="center"><sub><a href="docs/features.md#topic-configuration">Topic configuration</a></sub></td>
  </tr>
  <tr>
    <td><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/messages-dark.png"><img alt="Live message tail with a decoded JSON value in the detail pane" src="docs/images/messages-light.png"></picture></td>
    <td><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/produce-dark.png"><img alt="Produce form with key, JSON value and headers" src="docs/images/produce-light.png"></picture></td>
  </tr>
  <tr>
    <td align="center"><sub><a href="docs/features.md#live-messages">Live message tail</a></sub></td>
    <td align="center"><sub><a href="docs/features.md#producing-messages">Producing messages</a></sub></td>
  </tr>
  <tr>
    <td><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/consumer-groups-dark.png"><img alt="Consumer group with per-partition lag and a total-lag trend" src="docs/images/consumer-groups-light.png"></picture></td>
    <td><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/settings-dark.png"><img alt="Topic settings: add partitions, reassign partitions, delete topic" src="docs/images/settings-light.png"></picture></td>
  </tr>
  <tr>
    <td align="center"><sub><a href="docs/features.md#consumer-groups-and-lag">Consumer groups and lag</a></sub></td>
    <td align="center"><sub><a href="docs/features.md#settings-admin">Topic settings (admin)</a></sub></td>
  </tr>
  <tr>
    <td><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/acls-dark.png"><img alt="ACL list with allow and deny entries and a create form" src="docs/images/acls-light.png"></picture></td>
    <td><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/audit-dark.png"><img alt="Audit log of who did what and the outcome" src="docs/images/audit-light.png"></picture></td>
  </tr>
  <tr>
    <td align="center"><sub><a href="docs/features.md#access-control-lists-admin">Access control lists (admin)</a></sub></td>
    <td align="center"><sub><a href="docs/features.md#audit-log-admin">Audit log (admin)</a></sub></td>
  </tr>
  <tr>
    <td><img alt="Kafka Nexus dashboard inside VS Code, tailing a topic" src="docs/images/vscode-messages-dark.png"></td>
    <td><img alt="Cluster overview inside VS Code" src="docs/images/vscode-overview-dark.png"></td>
  </tr>
  <tr>
    <td align="center"><sub><a href="docs/vscode.md">In VS Code: live tail</a></sub></td>
    <td align="center"><sub><a href="docs/vscode.md">In VS Code: cluster overview</a></sub></td>
  </tr>
  <tr>
    <td colspan="2" align="center"><picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/token-prompt-dark.png"><img alt="Token prompt shown when the daemon requires authentication" src="docs/images/token-prompt-light.png" width="420"></picture></td>
  </tr>
  <tr>
    <td colspan="2" align="center"><sub><a href="docs/features.md#roles-and-read-only-mode">API token prompt (authentication on)</a></sub></td>
  </tr>
</table>

</details>

## Quick start

**Docker** (includes a demo Kafka):

```bash
echo "NEXUS_API_TOKEN=$(openssl rand -hex 24)" > .env
docker compose up -d --build        # then open http://localhost:4000 and enter the token
```

**npm**, against your own cluster (Node.js 22+):

```bash
npm install --prefix ~/kafka-nexus ./kafka-nexus-0.1.1.tgz     # or the -offline tarball, no registry needed
KAFKA_BROKERS=broker1:9092 ~/kafka-nexus/node_modules/.bin/kafka-nexus start
```

**From source:**

```bash
pnpm install && docker compose -f docker-compose.dev.yml up -d && pnpm dev     # http://localhost:5173
```

**Check a change locally** (the same jobs as GitHub CI, Docker required):

```bash
make ci            # lint, format, typecheck, tests, build, packaging, Docker image + smoke test, browser e2e
make integration   # real-cluster suites: 3 brokers, Schema Registry, SASL/TLS/ACLs
```

See [Local CI](docs/development.md#local-ci).

## Documentation

Full documentation lives in [`docs/`](docs/README.md):
[Getting started](docs/getting-started.md) ·
[Feature tour](docs/features.md) ·
[Deployment](docs/deployment.md) ·
[Configuration](docs/configuration.md) ·
[Connecting to Kafka](docs/kafka-connections.md) ·
[Security](docs/security.md) ·
[API](docs/api.md) ·
[Troubleshooting](docs/troubleshooting.md) ·
[Operations](docs/operations.md) ·
[VS Code](docs/vscode.md) ·
[Architecture](docs/architecture.md) ·
[Development](docs/development.md)

## How it fits together

```mermaid
flowchart LR
  B["Browser dashboard"] --> D
  V["VS Code extension"] --> D
  P["Prometheus / scripts"] --> D
  D["Kafka Nexus daemon<br/>REST · Socket.IO · /metrics"] --> K[(Kafka)]
  D --> S[(Schema Registry)]
```

A single daemon is the only thing that talks to Kafka; the dashboard, the VS Code extension and your scripts speak its API. See [Architecture](docs/architecture.md).

## What's verified

The unit and integration suites (300 tests, fake broker) run in CI and locally with `make ci`. On top of that, the daemon has been validated **against real Kafka 3.9**: a plain broker; a secured broker (SASL_SSL with SCRAM-SHA-512 and PLAIN, SASL_PLAINTEXT with SCRAM-SHA-256, OAUTHBEARER, ACLs, wrong password / untrusted certificate / missing permission); a 3-broker cluster (replication, partition reassignment, a real broker outage); and a real Confluent Schema Registry. Browser end-to-end tests (19, Playwright) cover the dashboard, roles, and the VS Code webview running through the real host bridge. [What has _not_ been tested](docs/kafka-connections.md#what-has-been-tested): AWS MSK IAM, a real OAuth identity provider, Confluent Cloud, Redpanda, mTLS, and Kafka versions other than 3.9.

## License

Proprietary. See [LICENSE](LICENSE). Security issues: see [SECURITY.md](SECURITY.md).
