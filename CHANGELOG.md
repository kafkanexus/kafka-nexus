# Changelog

All notable changes to Kafka Nexus. Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow [SemVer](https://semver.org/).

## [Unreleased]

## [0.1.0]

First release.

### Added

- **Cluster management:** multiple clusters; brokers, controller, health; topics with partition leader / replicas / ISR / offsets; consumer groups with per-partition and total lag; topic configuration (read, safe merge-update, reset overrides, dry-run, destructive-change confirmation); create/delete topics, add partitions, partition reassignment; ACL management.
- **Messages:** live tail over WebSocket (last-N / latest / earliest, per partition) with backpressure and bounded buffers; produce (text, base64, headers, tombstones); Schema Registry decoding for Avro, Protobuf and JSON Schema.
- **Security:** SASL PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512 / OAUTHBEARER (client credentials) / AWS MSK IAM; TLS; roles (viewer / operator / admin) with per-user tokens; read-only mode; audit log; secrets never leave the daemon.
- **Observability:** consumer-lag and throughput history, Prometheus `/metrics`.
- **Clients:** web dashboard (React), VS Code extension (the same dashboard in a sandboxed webview).
- **Packaging:** npm tarball (registry and fully offline variants), Docker image, systemd-friendly CLI (`kafka-nexus start`, `kafka-nexus token create`).
