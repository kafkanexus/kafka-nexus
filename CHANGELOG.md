# Changelog

All notable changes to Kafka Nexus. Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow [SemVer](https://semver.org/).

## [Unreleased]

## [0.1.2] - 2026-12-29

### Changed

- **Dependency updates.** Runtime: NestJS 11.2.8, `@tanstack/react-query`, `@tanstack/react-virtual`, and `tailwind-merge` 2.6.2. Build, lint, and tests: Vite 7.3.8, PostCSS, Autoprefixer, Turborepo, Prettier, `typescript-eslint`, `globals`, `@testing-library/user-event`, and Playwright 1.65.0.

### Fixed

- **Outage E2E test stability.** Waited for the cluster status before stopping the daemon in the broker-outage test.

## [0.1.1] - 2026-10-23

### Fixed

- **Topic config edits no longer revert a change made a moment earlier on multi-broker (KRaft) clusters.** Each config read can be answered by a different broker, and a broker that had not yet applied the previous edit made the next edit (or reset) re-send the old value. About 1 in 5 back-to-back edits were lost on a 3-broker cluster. Kafka Nexus now waits until a broker reports its own last write before merging or answering, and also stopped silently skipping a reset in the same situation.
- **The dashboard loads when Kafka Nexus is installed under a hidden directory.** Every page load returned a 500 when the install path contained a directory starting with a dot, such as `npm install -g` under nvm (`~/.nvm/...`) or an install in `~/.local`.
- **The VS Code extension package no longer contains build logs, and now ships its licence.** A `.vsix` built locally included the `.turbo/*.log` files, which record the absolute paths of the build machine (home directory included), and `vsce` warned that no LICENSE file was found.

### Changed

- **Dependency updates.** Runtime: NestJS, Socket.IO 4.8.4, protobufjs 8.8.1, zod 4.6.7, React 19.3.1, TanStack Query 5.104.4 and TanStack Virtual 3.14.21. Build and tests: Vite 7.3.7 and Vitest 4.

## [0.1.0]

First release.

### Added

- **Cluster management:** multiple clusters; brokers, controller, health; topics with partition leader / replicas / ISR / offsets; consumer groups with per-partition and total lag; topic configuration (read, safe merge-update, reset overrides, dry-run, destructive-change confirmation); create/delete topics, add partitions, partition reassignment; ACL management.
- **Messages:** live tail over WebSocket (last-N / latest / earliest, per partition) with backpressure and bounded buffers; produce (text, base64, headers, tombstones); Schema Registry decoding for Avro, Protobuf and JSON Schema.
- **Security:** SASL PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512 / OAUTHBEARER (client credentials) / AWS MSK IAM; TLS; roles (viewer / operator / admin) with per-user tokens; read-only mode; audit log; secrets never leave the daemon.
- **Observability:** consumer-lag and throughput history, Prometheus `/metrics`.
- **Clients:** web dashboard (React), VS Code extension (the same dashboard in a sandboxed webview).
- **Packaging:** npm tarball (registry and fully offline variants), Docker image, systemd-friendly CLI (`kafka-nexus start`, `kafka-nexus token create`).
