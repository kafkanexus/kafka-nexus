# Operations

## Health and readiness

| Check                | Use                                                                                                                                        |
| -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| `GET /api/health`    | Liveness/readiness. HTTP 200 while the daemon runs; `status` = `ok` / `degraded` / `down` reflects Kafka. Public, so probes need no token. |
| Docker `HEALTHCHECK` | Built into the image (hits `/api/health`).                                                                                                 |

To fail a readiness probe when Kafka is unreachable, check the body: `curl -sf localhost:4000/api/health | grep -q '"status":"ok"'`.

## Prometheus

Scrape `/metrics` with a **viewer** token:

```yaml
scrape_configs:
  - job_name: kafka-nexus
    metrics_path: /metrics
    authorization:
      type: Bearer
      credentials_file: /etc/prometheus/kafka-nexus.token
    static_configs:
      - targets: ["kafka-nexus.internal:4000"]
```

Metrics are documented in the [API reference](api.md#prometheus-metrics). Example alerts:

```yaml
groups:
  - name: kafka
    rules:
      - alert: KafkaClusterUnreachable
        expr: kafka_nexus_cluster_up == 0
        for: 2m
      - alert: KafkaUnderReplicatedPartitions
        expr: kafka_nexus_cluster_under_replicated_partitions > 0
        for: 5m
      - alert: KafkaOfflinePartitions
        expr: kafka_nexus_cluster_offline_partitions > 0
        for: 1m
      - alert: ConsumerGroupLagGrowing
        expr: kafka_nexus_consumer_group_lag > 10000 and deriv(kafka_nexus_consumer_group_lag[10m]) > 0
        for: 15m
      - alert: KafkaNexusSamplerStalled
        expr: time() - kafka_nexus_collector_last_run_timestamp_seconds > 300
```

The sampler is capped (200 topics and 100 consumer groups per cluster per sample) so monitoring a huge cluster can't overload it.

## Logging

Structured Nest logs go to stdout/stderr (`journalctl` under systemd, `docker logs`). They contain identifiers (cluster id, topic, group, user) and outcomes, **never** credentials, configuration objects or message contents. KafkaJS's own broker-error responses are logged at debug level (they are handled and mapped to API errors).

The **audit log** (who changed what) is separate: see [Security](security.md#audit-log). Persist it with `NEXUS_AUDIT_LOG_FILE` and rotate that file with your normal log rotation (`copytruncate` or restart).

## What runs in the background

| Task                 | Interval                                                             | Purpose                                                               |
| -------------------- | -------------------------------------------------------------------- | --------------------------------------------------------------------- |
| History collector    | `NEXUS_METRICS_INTERVAL_MS` (15 s)                                   | Lag and throughput series, `/metrics` gauges. Skips overlapping runs. |
| Tail-group janitor   | `NEXUS_TAIL_SWEEP_INTERVAL_MS` (10 min; first pass 15 s after start) | Deletes orphaned, member-less `kafka-nexus-tail-*` groups.            |
| Cluster health probe | On demand, cached for 2 s                                            | So many dashboards can't multiply requests against the brokers.       |

## Shutdown and restarts

On `SIGTERM` the daemon stops every live tail (closing each Kafka consumer), waits for temporary consumer groups to be deleted, and closes its Kafka connections. There is no persistent state: a restart loses only in-memory history and the recent-audit ring (the audit _file_, if configured, is append-only).

## Upgrades

Install or pull the new version and restart. Configuration is backwards compatible within a major version; new settings default to safe values. See [CHANGELOG.md](../CHANGELOG.md).
