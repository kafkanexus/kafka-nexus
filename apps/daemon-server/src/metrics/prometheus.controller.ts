import { Controller, Get, Inject, Res } from "@nestjs/common";
import type { Response } from "express";
import { ClusterService } from "../cluster/cluster.service";
import { MetricsCollector } from "./collector.service";
import { DAEMON_VERSION, MetricsService } from "./metrics.service";
import { renderPrometheus, type Metric } from "./prometheus";
import { KAFKA_MANAGER } from "../kafka/kafka.module";
import type { KafkaClientManager } from "@kafka-nexus/core";
import { ConnectionState, SchemaRegistryStatus } from "@kafka-nexus/shared-dto";

/** Prometheus text exposition at /metrics (same auth as the API: `Authorization: Bearer <token>`). */
@Controller("metrics")
export class PrometheusController {
  constructor(
    @Inject(ClusterService) private readonly clusters: ClusterService,
    @Inject(MetricsService) private readonly metrics: MetricsService,
    @Inject(MetricsCollector) private readonly collector: MetricsCollector,
    @Inject(KAFKA_MANAGER) private readonly manager: KafkaClientManager,
  ) {}

  @Get()
  async scrape(@Res() res: Response): Promise<void> {
    const m: Metric[] = [
      {
        name: "kafka_nexus_up",
        help: "1 while the daemon is running",
        type: "gauge",
        samples: [{ value: 1 }],
      },
      {
        name: "kafka_nexus_build_info",
        help: "Daemon version",
        type: "gauge",
        samples: [{ labels: { version: DAEMON_VERSION }, value: 1 }],
      },
    ];

    const clusterUp: Metric = {
      name: "kafka_nexus_cluster_up",
      help: "1 if the cluster's brokers are reachable",
      type: "gauge",
      samples: [],
    };

    const registryUp: Metric = {
      name: "kafka_nexus_schema_registry_up",
      help: "1 if the Schema Registry answers (only clusters with one)",
      type: "gauge",
      samples: [],
    };

    const brokers: Metric = {
      name: "kafka_nexus_cluster_brokers",
      help: "Brokers reported by the cluster",
      type: "gauge",
      samples: [],
    };

    const topics: Metric = {
      name: "kafka_nexus_cluster_topics",
      help: "Topics in the cluster",
      type: "gauge",
      samples: [],
    };

    const partitions: Metric = {
      name: "kafka_nexus_cluster_partitions",
      help: "Partitions in the cluster",
      type: "gauge",
      samples: [],
    };

    const urp: Metric = {
      name: "kafka_nexus_cluster_under_replicated_partitions",
      help: "Partitions whose ISR is smaller than the replica set",
      type: "gauge",
      samples: [],
    };

    const offline: Metric = {
      name: "kafka_nexus_cluster_offline_partitions",
      help: "Partitions without a leader",
      type: "gauge",
      samples: [],
    };

    const lag: Metric = {
      name: "kafka_nexus_consumer_group_lag",
      help: "Total lag (records) of a consumer group",
      type: "gauge",
      samples: [],
    };

    const rate: Metric = {
      name: "kafka_nexus_topic_records_per_second",
      help: "Records appended per second (sampled; at most 200 topics per cluster)",
      type: "gauge",
      samples: [],
    };

    const streams: Metric = {
      name: "kafka_nexus_tail_streams_active",
      help: "Live message tails currently open",
      type: "gauge",
      samples: [],
    };

    const sampleAge: Metric = {
      name: "kafka_nexus_collector_last_run_timestamp_seconds",
      help: "When the history collector last sampled the cluster",
      type: "gauge",
      samples: [],
    };

    for (const c of this.clusters.list()) {
      const labels = { cluster: c.id };
      const status = await this.metrics.getClusterStatus(c.id);

      clusterUp.samples.push({ labels, value: status.state === ConnectionState.unavailable ? 0 : 1 });

      if (status.schemaRegistry !== SchemaRegistryStatus.not_configured)
        registryUp.samples.push({ labels, value: status.schemaRegistry === SchemaRegistryStatus.ok ? 1 : 0 });

      brokers.samples.push({ labels, value: status.brokers.length });
      streams.samples.push({ labels, value: this.manager.consumers(c.id).activeStreams });
      const snap = this.collector.snapshot(c.id);

      if (!snap) continue;

      topics.samples.push({ labels, value: snap.topics });
      partitions.samples.push({ labels, value: snap.partitions });
      urp.samples.push({ labels, value: snap.underReplicated });
      offline.samples.push({ labels, value: snap.offline });
      sampleAge.samples.push({ labels, value: Math.round(snap.at / 1000) });

      for (const [group, v] of Object.entries(snap.groupLag))
        lag.samples.push({ labels: { cluster: c.id, group }, value: v });

      for (const [topic, v] of Object.entries(snap.topicRates))
        rate.samples.push({ labels: { cluster: c.id, topic }, value: v });
    }

    m.push(clusterUp, registryUp, brokers, topics, partitions, urp, offline, lag, rate, streams, sampleAge);
    res.type("text/plain; version=0.0.4; charset=utf-8").send(renderPrometheus(m));
  }
}
