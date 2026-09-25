import { Inject, Injectable, Logger, type OnApplicationShutdown, type OnModuleInit } from "@nestjs/common";
import type { ClusterStatus, HistoryPoint } from "@kafka-nexus/shared-dto";
import { ConnectionState } from "@kafka-nexus/shared-dto";
import { ClusterService } from "../cluster/cluster.service";
import { NEXUS_CONFIG, type NexusConfig } from "../config/config";
import { MetricsService } from "./metrics.service";
import { TimeSeries } from "./time-series";

const MAX_TOPICS_SAMPLED = 200;
const MAX_GROUPS_SAMPLED = 100;
const TAIL_GROUP_PREFIX = "kafka-nexus-tail-";

export interface ClusterSnapshot {
  at: number;
  durationMs: number;
  status: ClusterStatus;
  topics: number;
  partitions: number;
  underReplicated: number;
  offline: number;
  groupLag: Record<string, number>;
  topicRates: Record<string, number>;
}

/**
 * Samples every cluster on an interval (no overlapping runs) into bounded in-memory series: total lag per
 * consumer group and records/second per topic. Feeds the history endpoints and /metrics. Cost is capped:
 * at most 200 topics and 100 groups per cluster per sample, with small concurrency.
 */
@Injectable()
export class MetricsCollector implements OnModuleInit, OnApplicationShutdown {
  private readonly logger = new Logger("Collector");
  private readonly lag = new Map<string, Map<string, TimeSeries>>();
  private readonly throughput = new Map<
    string,
    Map<string, { series: TimeSeries; last?: { end: number; t: number } }>
  >();
  private readonly snapshots = new Map<string, ClusterSnapshot>();
  private timer?: NodeJS.Timeout;
  private running = false;
  private stopped = false;

  constructor(
    @Inject(NEXUS_CONFIG) private readonly config: NexusConfig,
    @Inject(ClusterService) private readonly clusters: ClusterService,
    @Inject(MetricsService) private readonly metrics: MetricsService,
  ) {}

  get enabled(): boolean {
    return this.config.metricsIntervalMs > 0;
  }

  get intervalMs(): number {
    return this.config.metricsIntervalMs;
  }

  onModuleInit(): void {
    if (this.enabled) this.schedule(0);
  }

  onApplicationShutdown(): void {
    this.stopped = true;

    if (this.timer) clearTimeout(this.timer);
  }

  private schedule(delay: number): void {
    if (this.stopped) return;

    this.timer = setTimeout(() => {
      void this.collectOnce().finally(() => this.schedule(this.config.metricsIntervalMs));
    }, delay);
    this.timer.unref();
  }

  /** One sampling pass over all clusters. Safe to call directly (tests); skips if a pass is running. */
  async collectOnce(): Promise<void> {
    if (this.running) return;

    this.running = true;

    try {
      await Promise.all(
        this.clusters
          .list()
          .map((c) =>
            this.sampleCluster(c.id).catch((err: unknown) =>
              this.logger.warn(`sample of ${c.id} failed: ${err instanceof Error ? err.name : "error"}`),
            ),
          ),
      );
    } finally {
      this.running = false;
    }
  }

  private async sampleCluster(clusterId: string): Promise<void> {
    const started = Date.now();
    const status = await this.metrics.getClusterStatus(clusterId);

    const snap: ClusterSnapshot = {
      at: started,
      durationMs: 0,
      status,
      topics: 0,
      partitions: 0,
      underReplicated: 0,
      offline: 0,
      groupLag: {},
      topicRates: {},
    };

    if (status.state !== ConnectionState.unavailable) {
      const admin = this.clusters.admin(clusterId);
      const topics = await admin.listTopics();

      snap.topics = topics.length;

      for (const t of topics) {
        snap.partitions += t.partitionCount;
        snap.underReplicated += t.underReplicatedPartitions;
        snap.offline += t.offlinePartitions;
      }

      const names = topics
        .filter((t) => !t.isInternal)
        .map((t) => t.name)
        .slice(0, MAX_TOPICS_SAMPLED);

      const ends = await admin.topicLogEndTotals(names);
      const tmap = this.throughput.get(clusterId) ?? new Map();

      this.throughput.set(clusterId, tmap);

      for (const [name, end] of Object.entries(ends)) {
        const entry = tmap.get(name) ?? { series: new TimeSeries(this.config.metricsRetentionPoints) };

        tmap.set(name, entry);

        if (entry.last && started > entry.last.t) {
          const rate = Math.max(0, (end - entry.last.end) / ((started - entry.last.t) / 1000));

          entry.series.push(started, Number(rate.toFixed(3)));
          snap.topicRates[name] = rate;
        }

        entry.last = { end, t: started };
      }

      for (const name of [...tmap.keys()]) if (!(name in ends) && !names.includes(name)) tmap.delete(name);

      const groups = (await admin.listConsumerGroups())
        .filter((g) => !g.groupId.startsWith(TAIL_GROUP_PREFIX))
        .slice(0, MAX_GROUPS_SAMPLED);

      const gmap = this.lag.get(clusterId) ?? new Map();

      this.lag.set(clusterId, gmap);

      const lags = await Promise.all(
        groups.map((g) =>
          admin
            .getConsumerGroupLag(g.groupId)
            .then((l) => [g.groupId, l.totalLag] as const)
            .catch(() => undefined),
        ),
      );

      for (const r of lags) {
        if (!r) continue;

        const series = gmap.get(r[0]) ?? new TimeSeries(this.config.metricsRetentionPoints);

        gmap.set(r[0], series);
        series.push(started, r[1]);
        snap.groupLag[r[0]] = r[1];
      }

      for (const g of [...gmap.keys()]) if (!groups.some((x) => x.groupId === g)) gmap.delete(g);
    }

    snap.durationMs = Date.now() - started;
    this.snapshots.set(clusterId, snap);
  }

  lagHistory(clusterId: string, groupId: string): HistoryPoint[] {
    return this.lag.get(clusterId)?.get(groupId)?.snapshot() ?? [];
  }

  throughputHistory(clusterId: string, topic: string): HistoryPoint[] {
    return this.throughput.get(clusterId)?.get(topic)?.series.snapshot() ?? [];
  }

  snapshot(clusterId: string): ClusterSnapshot | undefined {
    return this.snapshots.get(clusterId);
  }
}
