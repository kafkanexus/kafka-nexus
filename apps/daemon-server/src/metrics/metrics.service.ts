import { Inject, Injectable, Logger, type OnApplicationShutdown } from "@nestjs/common";
import { isNexusError, toNexusError, type KafkaClientManager } from "@kafka-nexus/core";
import type { ApiErrorBody, ClusterStatus, ConsumerGroupLag, HealthResponse } from "@kafka-nexus/shared-dto";
import { ConnectionState, HealthStatus } from "@kafka-nexus/shared-dto";
import { ClusterService } from "../cluster/cluster.service";
import { KAFKA_MANAGER } from "../kafka/kafka.module";

export const DAEMON_VERSION = "0.1.0";
const STATUS_TTL_MS = 2000;

/**
 * Cluster health/lag snapshots. Status probes are coalesced and briefly cached so many dashboards
 * (or a chatty load balancer hitting /health) cannot multiply requests against the brokers.
 */
@Injectable()
export class MetricsService implements OnApplicationShutdown {
  private readonly logger = new Logger("Metrics");
  private readonly startedAt = Date.now();
  private readonly statusCache = new Map<
    string,
    { at: number; value?: ClusterStatus; inflight?: Promise<ClusterStatus> }
  >();
  private readonly stops = new Set<() => void>();

  constructor(
    @Inject(KAFKA_MANAGER) private readonly manager: KafkaClientManager,
    @Inject(ClusterService) private readonly clusters: ClusterService,
  ) {}

  getClusterStatus(clusterId: string): Promise<ClusterStatus> {
    const slot = this.statusCache.get(clusterId) ?? { at: 0 };

    this.statusCache.set(clusterId, slot);

    if (slot.value && Date.now() - slot.at < STATUS_TTL_MS) return Promise.resolve(slot.value);

    slot.inflight ??= this.manager
      .checkHealth(clusterId)
      .then((value) => {
        slot.value = value;
        slot.at = Date.now();

        return value;
      })
      .finally(() => {
        slot.inflight = undefined;
      });

    return slot.inflight;
  }

  getGroupLag(clusterId: string, groupId: string): Promise<ConsumerGroupLag> {
    return this.manager.admin(clusterId).getConsumerGroupLag(groupId);
  }

  async health(): Promise<HealthResponse> {
    const list = this.clusters.list();
    const statuses = await Promise.all(list.map((c) => this.getClusterStatus(c.id)));
    const up = statuses.filter((s) => s.state !== ConnectionState.unavailable).length;
    const healthy = statuses.filter((s) => s.state === ConnectionState.connected).length;

    return {
      status:
        statuses.length > 0 && healthy === statuses.length
          ? HealthStatus.ok
          : up > 0
            ? HealthStatus.degraded
            : HealthStatus.down,
      version: DAEMON_VERSION,
      uptimeSeconds: Math.round((Date.now() - this.startedAt) / 1000),
      clusters: statuses.map((s) => ({ id: s.clusterId, state: s.state })),
    };
  }

  /**
   * Polls `fn` every `intervalMs` (no overlapping runs) until the returned stop function is called.
   * Errors are reported and polling continues, so a transient outage doesn't end a subscription.
   */
  poll<T>(
    fn: () => Promise<T>,
    intervalMs: number,
    onValue: (v: T) => void,
    onError: (e: ApiErrorBody) => void,
  ): () => void {
    let stopped = false;
    let timer: NodeJS.Timeout | undefined;

    const tick = async () => {
      try {
        const v = await fn();

        if (!stopped) onValue(v);
      } catch (err) {
        const ne = isNexusError(err) ? err : toNexusError(err);

        this.logger.debug(`poll failed: ${ne.code}`);

        if (!stopped) onError(ne.toBody());
      }

      if (!stopped) timer = setTimeout(() => void tick(), intervalMs);
    };

    void tick();

    const stop = () => {
      stopped = true;

      if (timer) clearTimeout(timer);

      this.stops.delete(stop);
    };

    this.stops.add(stop);

    return stop;
  }

  onApplicationShutdown(): void {
    for (const stop of [...this.stops]) stop();
  }
}
