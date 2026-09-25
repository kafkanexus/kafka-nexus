import { Controller, Get, Inject, Query } from "@nestjs/common";
import { z } from "zod";
import {
  ClusterQuerySchema,
  ConsumerGroupIdSchema,
  TopicNameSchema,
  type LagHistory,
  type ThroughputHistory,
} from "@kafka-nexus/shared-dto";
import { ClusterService } from "../cluster/cluster.service";
import { ZodPipe } from "../common/zod.pipe";
import { MetricsCollector } from "./collector.service";

const LagQuery = ClusterQuerySchema.extend({ group: ConsumerGroupIdSchema });
const ThroughputQuery = ClusterQuerySchema.extend({ topic: TopicNameSchema });

/** Recent history (in memory; resets when the daemon restarts). Empty `points` until enough samples exist. */
@Controller("metrics")
export class HistoryController {
  constructor(
    @Inject(ClusterService) private readonly clusters: ClusterService,
    @Inject(MetricsCollector) private readonly collector: MetricsCollector,
  ) {}

  @Get("lag")
  lag(@Query(new ZodPipe(LagQuery)) q: z.infer<typeof LagQuery>): LagHistory {
    const cluster = this.clusters.resolve(q.cluster);

    return {
      groupId: q.group,
      intervalMs: this.collector.intervalMs,
      points: this.collector.lagHistory(cluster, q.group),
    };
  }

  @Get("throughput")
  throughput(@Query(new ZodPipe(ThroughputQuery)) q: z.infer<typeof ThroughputQuery>): ThroughputHistory {
    const cluster = this.clusters.resolve(q.cluster);

    return {
      topic: q.topic,
      intervalMs: this.collector.intervalMs,
      points: this.collector.throughputHistory(cluster, q.topic),
    };
  }
}
