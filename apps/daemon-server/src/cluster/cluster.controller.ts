import { Controller, Get, Inject, Param } from "@nestjs/common";
import { ClusterIdSchema, type ClusterStatus, type PublicClusterConfig } from "@kafka-nexus/shared-dto";
import { ZodPipe } from "../common/zod.pipe";
import { MetricsService } from "../metrics/metrics.service";
import { ClusterService } from "./cluster.service";

@Controller("clusters")
export class ClusterController {
  constructor(
    @Inject(ClusterService) private readonly clusters: ClusterService,
    @Inject(MetricsService) private readonly metrics: MetricsService,
  ) {}

  /** Configured clusters. Credential-free by construction (PublicClusterConfig). */
  @Get()
  list(): PublicClusterConfig[] {
    return this.clusters.list();
  }

  @Get(":id/status")
  status(@Param("id", new ZodPipe(ClusterIdSchema)) id: string): Promise<ClusterStatus> {
    return this.metrics.getClusterStatus(this.clusters.resolve(id));
  }
}
