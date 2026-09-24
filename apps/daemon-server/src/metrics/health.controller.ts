import { Controller, Get, Inject } from "@nestjs/common";
import type { HealthResponse } from "@kafka-nexus/shared-dto";
import { Public } from "../common/auth";
import { MetricsService } from "./metrics.service";

@Controller("health")
export class HealthController {
  constructor(@Inject(MetricsService) private readonly metrics: MetricsService) {}

  /**
   * Always 200 while the daemon is up; `status` reports Kafka reachability
   * (ok | degraded | down). Exposes cluster ids and states only.
   */
  @Public()
  @Get()
  health(): Promise<HealthResponse> {
    return this.metrics.health();
  }
}
