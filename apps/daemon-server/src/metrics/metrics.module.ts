import { Global, Module } from "@nestjs/common";
import { MetricsCollector } from "./collector.service";
import { HealthController } from "./health.controller";
import { HistoryController } from "./history.controller";
import { MetricsService } from "./metrics.service";
import { PrometheusController } from "./prometheus.controller";

@Global()
@Module({
  controllers: [HealthController, HistoryController, PrometheusController],
  providers: [MetricsService, MetricsCollector],
  exports: [MetricsService, MetricsCollector],
})
export class MetricsModule {}
