import { Module, type DynamicModule } from "@nestjs/common";
import { APP_GUARD, APP_INTERCEPTOR } from "@nestjs/core";
import type { KafkaFactory } from "@kafka-nexus/core";
import { AclModule } from "./acl/acl.module";
import { AuditInterceptor } from "./audit/audit.interceptor";
import { AuthGuard } from "./auth/auth.guard";
import { AuthModule } from "./auth/auth.module";
import { ResponseEnvelopeInterceptor } from "./common/response.interceptor";
import { NEXUS_CONFIG, type NexusConfig } from "./config/config";
import { ClusterModule } from "./cluster/cluster.module";
import { ConsumerGroupModule } from "./consumer-group/consumer-group.module";
import { GatewayModule } from "./gateway/gateway.module";
import { KafkaModule } from "./kafka/kafka.module";
import { MetricsModule } from "./metrics/metrics.module";
import { SchemaModule } from "./schema/schema.module";
import { TopicModule } from "./topic/topic.module";

export interface AppModuleOptions {
  config: NexusConfig;
  /** Test seam: substitute the Kafka client implementation. */
  kafkaFactory?: KafkaFactory;
}

@Module({})
export class AppModule {
  static forRoot(options: AppModuleOptions): DynamicModule {
    return {
      module: AppModule,
      global: true,
      imports: [
        KafkaModule.forRoot({ kafkaFactory: options.kafkaFactory }),
        AuthModule,
        ClusterModule,
        MetricsModule,
        TopicModule,
        AclModule,
        ConsumerGroupModule,
        SchemaModule,
        GatewayModule,
      ],
      providers: [
        { provide: NEXUS_CONFIG, useValue: options.config },
        { provide: APP_GUARD, useClass: AuthGuard },
        { provide: APP_INTERCEPTOR, useClass: AuditInterceptor },
        { provide: APP_INTERCEPTOR, useClass: ResponseEnvelopeInterceptor },
      ],
      exports: [NEXUS_CONFIG],
    };
  }
}
