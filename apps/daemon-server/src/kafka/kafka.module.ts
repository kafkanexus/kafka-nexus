import {
  Global,
  Inject,
  Injectable,
  Module,
  type DynamicModule,
  type OnApplicationShutdown,
} from "@nestjs/common";
import { KafkaClientManager, type KafkaFactory } from "@kafka-nexus/core";
import { NEXUS_CONFIG, type NexusConfig } from "../config/config";
import { createNexusLogger } from "../common/nexus-logger";

export const KAFKA_MANAGER = Symbol("KAFKA_MANAGER");
export const KAFKA_FACTORY = Symbol("KAFKA_FACTORY");

@Injectable()
class KafkaShutdown implements OnApplicationShutdown {
  constructor(@Inject(KAFKA_MANAGER) private readonly manager: KafkaClientManager) {}

  /** Stops tail consumers first, then closes admin connections, so nothing outlives the process. */
  async onApplicationShutdown(): Promise<void> {
    await this.manager.disconnectAll();
  }
}

@Global()
@Module({})
export class KafkaModule {
  static forRoot(options: { kafkaFactory?: KafkaFactory } = {}): DynamicModule {
    return {
      module: KafkaModule,
      providers: [
        { provide: KAFKA_FACTORY, useValue: options.kafkaFactory },
        {
          provide: KAFKA_MANAGER,
          inject: [NEXUS_CONFIG, KAFKA_FACTORY],
          useFactory: (config: NexusConfig, kafkaFactory?: KafkaFactory) => {
            const manager = new KafkaClientManager({ logger: createNexusLogger("Kafka"), kafkaFactory });
            for (const cluster of config.clusters) manager.registerCluster(cluster);
            return manager;
          },
        },
        KafkaShutdown,
      ],
      exports: [KAFKA_MANAGER],
    };
  }
}
