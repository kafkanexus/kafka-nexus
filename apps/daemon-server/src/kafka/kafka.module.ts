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
import { KAFKA_FACTORY, KAFKA_MANAGER } from "./kafka.tokens";
import { TailJanitor } from "./tail-janitor.service";

export { KAFKA_FACTORY, KAFKA_MANAGER };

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
        TailJanitor,
      ],
      exports: [KAFKA_MANAGER, TailJanitor],
    };
  }
}
