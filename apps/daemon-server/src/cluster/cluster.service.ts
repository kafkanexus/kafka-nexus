import { Inject, Injectable } from "@nestjs/common";
import {
  NexusError,
  type AdminService,
  type ConsumerService,
  type KafkaClientManager,
  type ProducerService,
} from "@kafka-nexus/core";
import type { PublicClusterConfig } from "@kafka-nexus/shared-dto";
import { KAFKA_MANAGER } from "../kafka/kafka.module";

/** Resolves the optional `?cluster=` selector and hands out core services for it. */
@Injectable()
export class ClusterService {
  constructor(@Inject(KAFKA_MANAGER) private readonly manager: KafkaClientManager) {}

  list(): PublicClusterConfig[] {
    return this.manager.listClusters();
  }

  resolve(clusterId?: string): string {
    const id = clusterId ?? this.manager.defaultClusterId;

    if (!id || !this.manager.hasCluster(id)) {
      throw new NexusError(
        "CLUSTER_NOT_FOUND",
        clusterId ? `Unknown cluster "${clusterId}"` : "No clusters are configured",
        {
          details: clusterId ? { cluster: clusterId } : undefined,
        },
      );
    }

    return id;
  }

  admin(clusterId?: string): AdminService {
    return this.manager.admin(this.resolve(clusterId));
  }

  consumers(clusterId?: string): ConsumerService {
    return this.manager.consumers(this.resolve(clusterId));
  }

  producer(clusterId?: string): ProducerService {
    return this.manager.producer(this.resolve(clusterId));
  }

  schemaRegistry(clusterId?: string) {
    return this.manager.schemaRegistry(this.resolve(clusterId));
  }
}
