import { Inject, Injectable } from "@nestjs/common";
import type {
  CreateTopic,
  PartitionReassignment,
  ProduceRequest,
  ProduceResult,
  TopicConfigOverride,
  TopicConfigs,
  TopicConfigUpdateResult,
  TopicMetadata,
} from "@kafka-nexus/shared-dto";
import { ClusterService } from "../cluster/cluster.service";

@Injectable()
export class TopicService {
  constructor(@Inject(ClusterService) private readonly clusters: ClusterService) {}

  list(cluster?: string): Promise<TopicMetadata[]> {
    return this.clusters.admin(cluster).listTopics();
  }

  get(name: string, cluster?: string): Promise<TopicMetadata> {
    return this.clusters.admin(cluster).getTopic(name);
  }

  configs(name: string, cluster?: string): Promise<TopicConfigs> {
    return this.clusters.admin(cluster).getTopicConfigs(name);
  }

  updateConfigs(name: string, body: TopicConfigOverride, cluster?: string): Promise<TopicConfigUpdateResult> {
    return this.clusters.admin(cluster).updateTopicConfigs(name, body.configs, {
      dryRun: body.dryRun,
      allowDestructive: body.allowDestructive,
      reset: body.reset,
    });
  }

  create(body: CreateTopic, cluster?: string): Promise<TopicMetadata> {
    return this.clusters.admin(cluster).createTopic(body);
  }

  delete(name: string, confirmName: string, cluster?: string): Promise<void> {
    return this.clusters.admin(cluster).deleteTopic(name, confirmName);
  }

  increasePartitions(name: string, totalCount: number, cluster?: string): Promise<TopicMetadata> {
    return this.clusters.admin(cluster).increasePartitions(name, totalCount);
  }

  reassign(
    name: string,
    partitions: Array<{ partition: number; replicas: number[] }>,
    cluster?: string,
  ): Promise<void> {
    return this.clusters.admin(cluster).reassignPartitions(name, partitions);
  }

  reassignments(name: string | undefined, cluster?: string): Promise<PartitionReassignment[]> {
    return this.clusters.admin(cluster).listReassignments(name);
  }

  produce(name: string, body: ProduceRequest, cluster?: string): Promise<ProduceResult> {
    return this.clusters.producer(cluster).produce(name, body);
  }
}
