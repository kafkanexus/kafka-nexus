import { Inject, Injectable } from "@nestjs/common";
import type {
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
    });
  }
}
