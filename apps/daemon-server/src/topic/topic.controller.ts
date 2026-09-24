import { Body, Controller, Get, Inject, Param, Patch, Query } from "@nestjs/common";
import {
  ClusterQuerySchema,
  TopicConfigOverrideSchema,
  TopicNameSchema,
  type ClusterQuery,
  type TopicConfigOverride,
  type TopicConfigs,
  type TopicConfigUpdateResult,
  type TopicMetadata,
} from "@kafka-nexus/shared-dto";
import { ZodPipe } from "../common/zod.pipe";
import { TopicService } from "./topic.service";

const topicName = () => new ZodPipe(TopicNameSchema, "INVALID_TOPIC");
const clusterQuery = () => new ZodPipe(ClusterQuerySchema);

@Controller("topics")
export class TopicController {
  constructor(@Inject(TopicService) private readonly topics: TopicService) {}

  @Get()
  list(@Query(clusterQuery()) q: ClusterQuery): Promise<TopicMetadata[]> {
    return this.topics.list(q.cluster);
  }

  @Get(":name")
  get(
    @Param("name", topicName()) name: string,
    @Query(clusterQuery()) q: ClusterQuery,
  ): Promise<TopicMetadata> {
    return this.topics.get(name, q.cluster);
  }

  @Get(":name/configs")
  configs(
    @Param("name", topicName()) name: string,
    @Query(clusterQuery()) q: ClusterQuery,
  ): Promise<TopicConfigs> {
    return this.topics.configs(name, q.cluster);
  }

  @Patch(":name/configs")
  updateConfigs(
    @Param("name", topicName()) name: string,
    @Query(clusterQuery()) q: ClusterQuery,
    @Body(new ZodPipe(TopicConfigOverrideSchema)) body: TopicConfigOverride,
  ): Promise<TopicConfigUpdateResult> {
    return this.topics.updateConfigs(name, body, q.cluster);
  }
}
