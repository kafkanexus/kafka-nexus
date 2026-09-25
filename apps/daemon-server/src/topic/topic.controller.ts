import { Body, Controller, Delete, Get, HttpCode, Inject, Param, Patch, Post, Query } from "@nestjs/common";
import {
  ClusterQuerySchema,
  CreateTopicSchema,
  DeleteTopicSchema,
  IncreasePartitionsSchema,
  ProduceRequestSchema,
  ReassignPartitionsSchema,
  TopicConfigOverrideSchema,
  TopicNameSchema,
  type ClusterQuery,
  type CreateTopic,
  type DeleteTopic,
  type IncreasePartitions,
  type PartitionReassignment,
  type ProduceRequest,
  type ProduceResult,
  type ReassignPartitions,
  type TopicConfigOverride,
  type TopicConfigs,
  type TopicConfigUpdateResult,
  type TopicMetadata,
  Role,
  HTTP_STATUS,
} from "@kafka-nexus/shared-dto";
import { Audited } from "../audit/audit.decorator";
import { Requires } from "../common/auth";
import { ZodPipe } from "../common/zod.pipe";
import { TopicService } from "./topic.service";

const topicName = () => new ZodPipe(TopicNameSchema, "INVALID_TOPIC");
const clusterQuery = () => new ZodPipe(ClusterQuerySchema);
const body = (o: unknown) => (o ?? {}) as Record<string, unknown>;

@Controller()
export class TopicController {
  constructor(@Inject(TopicService) private readonly topics: TopicService) {}

  @Get("topics")
  list(@Query(clusterQuery()) q: ClusterQuery): Promise<TopicMetadata[]> {
    return this.topics.list(q.cluster);
  }

  @Requires(Role.admin)
  @Audited("topic.create", (r) => ({
    target: String(body(r.body).name),
    details: {
      partitions: body(r.body).partitions,
      replicationFactor: body(r.body).replicationFactor,
      configKeys: Object.keys((body(r.body).configs as object) ?? {}),
    },
  }))
  @Post("topics")
  create(
    @Body(new ZodPipe(CreateTopicSchema)) b: CreateTopic,
    @Query(clusterQuery()) q: ClusterQuery,
  ): Promise<TopicMetadata> {
    return this.topics.create(b, q.cluster);
  }

  @Get("reassignments")
  allReassignments(@Query(clusterQuery()) q: ClusterQuery): Promise<PartitionReassignment[]> {
    return this.topics.reassignments(undefined, q.cluster);
  }

  @Get("topics/:name")
  get(
    @Param("name", topicName()) name: string,
    @Query(clusterQuery()) q: ClusterQuery,
  ): Promise<TopicMetadata> {
    return this.topics.get(name, q.cluster);
  }

  @Requires(Role.admin)
  @Audited("topic.delete", (r) => ({ target: r.params.name }))
  @Delete("topics/:name")
  async delete(
    @Param("name", topicName()) name: string,
    @Body(new ZodPipe(DeleteTopicSchema)) b: DeleteTopic,
    @Query(clusterQuery()) q: ClusterQuery,
  ): Promise<{ deleted: string }> {
    await this.topics.delete(name, b.confirmName, q.cluster);

    return { deleted: name };
  }

  @Get("topics/:name/configs")
  configs(
    @Param("name", topicName()) name: string,
    @Query(clusterQuery()) q: ClusterQuery,
  ): Promise<TopicConfigs> {
    return this.topics.configs(name, q.cluster);
  }

  @Requires(Role.operator)
  @Audited("topic.config.update", (r) => ({
    target: r.params.name,
    details: {
      set: Object.keys((body(r.body).configs as object) ?? {}),
      reset: body(r.body).reset ?? [],
      dryRun: body(r.body).dryRun === true,
      allowDestructive: body(r.body).allowDestructive === true,
    },
  }))
  @Patch("topics/:name/configs")
  updateConfigs(
    @Param("name", topicName()) name: string,
    @Query(clusterQuery()) q: ClusterQuery,
    @Body(new ZodPipe(TopicConfigOverrideSchema)) b: TopicConfigOverride,
  ): Promise<TopicConfigUpdateResult> {
    return this.topics.updateConfigs(name, b, q.cluster);
  }

  @Requires(Role.admin)
  @Audited("topic.partitions.increase", (r) => ({
    target: r.params.name,
    details: { totalCount: body(r.body).totalCount },
  }))
  @Post("topics/:name/partitions")
  increasePartitions(
    @Param("name", topicName()) name: string,
    @Body(new ZodPipe(IncreasePartitionsSchema)) b: IncreasePartitions,
    @Query(clusterQuery()) q: ClusterQuery,
  ): Promise<TopicMetadata> {
    return this.topics.increasePartitions(name, b.totalCount, q.cluster);
  }

  @Get("topics/:name/reassignments")
  reassignments(
    @Param("name", topicName()) name: string,
    @Query(clusterQuery()) q: ClusterQuery,
  ): Promise<PartitionReassignment[]> {
    return this.topics.reassignments(name, q.cluster);
  }

  @Requires(Role.admin)
  @Audited("topic.reassign", (r) => ({
    target: r.params.name,
    details: { partitions: ((body(r.body).partitions as unknown[]) ?? []).length },
  }))
  @Post("topics/:name/reassignments")
  @HttpCode(HTTP_STATUS.ACCEPTED)
  async reassign(
    @Param("name", topicName()) name: string,
    @Body(new ZodPipe(ReassignPartitionsSchema)) b: ReassignPartitions,
    @Query(clusterQuery()) q: ClusterQuery,
  ): Promise<{ accepted: number }> {
    await this.topics.reassign(name, b.partitions, q.cluster);

    return { accepted: b.partitions.length };
  }

  /** Message contents are deliberately NOT written to the audit log: only that a message was produced. */
  @Requires(Role.operator)
  @Audited("message.produce", (r) => ({
    target: r.params.name,
    details: {
      partition: body(r.body).partition ?? null,
      hasKey: body(r.body).key != null,
      tombstone: body(r.body).value === null,
      encoding: body(r.body).encoding ?? "utf8",
    },
  }))
  @Post("topics/:name/messages")
  produce(
    @Param("name", topicName()) name: string,
    @Body(new ZodPipe(ProduceRequestSchema)) b: ProduceRequest,
    @Query(clusterQuery()) q: ClusterQuery,
  ): Promise<ProduceResult> {
    return this.topics.produce(name, b, q.cluster);
  }
}
