import { Controller, Get, Inject, Param, Query } from "@nestjs/common";
import {
  ClusterQuerySchema,
  ConsumerGroupIdSchema,
  type ClusterQuery,
  type ConsumerGroupDetails,
  type ConsumerGroupLag,
  type ConsumerGroupSummary,
} from "@kafka-nexus/shared-dto";
import { ClusterService } from "../cluster/cluster.service";
import { ZodPipe } from "../common/zod.pipe";

const groupId = () => new ZodPipe(ConsumerGroupIdSchema);
const clusterQuery = () => new ZodPipe(ClusterQuerySchema);

@Controller("consumer-groups")
export class ConsumerGroupController {
  constructor(@Inject(ClusterService) private readonly clusters: ClusterService) {}

  @Get()
  list(@Query(clusterQuery()) q: ClusterQuery): Promise<ConsumerGroupSummary[]> {
    return this.clusters.admin(q.cluster).listConsumerGroups();
  }

  /** Group state, members and assignments, including lag. */
  @Get(":groupId")
  get(
    @Param("groupId", groupId()) id: string,
    @Query(clusterQuery()) q: ClusterQuery,
  ): Promise<ConsumerGroupDetails> {
    return this.clusters.admin(q.cluster).describeConsumerGroup(id, { includeLag: true });
  }

  @Get(":groupId/lag")
  lag(
    @Param("groupId", groupId()) id: string,
    @Query(clusterQuery()) q: ClusterQuery,
  ): Promise<ConsumerGroupLag> {
    return this.clusters.admin(q.cluster).getConsumerGroupLag(id);
  }
}
