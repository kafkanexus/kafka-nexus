import { Body, Controller, Delete, Get, Inject, Post, Query } from "@nestjs/common";
import {
  AclEntrySchema,
  AclFilterSchema,
  ClusterQuerySchema,
  type AclEntry,
  type AclFilter,
  type ClusterQuery,
  Role,
} from "@kafka-nexus/shared-dto";
import { Audited } from "../audit/audit.decorator";
import { ClusterService } from "../cluster/cluster.service";
import { Requires } from "../common/auth";
import { ZodPipe } from "../common/zod.pipe";

const clusterQuery = () => new ZodPipe(ClusterQuerySchema);
const listQuery = () => new ZodPipe(ClusterQuerySchema.extend(AclFilterSchema.shape));

const describe = (r: { body: unknown }) => {
  const b = (r.body ?? {}) as Record<string, unknown>;

  return {
    target: `${b.resourceType}:${b.resourceName}`,
    details: {
      principal: b.principal,
      operation: b.operation,
      permission: b.permission,
      patternType: b.patternType ?? "literal",
    },
  };
};

/** ACL management. Admin only. The broker must have an authorizer (else 501 NOT_SUPPORTED). */
@Controller("acls")
@Requires(Role.admin)
export class AclController {
  constructor(@Inject(ClusterService) private readonly clusters: ClusterService) {}

  @Get()
  list(@Query(listQuery()) q: ClusterQuery & AclFilter): Promise<AclEntry[]> {
    const { cluster, ...filter } = q;

    return this.clusters.admin(cluster).listAcls(filter);
  }

  @Audited("acl.create", describe)
  @Post()
  create(
    @Body(new ZodPipe(AclEntrySchema)) b: AclEntry,
    @Query(clusterQuery()) q: ClusterQuery,
  ): Promise<AclEntry> {
    return this.clusters.admin(q.cluster).createAcl(b);
  }

  @Audited("acl.delete", describe)
  @Delete()
  async remove(
    @Body(new ZodPipe(AclEntrySchema)) b: AclEntry,
    @Query(clusterQuery()) q: ClusterQuery,
  ): Promise<{ deleted: number }> {
    return { deleted: await this.clusters.admin(q.cluster).deleteAcl(b) };
  }
}
