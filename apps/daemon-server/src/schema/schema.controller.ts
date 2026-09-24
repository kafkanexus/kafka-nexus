import { Controller, Get, Inject, Param, Query } from "@nestjs/common";
import { ClusterQuerySchema, type ClusterQuery, type SchemaSubjects } from "@kafka-nexus/shared-dto";
import type { RegisteredSchema } from "@kafka-nexus/core";
import { ClusterService } from "../cluster/cluster.service";
import { ZodPipe } from "../common/zod.pipe";
import { z } from "zod";

const SubjectSchema = z.string().regex(/^[a-zA-Z0-9._:-]{1,255}$/, "Invalid subject name");
const clusterQuery = () => new ZodPipe(ClusterQuerySchema);

/** Read-only Schema Registry view. 404 SCHEMA_REGISTRY_NOT_CONFIGURED when the cluster has no registry. */
@Controller("schema-registry")
export class SchemaController {
  constructor(@Inject(ClusterService) private readonly clusters: ClusterService) {}

  @Get("subjects")
  async subjects(@Query(clusterQuery()) q: ClusterQuery): Promise<SchemaSubjects> {
    return { subjects: await this.clusters.schemaRegistry(q.cluster).listSubjects() };
  }

  @Get("subjects/:subject/latest")
  latest(
    @Param("subject", new ZodPipe(SubjectSchema)) subject: string,
    @Query(clusterQuery()) q: ClusterQuery,
  ): Promise<RegisteredSchema> {
    return this.clusters.schemaRegistry(q.cluster).getLatestSchema(subject);
  }
}
