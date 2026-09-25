import { z } from "zod";
import {
  AclEntrySchema,
  ApiErrorResponseSchema,
  AuditEntrySchema,
  ClusterStatusSchema,
  ConsumerGroupDetailsSchema,
  ConsumerGroupLagSchema,
  ConsumerGroupSummarySchema,
  HealthResponseSchema,
  LagHistorySchema,
  MeSchema,
  PartitionReassignmentSchema,
  ProduceResultSchema,
  PublicClusterConfigSchema,
  ThroughputHistorySchema,
  TopicConfigUpdateResultSchema,
  TopicConfigsSchema,
  TopicMetadataSchema,
  type ApiErrorBody,
  type AclEntryInput,
  type CreateTopicInput,
  type ProduceRequestInput,
  type TopicConfigOverrideInput,
} from "@kafka-nexus/shared-dto";

/** Error thrown for any failed REST call; carries the daemon's structured error body. */
export class ApiError extends Error {
  override readonly name = "ApiError";
  constructor(
    readonly body: ApiErrorBody,
    readonly status: number,
  ) {
    super(body.message);
  }
}

export interface ApiClientOptions {
  /** Base URL of the daemon; "" means same origin (Vite proxies /api in dev). */
  baseUrl?: string;
  getToken?: () => string | undefined;
  fetchImpl?: typeof fetch;
}

/** Typed REST client. Every response is validated against the shared Zod contracts. */
export class ApiClient {
  private readonly baseUrl: string;
  private readonly getToken: () => string | undefined;
  private readonly fetchImpl: typeof fetch;

  constructor(opts: ApiClientOptions = {}) {
    this.baseUrl = (opts.baseUrl ?? "").replace(/\/$/, "");
    this.getToken = opts.getToken ?? (() => undefined);
    this.fetchImpl = opts.fetchImpl ?? ((...a) => fetch(...a));
  }

  private async request<S extends z.ZodType>(
    method: string,
    path: string,
    schema: S,
    body?: unknown,
  ): Promise<z.output<S>> {
    const token = this.getToken();
    let res: Response;

    try {
      res = await this.fetchImpl(`${this.baseUrl}/api${path}`, {
        method,
        headers: {
          accept: "application/json",
          ...(body ? { "content-type": "application/json" } : {}),
          ...(token ? { authorization: `Bearer ${token}` } : {}),
        },
        body: body === undefined ? undefined : JSON.stringify(body),
      });
    } catch {
      throw new ApiError(
        { code: "BROKER_UNAVAILABLE", message: "Cannot reach the Kafka Nexus daemon", retriable: true },
        0,
      );
    }

    const json: unknown = await res.json().catch(() => null);

    if (!res.ok) {
      const err = ApiErrorResponseSchema.safeParse(json);

      throw new ApiError(
        err.success
          ? err.data.error
          : {
              code: "INTERNAL_ERROR",
              message: `Request failed (${res.status})`,
              retriable: res.status >= 500,
            },
        res.status,
      );
    }

    const parsed = z.object({ data: schema }).safeParse(json) as
      { success: true; data: { data: z.output<S> } } | { success: false };

    if (!parsed.success) {
      throw new ApiError(
        { code: "INTERNAL_ERROR", message: "Unexpected response shape from the daemon", retriable: false },
        res.status,
      );
    }

    return parsed.data.data;
  }

  private q(cluster?: string) {
    return cluster ? `?cluster=${encodeURIComponent(cluster)}` : "";
  }

  health() {
    return this.request("GET", "/health", HealthResponseSchema);
  }
  clusters() {
    return this.request("GET", "/clusters", z.array(PublicClusterConfigSchema));
  }
  clusterStatus(cluster: string) {
    return this.request("GET", `/clusters/${encodeURIComponent(cluster)}/status`, ClusterStatusSchema);
  }
  topics(cluster?: string) {
    return this.request("GET", `/topics${this.q(cluster)}`, z.array(TopicMetadataSchema));
  }
  topic(name: string, cluster?: string) {
    return this.request("GET", `/topics/${encodeURIComponent(name)}${this.q(cluster)}`, TopicMetadataSchema);
  }
  topicConfigs(name: string, cluster?: string) {
    return this.request(
      "GET",
      `/topics/${encodeURIComponent(name)}/configs${this.q(cluster)}`,
      TopicConfigsSchema,
    );
  }
  updateTopicConfigs(name: string, body: TopicConfigOverrideInput, cluster?: string) {
    return this.request(
      "PATCH",
      `/topics/${encodeURIComponent(name)}/configs${this.q(cluster)}`,
      TopicConfigUpdateResultSchema,
      body,
    );
  }
  consumerGroups(cluster?: string) {
    return this.request("GET", `/consumer-groups${this.q(cluster)}`, z.array(ConsumerGroupSummarySchema));
  }
  consumerGroup(id: string, cluster?: string) {
    return this.request(
      "GET",
      `/consumer-groups/${encodeURIComponent(id)}${this.q(cluster)}`,
      ConsumerGroupDetailsSchema,
    );
  }
  me() {
    return this.request("GET", "/me", MeSchema);
  }
  createTopic(body: CreateTopicInput, cluster?: string) {
    return this.request("POST", `/topics${this.q(cluster)}`, TopicMetadataSchema, body);
  }
  deleteTopic(name: string, confirmName: string, cluster?: string) {
    return this.request(
      "DELETE",
      `/topics/${encodeURIComponent(name)}${this.q(cluster)}`,
      z.object({ deleted: z.string() }),
      { confirmName },
    );
  }
  increasePartitions(name: string, totalCount: number, cluster?: string) {
    return this.request(
      "POST",
      `/topics/${encodeURIComponent(name)}/partitions${this.q(cluster)}`,
      TopicMetadataSchema,
      { totalCount },
    );
  }
  reassignPartitions(
    name: string,
    partitions: Array<{ partition: number; replicas: number[] }>,
    cluster?: string,
  ) {
    return this.request(
      "POST",
      `/topics/${encodeURIComponent(name)}/reassignments${this.q(cluster)}`,
      z.object({ accepted: z.number() }),
      { partitions },
    );
  }
  reassignments(name: string, cluster?: string) {
    return this.request(
      "GET",
      `/topics/${encodeURIComponent(name)}/reassignments${this.q(cluster)}`,
      z.array(PartitionReassignmentSchema),
    );
  }
  produce(name: string, body: ProduceRequestInput, cluster?: string) {
    return this.request(
      "POST",
      `/topics/${encodeURIComponent(name)}/messages${this.q(cluster)}`,
      ProduceResultSchema,
      body,
    );
  }
  acls(cluster?: string) {
    return this.request("GET", `/acls${this.q(cluster)}`, z.array(AclEntrySchema));
  }
  createAcl(body: AclEntryInput, cluster?: string) {
    return this.request("POST", `/acls${this.q(cluster)}`, AclEntrySchema, body);
  }
  deleteAcl(body: AclEntryInput, cluster?: string) {
    return this.request("DELETE", `/acls${this.q(cluster)}`, z.object({ deleted: z.number() }), body);
  }
  audit(limit = 200) {
    return this.request("GET", `/audit?limit=${limit}`, z.array(AuditEntrySchema));
  }
  lagHistory(group: string, cluster?: string) {
    return this.request(
      "GET",
      `/metrics/lag?group=${encodeURIComponent(group)}${cluster ? `&cluster=${encodeURIComponent(cluster)}` : ""}`,
      LagHistorySchema,
    );
  }
  throughputHistory(topic: string, cluster?: string) {
    return this.request(
      "GET",
      `/metrics/throughput?topic=${encodeURIComponent(topic)}${cluster ? `&cluster=${encodeURIComponent(cluster)}` : ""}`,
      ThroughputHistorySchema,
    );
  }
  consumerGroupLag(id: string, cluster?: string) {
    return this.request(
      "GET",
      `/consumer-groups/${encodeURIComponent(id)}/lag${this.q(cluster)}`,
      ConsumerGroupLagSchema,
    );
  }
}
