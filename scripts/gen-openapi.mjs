#!/usr/bin/env node
/**
 * Generates docs/openapi.json (OpenAPI 3.1) from the SAME Zod schemas the daemon validates with, so the API
 * reference cannot drift from the code. Requires a built @kafka-nexus/shared-dto.
 *
 *   node scripts/gen-openapi.mjs            write docs/openapi.json
 *   node scripts/gen-openapi.mjs --check    fail if the committed file is out of date (CI)
 */
import { createRequire } from "node:module";
import { readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const require = createRequire(join(root, "apps/daemon-server/package.json"));
const dto = require("@kafka-nexus/shared-dto");
const { z } = require("zod");
const version = JSON.parse(readFileSync(join(root, "apps/daemon-server/package.json"), "utf8")).version;

const schemas = {};
const ref = (name) => ({ $ref: `#/components/schemas/${name}` });
function add(name, zodSchema, io = "output") {
  const { $schema, ...json } = z.toJSONSchema(zodSchema, {
    io,
    unrepresentable: "any",
    target: "draft-2020-12",
  });
  schemas[name] = json;
  return ref(name);
}
const envelope = (inner) => ({ type: "object", required: ["data"], properties: { data: inner } });
const arrayOf = (inner) => ({ type: "array", items: inner });

add("ApiError", dto.ApiErrorResponseSchema);
const R = {
  Health: add("HealthResponse", dto.HealthResponseSchema),
  Me: add("Me", dto.MeSchema),
  Audit: add("AuditEntry", dto.AuditEntrySchema),
  Cluster: add("PublicClusterConfig", dto.PublicClusterConfigSchema),
  Status: add("ClusterStatus", dto.ClusterStatusSchema),
  Topic: add("TopicMetadata", dto.TopicMetadataSchema),
  Configs: add("TopicConfigs", dto.TopicConfigsSchema),
  ConfigResult: add("TopicConfigUpdateResult", dto.TopicConfigUpdateResultSchema),
  Group: add("ConsumerGroupSummary", dto.ConsumerGroupSummarySchema),
  GroupDetails: add("ConsumerGroupDetails", dto.ConsumerGroupDetailsSchema),
  Lag: add("ConsumerGroupLag", dto.ConsumerGroupLagSchema),
  Produced: add("ProduceResult", dto.ProduceResultSchema),
  Acl: add("AclEntry", dto.AclEntrySchema, "input"),
  Reassignment: add("PartitionReassignment", dto.PartitionReassignmentSchema),
  LagHistory: add("LagHistory", dto.LagHistorySchema),
  Throughput: add("ThroughputHistory", dto.ThroughputHistorySchema),
  Subjects: add("SchemaSubjects", dto.SchemaSubjectsSchema),
  Message: add("KafkaMessagePayload", dto.KafkaMessagePayloadSchema),
};
const Req = {
  Override: add("TopicConfigOverride", dto.TopicConfigOverrideSchema, "input"),
  Create: add("CreateTopic", dto.CreateTopicSchema, "input"),
  Delete: add("DeleteTopic", dto.DeleteTopicSchema, "input"),
  Partitions: add("IncreasePartitions", dto.IncreasePartitionsSchema, "input"),
  Reassign: add("ReassignPartitions", dto.ReassignPartitionsSchema, "input"),
  Produce: add("ProduceRequest", dto.ProduceRequestSchema, "input"),
};
// WebSocket contracts, documented as schemas (Socket.IO is not expressible as OpenAPI paths).
add("WsTopicSubscribe", dto.TopicSubscribeSchema, "input");
add("WsLagSubscribe", dto.LagSubscribeSchema, "input");
add("WsClusterSubscribe", dto.ClusterSubscribeSchema, "input");
add("WsTopicMessageEvent", dto.TopicMessageEventSchema);
add("WsTopicEndedEvent", dto.TopicEndedEventSchema);
add("WsConsumerLagEvent", dto.ConsumerLagEventSchema);
add("WsClusterStatusEvent", dto.ClusterStatusEventSchema);
add("WsNexusErrorEvent", dto.NexusErrorEventSchema);

const cluster = {
  name: "cluster",
  in: "query",
  required: false,
  description: "Cluster id (default: the first configured cluster).",
  schema: { type: "string" },
};
const pathParam = (name, description) => ({
  name,
  in: "path",
  required: true,
  description,
  schema: { type: "string" },
});
const topicParam = pathParam("name", "Topic name.");
const errors = (...codes) =>
  Object.fromEntries(
    codes.map((c) => [
      String(c),
      {
        description: {
          400: "Validation error",
          401: "Missing or invalid token",
          403: "Forbidden (role, read-only mode, or Kafka ACL)",
          404: "Not found",
          409: "Conflict / needs confirmation",
          501: "Not supported by this broker",
          502: "Kafka error",
          503: "Broker unavailable",
        }[c],
        content: { "application/json": { schema: ref("ApiError") } },
      },
    ]),
  );
const ok = (schema, status = "200", description = "Success") => ({
  [status]: { description, content: { "application/json": { schema: envelope(schema) } } },
});
const body = (schema) => ({ required: true, content: { "application/json": { schema } } });

function op(role, summary, extra) {
  return { summary, "x-required-role": role, security: role === "public" ? [] : [{ bearer: [] }], ...extra };
}
const paths = {
  "/api/health": {
    get: op("public", "Daemon and per-cluster health", {
      tags: ["Health"],
      description:
        "Always 200 while the daemon runs; `status` is ok, degraded or down depending on Kafka reachability.",
      responses: ok(R.Health),
    }),
  },
  "/api/me": {
    get: op("viewer", "The caller's identity and abilities", {
      tags: ["Auth"],
      responses: { ...ok(R.Me), ...errors(401) },
    }),
  },
  "/api/audit": {
    get: op("admin", "Recent audit events (newest first)", {
      tags: ["Auth"],
      parameters: [
        { name: "limit", in: "query", schema: { type: "integer", minimum: 1, maximum: 1000, default: 100 } },
      ],
      responses: { ...ok(arrayOf(R.Audit)), ...errors(401, 403) },
    }),
  },
  "/api/clusters": {
    get: op("viewer", "Configured clusters (credential-free)", {
      tags: ["Clusters"],
      responses: { ...ok(arrayOf(R.Cluster)), ...errors(401) },
    }),
  },
  "/api/clusters/{id}/status": {
    get: op("viewer", "Broker, controller, latency and Schema Registry status", {
      tags: ["Clusters"],
      parameters: [pathParam("id", "Cluster id.")],
      responses: { ...ok(R.Status), ...errors(401, 404) },
    }),
  },
  "/api/topics": {
    get: op("viewer", "List topics with partition leader / replicas / ISR", {
      tags: ["Topics"],
      parameters: [cluster],
      responses: { ...ok(arrayOf(R.Topic)), ...errors(401, 403, 503) },
    }),
    post: op("admin", "Create a topic", {
      tags: ["Topics"],
      parameters: [cluster],
      requestBody: body(Req.Create),
      responses: { ...ok(R.Topic, "201", "Created"), ...errors(400, 401, 403, 409) },
    }),
  },
  "/api/topics/{name}": {
    get: op("viewer", "One topic, including earliest / latest / high-watermark offsets", {
      tags: ["Topics"],
      parameters: [topicParam, cluster],
      responses: { ...ok(R.Topic), ...errors(400, 401, 404) },
    }),
    delete: op("admin", "Delete a topic and ALL its data", {
      tags: ["Topics"],
      description:
        "The body must repeat the topic name as confirmation. Internal topics (`__*`) are refused.",
      parameters: [topicParam, cluster],
      requestBody: body(Req.Delete),
      responses: {
        ...ok({ type: "object", properties: { deleted: { type: "string" } } }),
        ...errors(400, 401, 403, 404, 409),
      },
    }),
  },
  "/api/topics/{name}/configs": {
    get: op("viewer", "Topic overrides plus every effective setting and its source", {
      tags: ["Topic configuration"],
      parameters: [topicParam, cluster],
      responses: { ...ok(R.Configs), ...errors(400, 401, 404) },
    }),
    patch: op("operator", "Set and/or reset topic config overrides", {
      tags: ["Topic configuration"],
      description:
        "Merges into the existing overrides (Kafka's AlterConfigs would otherwise reset every key you did not send). Changes that can delete data need `allowDestructive: true`. `dryRun` validates on the broker without applying.",
      parameters: [topicParam, cluster],
      requestBody: body(Req.Override),
      responses: { ...ok(R.ConfigResult), ...errors(400, 401, 403, 404, 409) },
    }),
  },
  "/api/topics/{name}/partitions": {
    post: op("admin", "Increase the partition count", {
      tags: ["Topics"],
      description: "Kafka can only increase partitions; this changes the key→partition mapping.",
      parameters: [topicParam, cluster],
      requestBody: body(Req.Partitions),
      responses: { ...ok(R.Topic, "201", "Updated"), ...errors(400, 401, 403, 404) },
    }),
  },
  "/api/topics/{name}/reassignments": {
    get: op("viewer", "Partition reassignments in progress for a topic", {
      tags: ["Topics"],
      parameters: [topicParam, cluster],
      responses: { ...ok(arrayOf(R.Reassignment)), ...errors(400, 401, 404) },
    }),
    post: op("admin", "Start moving partitions onto the given replica lists", {
      tags: ["Topics"],
      parameters: [topicParam, cluster],
      requestBody: body(Req.Reassign),
      responses: {
        ...ok(
          { type: "object", properties: { accepted: { type: "integer" } } },
          "202",
          "Accepted; replication continues in the background",
        ),
        ...errors(400, 401, 403, 404),
      },
    }),
  },
  "/api/reassignments": {
    get: op("viewer", "All partition reassignments in progress", {
      tags: ["Topics"],
      parameters: [cluster],
      responses: { ...ok(arrayOf(R.Reassignment)), ...errors(401) },
    }),
  },
  "/api/topics/{name}/messages": {
    post: op("operator", "Produce one message (acks=all)", {
      tags: ["Messages"],
      description:
        "`value: null` produces a tombstone. Binary payloads use `encoding: base64`. Contents are never written to the audit log.",
      parameters: [topicParam, cluster],
      requestBody: body(Req.Produce),
      responses: { ...ok(R.Produced, "201", "Produced"), ...errors(400, 401, 403, 404) },
    }),
  },
  "/api/consumer-groups": {
    get: op("viewer", "List consumer groups", {
      tags: ["Consumer groups"],
      parameters: [cluster],
      responses: { ...ok(arrayOf(R.Group)), ...errors(401) },
    }),
  },
  "/api/consumer-groups/{groupId}": {
    get: op("viewer", "Group state, members, assignments and lag", {
      tags: ["Consumer groups"],
      parameters: [pathParam("groupId", "Consumer group id."), cluster],
      responses: { ...ok(R.GroupDetails), ...errors(400, 401, 404) },
    }),
  },
  "/api/consumer-groups/{groupId}/lag": {
    get: op("viewer", "Per-partition and total lag", {
      tags: ["Consumer groups"],
      description:
        "Includes every partition of the topics the group has committed to or is assigned; partitions never committed count from the log start (an upper bound).",
      parameters: [pathParam("groupId", "Consumer group id."), cluster],
      responses: { ...ok(R.Lag), ...errors(400, 401, 404) },
    }),
  },
  "/api/schema-registry/subjects": {
    get: op("viewer", "Schema Registry subjects", {
      tags: ["Schema Registry"],
      parameters: [cluster],
      responses: { ...ok(R.Subjects), ...errors(401, 404, 502) },
    }),
  },
  "/api/schema-registry/subjects/{subject}/latest": {
    get: op("viewer", "Latest schema of a subject", {
      tags: ["Schema Registry"],
      parameters: [pathParam("subject", "Subject name."), cluster],
      responses: { ...ok({ type: "object" }), ...errors(400, 401, 404, 502) },
    }),
  },
  "/api/acls": {
    get: op("admin", "List ACLs", {
      tags: ["ACLs"],
      description: "501 NOT_SUPPORTED when the broker has no authorizer.",
      parameters: [
        cluster,
        {
          name: "resourceType",
          in: "query",
          schema: { type: "string", enum: ["topic", "group", "cluster", "transactionalId"] },
        },
        { name: "resourceName", in: "query", schema: { type: "string" } },
        { name: "principal", in: "query", schema: { type: "string" } },
      ],
      responses: { ...ok(arrayOf(R.Acl)), ...errors(401, 403, 501) },
    }),
    post: op("admin", "Create an ACL", {
      tags: ["ACLs"],
      parameters: [cluster],
      requestBody: body(R.Acl),
      responses: { ...ok(R.Acl, "201", "Created"), ...errors(400, 401, 403, 501) },
    }),
    delete: op("admin", "Delete ACLs exactly matching the entry", {
      tags: ["ACLs"],
      parameters: [cluster],
      requestBody: body(R.Acl),
      responses: {
        ...ok({ type: "object", properties: { deleted: { type: "integer" } } }),
        ...errors(400, 401, 403, 501),
      },
    }),
  },
  "/api/metrics/lag": {
    get: op("viewer", "Recent total-lag history of a consumer group", {
      tags: ["History"],
      description:
        "In-memory samples (see NEXUS_METRICS_INTERVAL_MS / NEXUS_METRICS_RETENTION_POINTS); resets when the daemon restarts.",
      parameters: [{ name: "group", in: "query", required: true, schema: { type: "string" } }, cluster],
      responses: { ...ok(R.LagHistory), ...errors(400, 401, 404) },
    }),
  },
  "/api/metrics/throughput": {
    get: op("viewer", "Recent records/second history of a topic", {
      tags: ["History"],
      parameters: [{ name: "topic", in: "query", required: true, schema: { type: "string" } }, cluster],
      responses: { ...ok(R.Throughput), ...errors(400, 401, 404) },
    }),
  },
  "/metrics": {
    get: op("viewer", "Prometheus text exposition", {
      tags: ["History"],
      description: "Not under /api. Same bearer-token auth as the API.",
      responses: {
        200: {
          description: "Prometheus text format 0.0.4",
          content: { "text/plain": { schema: { type: "string" } } },
        },
        ...errors(401),
      },
    }),
  },
};

const spec = {
  openapi: "3.1.0",
  info: {
    title: "Kafka Nexus daemon API",
    version,
    description:
      'REST API of the Kafka Nexus daemon. Success responses are `{ "data": … }`; failures are `{ "error": { code, message, retriable, details? } }`.\n\nReal-time streaming (topic tails, lag, cluster status) uses Socket.IO on namespace `/ws`; its payload schemas are under `components.schemas` (`Ws*`) and documented in docs/api.md.',
    license: { name: "UNLICENSED" },
  },
  servers: [{ url: "http://127.0.0.1:4000", description: "Default local daemon" }],
  security: [{ bearer: [] }],
  tags: [
    "Health",
    "Auth",
    "Clusters",
    "Topics",
    "Topic configuration",
    "Messages",
    "Consumer groups",
    "Schema Registry",
    "ACLs",
    "History",
  ].map((name) => ({ name })),
  paths,
  components: {
    securitySchemes: {
      bearer: {
        type: "http",
        scheme: "bearer",
        description:
          "NEXUS_API_TOKEN or a user token (see docs/security.md). Not required when the daemon runs without authentication on loopback.",
      },
    },
    schemas,
  },
};

const out = `${JSON.stringify(spec, null, 2)}\n`;
const file = join(root, "docs/openapi.json");
if (process.argv.includes("--check")) {
  let current = "";
  try {
    current = readFileSync(file, "utf8");
  } catch {
    /* missing */
  }
  if (current !== out) {
    console.error("docs/openapi.json is out of date. Run: node scripts/gen-openapi.mjs (after pnpm build)");
    process.exit(1);
  }
  console.log("docs/openapi.json is up to date");
} else {
  writeFileSync(file, out);
  console.log(
    `Wrote docs/openapi.json (${Object.keys(paths).length} paths, ${Object.keys(schemas).length} schemas)`,
  );
}
