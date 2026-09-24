import { ConfigResourceTypes, type Admin } from "kafkajs";
import {
  ConsumerGroupIdSchema,
  TopicConfigOverrideSchema,
  TopicNameSchema,
  type ClusterStatus,
  type ConsumerGroupDetails,
  type ConsumerGroupLag,
  type ConsumerGroupSummary,
  type PartitionDetails,
  type PartitionLag,
  type TopicConfigEntry,
  type TopicConfigSource,
  type TopicConfigs,
  type TopicConfigUpdateResult,
  type TopicMetadata,
} from "@kafka-nexus/shared-dto";
import type { KafkaClientManager } from "./client-manager.js";
import { NexusError, isNexusError, toNexusError } from "./errors.js";

const CONFIG_SOURCES: Record<number, TopicConfigSource> = {
  0: "UNKNOWN",
  1: "DYNAMIC_TOPIC_CONFIG",
  2: "DYNAMIC_BROKER_CONFIG",
  3: "DYNAMIC_DEFAULT_BROKER_CONFIG",
  4: "STATIC_BROKER_CONFIG",
  5: "DEFAULT_CONFIG",
};

export interface UpdateTopicConfigsOptions {
  /** Ask the broker to validate without applying. */
  dryRun?: boolean;
  /** Acknowledge changes that can delete data (shorter retention, cleanup policy changes). */
  allowDestructive?: boolean;
}

const RETENTION_FLOOR_MS = 60_000;

/** Cluster administration for one registered cluster. Obtain via `KafkaClientManager.admin(id)`. */
export class AdminService {
  constructor(
    private readonly manager: KafkaClientManager,
    private readonly clusterId: string,
  ) {}

  /** Runs an admin operation, normalizes errors, and drops the cached connection on connection-level failures. */
  private async run<T>(context: string, fn: (admin: Admin) => Promise<T>, topic?: string): Promise<T> {
    try {
      return await this.manager.withAdmin(this.clusterId, fn);
    } catch (err) {
      const ne = isNexusError(err)
        ? err
        : toNexusError(err, { context, topic, secrets: this.manager.secretsFor(this.clusterId) });
      if (ne.code === "BROKER_UNAVAILABLE" || ne.code === "TIMEOUT" || ne.code === "AUTHENTICATION_FAILED") {
        await this.manager.resetAdmin(this.clusterId);
      }
      throw ne;
    }
  }

  describeCluster(): Promise<ClusterStatus> {
    return this.manager.checkHealth(this.clusterId);
  }

  /**
   * Lists topics with leader/replica/ISR metadata for every partition (no offsets; use
   * {@link getTopic} for those, since they cost an extra request per topic).
   */
  listTopics(): Promise<TopicMetadata[]> {
    return this.run("listing topics", async (admin) => {
      const names = await admin.listTopics();
      if (names.length === 0) return [];
      const { topics } = await admin.fetchTopicMetadata({ topics: names });
      return topics
        .map((t) => toTopicMetadata(t.name, t.partitions))
        .sort((a, b) => a.name.localeCompare(b.name));
    });
  }

  /** One topic including per-partition offsets (earliest, log end, high watermark). */
  getTopic(name: string): Promise<TopicMetadata> {
    const topic = this.validTopic(name);
    return this.run(
      `describing topic ${topic}`,
      async (admin) => {
        const [{ topics }, offsets] = await Promise.all([
          admin.fetchTopicMetadata({ topics: [topic] }),
          admin.fetchTopicOffsets(topic),
        ]);
        const meta = topics[0];
        if (!meta)
          throw new NexusError("TOPIC_NOT_FOUND", `Topic "${topic}" does not exist`, { details: { topic } });
        const byPartition = new Map(offsets.map((o) => [o.partition, o]));
        return toTopicMetadata(meta.name, meta.partitions, byPartition);
      },
      topic,
    );
  }

  /**
   * Topic configuration. `overrides` holds explicit per-topic values (e.g. retention.ms,
   * cleanup.policy); `entries` holds every effective setting with its source.
   */
  getTopicConfigs(name: string): Promise<TopicConfigs> {
    const topic = this.validTopic(name);
    return this.run(
      `reading configs of topic ${topic}`,
      async (admin) => {
        const { resources } = await admin.describeConfigs({
          includeSynonyms: false,
          resources: [{ type: ConfigResourceTypes.TOPIC, name: topic }],
        });
        const res = resources[0];
        if (!res)
          throw new NexusError("TOPIC_NOT_FOUND", `Topic "${topic}" does not exist`, { details: { topic } });
        if (res.errorCode !== 0) {
          throw toNexusError(
            Object.assign(new Error(res.errorMessage || `DescribeConfigs failed (${res.errorCode})`), {
              type: kafkaErrorType(res.errorCode),
            }),
            { topic },
          );
        }
        const entries: TopicConfigEntry[] = res.configEntries.map((e) => {
          const source = CONFIG_SOURCES[e.configSource] ?? "UNKNOWN";
          return {
            name: e.configName,
            value: e.isSensitive ? null : (e.configValue ?? null),
            source,
            isOverride: source === "DYNAMIC_TOPIC_CONFIG",
            readOnly: e.readOnly,
            sensitive: e.isSensitive,
          };
        });
        const overrides: Record<string, string> = {};
        for (const e of entries) if (e.isOverride && e.value !== null) overrides[e.name] = e.value;
        return { topic, overrides, entries };
      },
      topic,
    );
  }

  /**
   * Sets topic config overrides (`retention.ms`, `cleanup.policy`, or any valid topic config key).
   *
   * Kafka's legacy AlterConfigs API (all KafkaJS exposes) REPLACES the whole override set, silently
   * resetting every key you don't send. We therefore read the current overrides and send
   * current ∪ requested, so partial updates never clobber unrelated settings.
   *
   * Changes that may delete data (lower retention, cleanup.policy changes, retention below 1 minute)
   * are refused unless `allowDestructive` is set.
   */
  async updateTopicConfigs(
    name: string,
    configs: Record<string, string>,
    options: UpdateTopicConfigsOptions = {},
  ): Promise<TopicConfigUpdateResult> {
    const topic = this.validTopic(name);
    const parsed = TopicConfigOverrideSchema.safeParse({
      configs,
      dryRun: options.dryRun ?? false,
      allowDestructive: options.allowDestructive ?? false,
    });
    if (!parsed.success) {
      throw new NexusError("INVALID_CONFIGURATION", "Invalid topic configuration", {
        details: { issues: parsed.error.issues.map((i) => ({ path: i.path.join("."), message: i.message })) },
      });
    }
    const { dryRun, allowDestructive } = parsed.data;
    const current = await this.getTopicConfigs(topic);

    if (current.entries.some((e) => e.isOverride && e.sensitive)) {
      throw new NexusError(
        "INVALID_CONFIGURATION",
        "Topic has sensitive overrides that cannot be read back; updating via AlterConfigs would erase them",
        { details: { topic } },
      );
    }
    const effective = new Map(current.entries.map((e) => [e.name, e.value]));
    const changes: TopicConfigUpdateResult["changes"] = [];
    for (const [key, to] of Object.entries(parsed.data.configs)) {
      const entry = current.entries.find((e) => e.name === key);
      if (entry?.readOnly) {
        throw new NexusError("INVALID_CONFIGURATION", `Config "${key}" is read-only`, {
          details: { topic, key },
        });
      }
      if (effective.get(key) === to && current.overrides[key] === to) continue;
      changes.push({ key, from: current.overrides[key] ?? null, to });
    }
    if (changes.length === 0) return { topic, applied: false, dryRun, changes };

    const risky = changes.filter((c) => isDestructive(c.key, effective.get(c.key) ?? null, c.to));
    if (risky.length > 0 && !allowDestructive) {
      throw new NexusError(
        "DESTRUCTIVE_CHANGE_REQUIRES_CONFIRMATION",
        `These changes can delete data on topic "${topic}": ${risky.map((c) => c.key).join(", ")}. Re-send with allowDestructive=true to apply.`,
        { details: { topic, keys: risky.map((c) => c.key) } },
      );
    }

    const merged = { ...current.overrides };
    for (const c of changes) merged[c.key] = c.to;
    await this.run(
      `updating configs of topic ${topic}`,
      (admin) =>
        admin.alterConfigs({
          validateOnly: dryRun,
          resources: [
            {
              type: ConfigResourceTypes.TOPIC,
              name: topic,
              configEntries: Object.entries(merged).map(([n, value]) => ({ name: n, value })),
            },
          ],
        }),
      topic,
    );
    return {
      topic,
      applied: !dryRun,
      dryRun,
      changes,
      configs: dryRun ? undefined : await this.getTopicConfigs(topic),
    };
  }

  listConsumerGroups(): Promise<ConsumerGroupSummary[]> {
    return this.run("listing consumer groups", async (admin) => {
      const { groups } = await admin.listGroups();
      const summaries = groups.map((g) => ({ groupId: g.groupId, protocolType: g.protocolType }));
      if (summaries.length === 0) return [];
      const { groups: described } = await admin.describeGroups(summaries.map((g) => g.groupId));
      const state = new Map(described.map((g) => [g.groupId, g.state]));
      return summaries
        .map((g): ConsumerGroupSummary => ({ ...g, state: state.get(g.groupId) }))
        .sort((a, b) => a.groupId.localeCompare(b.groupId));
    });
  }

  async describeConsumerGroup(
    groupId: string,
    options: { includeLag?: boolean } = {},
  ): Promise<ConsumerGroupDetails> {
    const id = this.validGroup(groupId);
    const details = await this.run(`describing consumer group ${id}`, async (admin) => {
      const { groups } = await admin.describeGroups([id]);
      const g = groups[0];
      if (!g || g.state === "Dead") {
        throw new NexusError("GROUP_NOT_FOUND", `Consumer group "${id}" does not exist`, {
          details: { groupId: id },
        });
      }
      return {
        groupId: g.groupId,
        state: g.state,
        protocolType: g.protocolType,
        protocol: g.protocol,
        members: g.members.map((m) => ({
          memberId: m.memberId,
          clientId: m.clientId,
          clientHost: m.clientHost,
          assignments: decodeAssignment(m.memberAssignment),
        })),
      } satisfies ConsumerGroupDetails;
    });
    return options.includeLag ? { ...details, lag: await this.getConsumerGroupLag(id) } : details;
  }

  /** Lag = log end offset − committed offset, per partition (uncommitted partitions count from the log start). */
  getConsumerGroupLag(groupId: string): Promise<ConsumerGroupLag> {
    const id = this.validGroup(groupId);
    return this.run(`computing lag of group ${id}`, async (admin) => {
      // OffsetFetch answers "no offsets" for unknown groups instead of failing, so check existence explicitly.
      const { groups } = await admin.describeGroups([id]);
      if (!groups[0] || groups[0].state === "Dead") {
        throw new NexusError("GROUP_NOT_FOUND", `Consumer group "${id}" does not exist`, {
          details: { groupId: id },
        });
      }
      const committed = await admin.fetchOffsets({ groupId: id });
      // OffsetFetch only returns partitions with a commit. A group can be consuming a topic whose
      // other partitions it has never committed, and those are where lag hides. Include every
      // partition of every topic the group has committed to or is currently assigned.
      const topics = new Set(committed.map((t) => t.topic));
      for (const m of groups[0].members)
        for (const a of decodeAssignment(m.memberAssignment)) topics.add(a.topic);
      const commits = new Map<string, Map<number, string>>();
      for (const t of committed)
        commits.set(t.topic, new Map(t.partitions.map((p) => [p.partition, p.offset])));
      const offsetsByTopic = new Map(
        await Promise.all(
          [...topics].map(async (t) => [t, await admin.fetchTopicOffsets(t).catch(() => [])] as const),
        ),
      );
      const partitions: PartitionLag[] = [];
      for (const [topic, offsets] of offsetsByTopic) {
        for (const end of offsets) {
          const raw = commits.get(topic)?.get(end.partition);
          const hasCommit = raw !== undefined && BigInt(raw) >= 0n;
          // No commit: count from the log start. This is an upper bound (a consumer with
          // auto.offset.reset=latest would begin at the end), which is why committedOffset is null.
          const base = hasCommit ? BigInt(raw) : BigInt(end.low);
          const lag = BigInt(end.high) - base;
          partitions.push({
            topic,
            partition: end.partition,
            committedOffset: hasCommit ? raw : null,
            logEndOffset: end.high,
            lag: Number(lag < 0n ? 0n : lag),
          });
        }
      }
      partitions.sort((a, b) => a.topic.localeCompare(b.topic) || a.partition - b.partition);
      const perTopic = new Map<string, number>();
      for (const p of partitions) perTopic.set(p.topic, (perTopic.get(p.topic) ?? 0) + p.lag);
      return {
        groupId: id,
        totalLag: partitions.reduce((n, p) => n + p.lag, 0),
        topics: [...perTopic].map(([topic, lag]) => ({ topic, lag })),
        partitions,
        checkedAt: new Date().toISOString(),
      };
    });
  }

  private validTopic(name: string): string {
    const r = TopicNameSchema.safeParse(name);
    if (!r.success)
      throw new NexusError("INVALID_TOPIC", `Invalid topic name`, {
        details: { issues: r.error.issues.map((i) => i.message) },
      });
    return r.data;
  }

  private validGroup(id: string): string {
    const r = ConsumerGroupIdSchema.safeParse(id);
    if (!r.success) throw new NexusError("VALIDATION_ERROR", "Invalid consumer group id");
    return r.data;
  }
}

function isDestructive(key: string, currentEffective: string | null, next: string): boolean {
  switch (key) {
    case "retention.ms":
    case "retention.bytes": {
      if (next === "-1") return false; // unlimited never deletes more
      if (key === "retention.ms" && Number(next) < RETENTION_FLOOR_MS) return true;
      if (currentEffective === null) return false;
      return currentEffective === "-1" || Number(next) < Number(currentEffective);
    }
    case "cleanup.policy":
      return normalizePolicy(currentEffective) !== normalizePolicy(next);
    default:
      return false;
  }
}

const normalizePolicy = (p: string | null) =>
  (p ?? "")
    .split(",")
    .map((s) => s.trim())
    .sort()
    .join(",");

function kafkaErrorType(code: number): string | undefined {
  return (
    {
      3: "UNKNOWN_TOPIC_OR_PARTITION",
      29: "TOPIC_AUTHORIZATION_FAILED",
      40: "INVALID_CONFIG",
      17: "INVALID_TOPIC_EXCEPTION",
    } as Record<number, string>
  )[code];
}

function toTopicMetadata(
  name: string,
  parts: Array<{
    partitionId: number;
    leader: number;
    replicas: number[];
    isr: number[];
    offlineReplicas?: number[];
  }>,
  offsets?: Map<number, { offset: string; high: string; low: string }>,
): TopicMetadata {
  const partitions: PartitionDetails[] = parts
    .map((p) => {
      const o = offsets?.get(p.partitionId);
      return {
        partitionId: p.partitionId,
        leader: p.leader,
        replicas: p.replicas,
        isr: p.isr,
        offlineReplicas: p.offlineReplicas ?? [],
        earliestOffset: o?.low,
        latestOffset: o?.high,
        highWatermark: o?.high,
        messageCount: o ? (BigInt(o.high) - BigInt(o.low)).toString() : undefined,
        underReplicated: p.isr.length < p.replicas.length,
      };
    })
    .sort((a, b) => a.partitionId - b.partitionId);
  return {
    name,
    isInternal: name.startsWith("__"),
    partitionCount: partitions.length,
    replicationFactor: partitions[0]?.replicas.length ?? 0,
    underReplicatedPartitions: partitions.filter((p) => p.underReplicated).length,
    offlinePartitions: partitions.filter((p) => p.leader < 0).length,
    partitions,
  };
}

/** Decodes the consumer-protocol MemberAssignment blob (v0/v1) into topic → partitions. */
function decodeAssignment(buf: Buffer | undefined): Array<{ topic: string; partitions: number[] }> {
  if (!buf || buf.length < 6) return [];
  try {
    let o = 2; // version int16
    const topicCount = buf.readInt32BE(o);
    o += 4;
    const out: Array<{ topic: string; partitions: number[] }> = [];
    for (let i = 0; i < topicCount; i++) {
      const len = buf.readInt16BE(o);
      o += 2;
      const topic = buf.toString("utf8", o, o + len);
      o += len;
      const n = buf.readInt32BE(o);
      o += 4;
      const partitions: number[] = [];
      for (let j = 0; j < n; j++, o += 4) partitions.push(buf.readInt32BE(o));
      out.push({ topic, partitions: partitions.sort((a, b) => a - b) });
    }
    return out;
  } catch {
    return [];
  }
}
