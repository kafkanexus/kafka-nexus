import type { Admin } from "kafkajs";
import {
  AclOperationTypes,
  AclPermissionTypes,
  AclResourceTypes,
  ConfigResourceTypes,
  ResourcePatternTypes,
} from "./kafka-enums.js";
import {
  ConsumerGroupIdSchema,
  AclEntrySchema,
  CreateTopicSchema,
  IncreasePartitionsSchema,
  ReassignPartitionsSchema,
  TopicConfigOverrideSchema,
  TopicNameSchema,
  type AclEntry,
  type AclEntryInput,
  type AclFilter,
  type ClusterStatus,
  type CreateTopicInput,
  type PartitionReassignment,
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
  ConsumerGroupState,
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
  /** Topic-level overrides to remove so the broker default applies again. */
  reset?: string[];
}

const RETENTION_FLOOR_MS = 60_000;

/**
 * How long a topic-config write made by this process outranks a DescribeConfigs answer that disagrees with it.
 * Brokers apply a committed change within milliseconds normally and a few seconds under load; past this window a
 * disagreeing answer is taken as a change made by someone else.
 */
const CONFIG_WRITE_MEMORY_MS = 30_000;

/** Cluster administration for one registered cluster. Obtain via `KafkaClientManager.admin(id)`. */
export class AdminService {
  /** Per topic: the override set this process last wrote, and until when reads must agree with it. */
  private readonly configWrites = new Map<string, { overrides: Record<string, string>; until: number }>();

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
    return this.readTopicConfigs(this.validTopic(name));
  }

  /**
   * Read-your-writes for topic configs. A KRaft broker answers DescribeConfigs from its own metadata image, and
   * KafkaJS sends each request to whichever broker the latest metadata response named as "controller" — a random
   * live broker under KRaft. Right after a write, consecutive reads therefore alternate between brokers that have
   * applied it and brokers that have not. While this process's last write is recent, re-read (bounded) until a
   * broker agrees with it, so neither callers nor the read-modify-write in updateTopicConfigs act on a snapshot
   * older than our own change. Without this, a reset right after an edit reverted the edit on real 3-broker clusters.
   */
  private async readTopicConfigs(topic: string): Promise<TopicConfigs> {
    const written = this.configWrites.get(topic);

    if (!written || written.until <= Date.now()) {
      this.configWrites.delete(topic);

      return this.describeTopicConfigs(topic);
    }

    let last: TopicConfigs | undefined;

    for (let attempt = 0; attempt < 40; attempt++) {
      if (attempt > 0) await this.settle();

      try {
        last = await this.describeTopicConfigs(topic);
      } catch (err) {
        // A broker that has not caught up with a just-created topic does not know it yet.
        if (isNexusError(err) && err.code === "TOPIC_NOT_FOUND" && attempt < 39) continue;

        throw err;
      }

      if (sameOverrides(last.overrides, written.overrides)) return last;
    }

    // No broker agreed with our write for the whole wait: someone else has changed the topic since. Theirs wins.
    this.configWrites.delete(topic);

    return last ?? this.describeTopicConfigs(topic);
  }

  private rememberConfigWrite(topic: string, overrides: Record<string, string>): void {
    const now = Date.now();

    for (const [t, w] of this.configWrites) if (w.until <= now) this.configWrites.delete(t);

    this.configWrites.set(topic, { overrides: { ...overrides }, until: now + CONFIG_WRITE_MEMORY_MS });
  }

  private describeTopicConfigs(topic: string): Promise<TopicConfigs> {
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
      reset: options.reset ?? [],
      dryRun: options.dryRun ?? false,
      allowDestructive: options.allowDestructive ?? false,
    });

    if (!parsed.success) {
      throw new NexusError("INVALID_CONFIGURATION", "Invalid topic configuration", {
        details: { issues: parsed.error.issues.map((i) => ({ path: i.path.join("."), message: i.message })) },
      });
    }

    const { dryRun, allowDestructive } = parsed.data;
    const current = await this.readTopicConfigs(topic);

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

    for (const key of parsed.data.reset) {
      // Resetting a key that has no override is a no-op, not an error.
      if (key in current.overrides) changes.push({ key, from: current.overrides[key] ?? null, to: null });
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

    for (const c of changes) {
      if (c.to === null) delete merged[c.key];
      else merged[c.key] = c.to;
    }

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

    if (!dryRun) this.rememberConfigWrite(topic, merged);

    return {
      topic,
      applied: !dryRun,
      dryRun,
      changes,
      configs: dryRun ? undefined : await this.readTopicConfigs(topic),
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

      if (!g || g.state === ConsumerGroupState.Dead) {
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

      if (!groups[0] || groups[0].state === ConsumerGroupState.Dead) {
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

  /**
   * Sum of log-end offsets per topic (total records ever appended), for throughput sampling. Topics that
   * vanish mid-sample are skipped. Bounded concurrency keeps the load on the brokers small.
   */
  async topicLogEndTotals(topics: string[], concurrency = 4): Promise<Record<string, number>> {
    const out: Record<string, number> = {};
    const queue = [...topics];

    const worker = async () => {
      for (let name = queue.shift(); name !== undefined; name = queue.shift()) {
        try {
          const offsets = await this.run(
            `reading offsets of ${name}`,
            (a) => a.fetchTopicOffsets(name),
            name,
          );

          out[name] = offsets.reduce((n, o) => n + Number(o.high), 0);
        } catch {
          /* deleted or unreadable: skip this sample */
        }
      }
    };

    await Promise.all(Array.from({ length: Math.min(concurrency, topics.length) }, worker));

    return out;
  }

  // ---- Topic lifecycle ------------------------------------------------------------------------

  /** Creates a topic and returns its metadata. Fails with TOPIC_ALREADY_EXISTS instead of silently no-oping. */
  async createTopic(input: CreateTopicInput): Promise<TopicMetadata> {
    const parsed = CreateTopicSchema.safeParse(input);

    if (!parsed.success) throw invalid("Invalid topic definition", parsed.error);

    const t = parsed.data;
    // KafkaJS createTopics answers `false` both for "already existed" and for its own retried request
    // (first attempt succeeded but its reply was lost), so check existence up front instead.
    const existing = await this.run("checking existing topics", (admin) => admin.listTopics());

    if (existing.includes(t.name)) {
      throw new NexusError("TOPIC_ALREADY_EXISTS", `Topic "${t.name}" already exists`, {
        details: { topic: t.name },
      });
    }

    await this.run(
      `creating topic ${t.name}`,
      (admin) =>
        admin.createTopics({
          waitForLeaders: true,
          topics: [
            {
              topic: t.name,
              numPartitions: t.partitions,
              replicationFactor: t.replicationFactor,
              configEntries: Object.entries(t.configs).map(([name, value]) => ({ name, value })),
            },
          ],
        }),
      t.name,
    );

    this.rememberConfigWrite(t.name, t.configs);

    // Other brokers learn about the topic asynchronously: wait until it is readable before returning.
    return this.untilReadable(t.name, t.partitions, { tolerateMissing: true });
  }

  /**
   * Deletes a topic and ALL its data. The caller must pass the topic name back as confirmation, and
   * internal topics (`__*`) are refused.
   */
  async deleteTopic(name: string, confirmName: string): Promise<void> {
    const topic = this.validTopic(name);

    if (topic.startsWith("__"))
      throw new NexusError("INVALID_TOPIC", "Internal topics cannot be deleted", { details: { topic } });

    if (confirmName !== topic) {
      throw new NexusError(
        "DESTRUCTIVE_CHANGE_REQUIRES_CONFIRMATION",
        `Deleting "${topic}" destroys all of its data. Re-send with confirmName set to the topic name.`,
        { details: { topic } },
      );
    }

    await this.getTopic(topic); // 404 (TOPIC_NOT_FOUND) instead of a silent success for typos
    await this.run(`deleting topic ${topic}`, (admin) => admin.deleteTopics({ topics: [topic] }), topic);
    this.configWrites.delete(topic);

    // Deletion completes asynchronously on the brokers; wait (bounded) so the next listing is accurate.
    for (let i = 0; i < 40; i++) {
      const names = await this.run("checking topic deletion", (admin) => admin.listTopics()).catch(
        () => undefined,
      );

      if (names && !names.includes(topic)) return;

      await this.settle();
    }
  }

  private settle(): Promise<void> {
    return new Promise((r) => setTimeout(r, this.manager.settleDelayMs));
  }

  /** Polls getTopic until all `partitions` have leaders and offsets are readable, or ~10s pass. */
  private async untilReadable(
    topic: string,
    partitions: number,
    opts: { tolerateMissing?: boolean } = {},
  ): Promise<TopicMetadata> {
    let last: unknown;

    for (let attempt = 0; attempt < 40; attempt++) {
      try {
        const t = await this.getTopic(topic);

        if (t.partitionCount >= partitions && t.offlinePartitions === 0) return t;
      } catch (err) {
        // A just-created topic may not be visible on the broker we asked yet.
        const transient =
          isNexusError(err) && (err.retriable || (opts.tolerateMissing && err.code === "TOPIC_NOT_FOUND"));

        if (!transient) throw err;

        last = err;
      }

      await this.settle();
    }

    if (last) throw last;

    return this.getTopic(topic);
  }

  /** Kafka can only ever increase a topic's partition count (and it changes key→partition mapping). */
  async increasePartitions(name: string, totalCount: number): Promise<TopicMetadata> {
    const topic = this.validTopic(name);
    const parsed = IncreasePartitionsSchema.safeParse({ totalCount });

    if (!parsed.success) throw invalid("Invalid partition count", parsed.error);

    const current = await this.getTopic(topic);

    if (parsed.data.totalCount <= current.partitionCount) {
      throw new NexusError(
        "INVALID_CONFIGURATION",
        `Topic has ${current.partitionCount} partitions; the new total must be larger`,
        {
          details: { topic, current: current.partitionCount },
        },
      );
    }

    await this.run(
      `adding partitions to ${topic}`,
      (admin) => admin.createPartitions({ topicPartitions: [{ topic, count: parsed.data.totalCount }] }),
      topic,
    );

    // New partitions need a moment to elect leaders; reading offsets before that fails with
    // NOT_LEADER_FOR_PARTITION on a real broker. Wait (bounded) until the topic is fully readable.
    return this.untilReadable(topic, parsed.data.totalCount);
  }

  /** Starts moving partitions onto the given broker replica lists (replication continues in the background). */
  async reassignPartitions(
    name: string,
    assignments: Array<{ partition: number; replicas: number[] }>,
  ): Promise<void> {
    const topic = this.validTopic(name);
    const parsed = ReassignPartitionsSchema.safeParse({ partitions: assignments });

    if (!parsed.success) throw invalid("Invalid reassignment", parsed.error);

    const meta = await this.getTopic(topic);
    const known = new Set(meta.partitions.map((p) => p.partitionId));
    const brokers = new Set((await this.describeCluster()).brokers.map((b) => b.nodeId));

    for (const a of parsed.data.partitions) {
      if (!known.has(a.partition))
        throw new NexusError("INVALID_CONFIGURATION", `Partition ${a.partition} does not exist`, {
          details: { topic },
        });

      if (new Set(a.replicas).size !== a.replicas.length)
        throw new NexusError("INVALID_CONFIGURATION", `Duplicate replicas for partition ${a.partition}`);

      const unknown = a.replicas.filter((r) => !brokers.has(r));

      if (unknown.length)
        throw new NexusError("INVALID_CONFIGURATION", `Unknown broker id(s): ${unknown.join(", ")}`, {
          details: { topic },
        });
    }

    await this.run(
      `reassigning partitions of ${topic}`,
      (admin) =>
        admin.alterPartitionReassignments({
          topics: [
            {
              topic,
              partitionAssignment: parsed.data.partitions.map((p) => ({
                partition: p.partition,
                replicas: p.replicas,
              })),
            },
          ],
        }),
      topic,
    );
  }

  /** Reassignments currently in progress (optionally for one topic). */
  listReassignments(name?: string): Promise<PartitionReassignment[]> {
    const topic = name === undefined ? undefined : this.validTopic(name);

    return this.run("listing partition reassignments", async (admin) => {
      const res = await admin.listPartitionReassignments(
        topic ? { topics: [{ topic, partitions: [] }] } : {},
      );

      return res.topics
        .flatMap((t) =>
          t.partitions.map((p) => ({
            topic: t.topic,
            partition: p.partitionIndex,
            replicas: p.replicas,
            addingReplicas: p.addingReplicas ?? [],
            removingReplicas: p.removingReplicas ?? [],
          })),
        )
        .sort((a, b) => a.topic.localeCompare(b.topic) || a.partition - b.partition);
    });
  }

  // ---- ACLs -----------------------------------------------------------------------------------

  /** ACLs matching the filter. NOT_SUPPORTED when the broker has no authorizer configured. */
  listAcls(filter: AclFilter = {}): Promise<AclEntry[]> {
    return this.run("listing ACLs", async (admin) => {
      const res = await admin.describeAcls({
        resourceType: filter.resourceType ? RESOURCE_TYPE[filter.resourceType] : AclResourceTypes.ANY,
        resourceName: filter.resourceName,
        resourcePatternType: ResourcePatternTypes.ANY,
        principal: filter.principal,
        host: undefined,
        operation: AclOperationTypes.ANY,
        permissionType: AclPermissionTypes.ANY,
      });

      return res.resources.flatMap((r) =>
        r.acls.map((a) => ({
          resourceType: fromEnum(RESOURCE_TYPE, r.resourceType) ?? "topic",
          resourceName: r.resourceName,
          patternType: fromEnum(PATTERN_TYPE, r.resourcePatternType) ?? "literal",
          principal: a.principal,
          host: a.host,
          operation: fromEnum(OPERATION, a.operation) ?? "all",
          permission: fromEnum(PERMISSION, a.permissionType) ?? "allow",
        })),
      ) as AclEntry[];
    });
  }

  async createAcl(input: AclEntryInput): Promise<AclEntry> {
    const parsed = AclEntrySchema.safeParse(input);

    if (!parsed.success) throw invalid("Invalid ACL", parsed.error);

    const a = parsed.data;

    await this.run("creating ACL", (admin) => admin.createAcls({ acl: [toKafkaAcl(a)] }));

    return a;
  }

  /** Deletes ACLs exactly matching the entry; returns how many were removed. */
  async deleteAcl(input: AclEntryInput): Promise<number> {
    const parsed = AclEntrySchema.safeParse(input);

    if (!parsed.success) throw invalid("Invalid ACL", parsed.error);

    const res = await this.run("deleting ACL", (admin) =>
      admin.deleteAcls({ filters: [toKafkaAcl(parsed.data)] }),
    );

    return res.filterResponses.reduce((n, f) => n + f.matchingAcls.length, 0);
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

const RESOURCE_TYPE = {
  topic: AclResourceTypes.TOPIC,
  group: AclResourceTypes.GROUP,
  cluster: AclResourceTypes.CLUSTER,
  transactionalId: AclResourceTypes.TRANSACTIONAL_ID,
} as const;

const PATTERN_TYPE = {
  literal: ResourcePatternTypes.LITERAL,
  prefixed: ResourcePatternTypes.PREFIXED,
} as const;

const PERMISSION = { allow: AclPermissionTypes.ALLOW, deny: AclPermissionTypes.DENY } as const;

const OPERATION = {
  all: AclOperationTypes.ALL,
  read: AclOperationTypes.READ,
  write: AclOperationTypes.WRITE,
  create: AclOperationTypes.CREATE,
  delete: AclOperationTypes.DELETE,
  alter: AclOperationTypes.ALTER,
  describe: AclOperationTypes.DESCRIBE,
  clusterAction: AclOperationTypes.CLUSTER_ACTION,
  describeConfigs: AclOperationTypes.DESCRIBE_CONFIGS,
  alterConfigs: AclOperationTypes.ALTER_CONFIGS,
  idempotentWrite: AclOperationTypes.IDEMPOTENT_WRITE,
} as const;

function fromEnum<K extends string>(map: Record<K, number>, value: number): K | undefined {
  return (Object.keys(map) as K[]).find((k) => map[k] === value);
}

function toKafkaAcl(a: AclEntry) {
  return {
    resourceType: RESOURCE_TYPE[a.resourceType],
    resourceName: a.resourceName,
    resourcePatternType: PATTERN_TYPE[a.patternType],
    principal: a.principal,
    host: a.host,
    operation: OPERATION[a.operation],
    permissionType: PERMISSION[a.permission],
  };
}

function sameOverrides(a: Record<string, string>, b: Record<string, string>): boolean {
  const ka = Object.keys(a);

  return ka.length === Object.keys(b).length && ka.every((k) => a[k] === b[k]);
}

function invalid(
  message: string,
  err: { issues: Array<{ path: PropertyKey[]; message: string }> },
): NexusError {
  return new NexusError("INVALID_CONFIGURATION", message, {
    details: { issues: err.issues.map((i) => ({ path: i.path.join("."), message: i.message })) },
  });
}

function isDestructive(key: string, currentEffective: string | null, next: string | null): boolean {
  // Resetting to the broker default can change what is retained; the default is unknown here, so be conservative.
  if (next === null) return key === "retention.ms" || key === "retention.bytes" || key === "cleanup.policy";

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
