import type { Kafka } from "kafkajs";

/**
 * In-memory stand-in for the slice of KafkaJS that Kafka Nexus uses. Lets core, daemon and extension
 * tests run deterministically without a broker. It mirrors real semantics where they matter to us:
 * AlterConfigs REPLACES the override set, `seek` applies after join, pause/resume gates delivery.
 */

export interface FakeConfigEntry {
  value: string;
  /** KafkaJS configSource: 1 = DYNAMIC_TOPIC_CONFIG (override), 5 = DEFAULT_CONFIG. */
  source: number;
  readOnly?: boolean;
  sensitive?: boolean;
}

interface FakeRecord {
  offset: string;
  timestamp: string;
  key: Buffer | null;
  value: Buffer | null;
  headers: Record<string, Buffer | string>;
  attributes: number;
}

interface FakeTopic {
  replicationFactor: number;
  /** Optional explicit replica lists per partition (set by reassignments); default is [1..RF]. */
  replicas: Array<number[] | undefined>;
  partitions: FakeRecord[][];
  low: number[];
  configs: Map<string, FakeConfigEntry>;
}

interface FakeGroup {
  state: string;
  protocolType: string;
  protocol: string;
  members: Array<{
    memberId: string;
    clientId: string;
    clientHost: string;
    assignment: Record<string, number[]>;
  }>;
  committed: Map<string, Map<number, string>>;
}

export const DEFAULT_TOPIC_CONFIGS: Record<string, string> = {
  "retention.ms": "604800000",
  "cleanup.policy": "delete",
  "retention.bytes": "-1",
  "max.message.bytes": "1048588",
};

function namedError(name: string, message: string, extra: Record<string, unknown> = {}): Error {
  return Object.assign(new Error(message), { name, ...extra });
}

export class FakeKafkaCluster {
  readonly clusterId = "fake-cluster-id";
  brokers = [{ nodeId: 1, host: "broker-1", port: 9092 }];
  /** After createPartitions, the next N offset reads fail with NOT_LEADER_FOR_PARTITION (leader-election window). */
  leaderElectionDelay = 0;
  /**
   * Emulates asynchronous metadata propagation on multi-broker clusters: after a create/alter/delete, the next
   * N reads that touch the topic still see the OLD state (topic missing / old configs / topic still listed).
   */
  propagationDelay = 0;
  /**
   * Emulates KRaft routing every DescribeConfigs to a random live broker while one broker lags: after an alter,
   * reads alternate between an up-to-date broker (first) and a lagging one that still serves the OLD configs,
   * until N stale answers have been given. Unlike `propagationDelay`, a fresh read does not mean the next is fresh.
   */
  laggingBrokerReads = 0;
  /** Make the next createTopics create the topic but answer `false` (as KafkaJS does after a retried request). */
  createReturnsFalseOnce = false;
  readonly hidden = new Map<string, number>();
  readonly zombies = new Map<string, number>();
  readonly staleConfigs = new Map<
    string,
    { entries: Map<string, FakeConfigEntry>; remaining: number; interleaved?: boolean; reads?: number }
  >();
  /** True (and consumes one read) while `topic` should still look missing. */
  isHidden(topic: string): boolean {
    const n = this.hidden.get(topic);

    if (!n) return false;

    this.hidden.set(topic, n - 1);

    return true;
  }
  /** The next N deleteGroups calls answer GROUP_NOT_EMPTY (68), as a real coordinator can right after LeaveGroup. */
  groupDeleteFailures = 0;
  /** Set false to emulate a broker without an authorizer (ACL calls fail with SECURITY_DISABLED). */
  aclsEnabled = true;
  readonly acls: Array<Record<string, number | string>> = [];
  /** Reassignments to report as in progress. */
  reassigning: Array<{
    topic: string;
    partitionIndex: number;
    replicas: number[];
    addingReplicas: number[];
    removingReplicas: number[];
  }> = [];
  readonly produced: Array<{
    topic: string;
    partition: number;
    key: Buffer | null;
    value: Buffer | null;
    headers: Record<string, Buffer | string>;
  }> = [];
  readonly topics = new Map<string, FakeTopic>();
  readonly groups = new Map<string, FakeGroup>();
  readonly consumers = new Set<FakeConsumer>();
  /** Every alterConfigs call as received (validateOnly + the exact entries sent). */
  readonly alterCalls: Array<{ validateOnly: boolean; topic: string; entries: Record<string, string> }> = [];
  down = false;
  adminConnects = 0;
  private failures = new Map<string, unknown[]>();

  /** Makes the next call to `method` (e.g. "listTopics") reject with `error`. */
  failNext(method: string, error: unknown): void {
    this.failures.set(method, [...(this.failures.get(method) ?? []), error]);
  }

  guard(method: string): void {
    if (this.down)
      throw namedError("KafkaJSConnectionError", "Connection error: ECONNREFUSED broker-1:9092", {
        retriable: true,
      });

    const queue = this.failures.get(method);
    const err = queue?.shift();

    if (err) throw err;
  }

  addTopic(
    name: string,
    opts: { partitions?: number; replicationFactor?: number; configs?: Record<string, string> } = {},
  ): this {
    const n = opts.partitions ?? 1;
    const configs = new Map<string, FakeConfigEntry>();

    for (const [k, v] of Object.entries(DEFAULT_TOPIC_CONFIGS)) configs.set(k, { value: v, source: 5 });

    for (const [k, v] of Object.entries(opts.configs ?? {})) configs.set(k, { value: v, source: 1 });

    this.topics.set(name, {
      replicationFactor: opts.replicationFactor ?? 1,
      replicas: [],
      partitions: Array.from({ length: n }, () => []),
      low: Array.from({ length: n }, () => 0),
      configs,
    });

    return this;
  }

  produce(
    topic: string,
    partition: number,
    rec: { key?: string | Buffer | null; value?: string | Buffer | null; headers?: Record<string, string> },
  ): void {
    const t = this.topics.get(topic);
    const log = t?.partitions[partition];

    if (!t || !log) throw new Error(`fake: no such topic-partition ${topic}-${partition}`);

    const buf = (v: string | Buffer | null | undefined) =>
      v == null ? null : Buffer.isBuffer(v) ? v : Buffer.from(v);

    log.push({
      offset: String(t.low[partition]! + log.length),
      timestamp: String(Date.now()),
      key: buf(rec.key),
      value: buf(rec.value),
      headers: rec.headers ?? {},
      attributes: 0,
    });

    for (const c of this.consumers) void c.pump();
  }

  high(topic: string, partition: number): number {
    const t = this.topics.get(topic)!;

    return t.low[partition]! + t.partitions[partition]!.length;
  }

  addGroup(groupId: string, opts: Partial<FakeGroup> = {}): FakeGroup {
    const g: FakeGroup = {
      state: "Stable",
      protocolType: "consumer",
      protocol: "RoundRobinAssigner",
      members: [],
      committed: new Map(),
      ...opts,
    };

    this.groups.set(groupId, g);

    return g;
  }

  commit(groupId: string, topic: string, partition: number, offset: number | string): void {
    const g = this.groups.get(groupId) ?? this.addGroup(groupId);

    if (!g.committed.has(topic)) g.committed.set(topic, new Map());

    g.committed.get(topic)!.set(partition, String(offset));
  }

  /** The object to hand to `KafkaClientManager({ kafkaFactory: () => cluster.kafka() })`. */
  kafka(): Kafka {
    return {
      admin: () => new FakeAdmin(this),
      consumer: (cfg: { groupId: string }) => new FakeConsumer(this, cfg.groupId),
      producer: () => new FakeProducer(this),
    } as unknown as Kafka;
  }
}

class FakeAdmin {
  /** Mirrors KafkaJS: fetchTopicOffsets permanently adds the topic to the client's metadata targets. */
  private readonly targets = new Set<string>();
  constructor(private readonly c: FakeKafkaCluster) {}
  async connect() {
    this.c.guard("connect");
    this.c.adminConnects++;
  }
  async disconnect() {}
  async describeCluster() {
    this.c.guard("describeCluster");

    return { brokers: this.c.brokers, controller: 1, clusterId: this.c.clusterId };
  }
  async listTopics() {
    this.c.guard("listTopics");
    const names = [...this.c.topics.keys()].filter((n) => !this.c.isHidden(n));

    for (const [z, n] of this.c.zombies) {
      if (n > 0) {
        names.push(z);
        this.c.zombies.set(z, n - 1);
      }
    }

    return names;
  }
  async fetchTopicMetadata({ topics }: { topics?: string[] } = {}) {
    this.c.guard("fetchTopicMetadata");
    const names = topics ?? [...this.c.topics.keys()];
    const found = names.filter((n) => this.c.topics.has(n) && !this.c.isHidden(n));

    if (topics && found.length === 0) {
      throw namedError("KafkaJSProtocolError", "This server does not host this topic-partition", {
        type: "UNKNOWN_TOPIC_OR_PARTITION",
        code: 3,
      });
    }

    return {
      topics: found.map((name) => {
        const t = this.c.topics.get(name)!;

        return {
          name,
          partitions: t.partitions.map((_, partitionId) => ({
            partitionErrorCode: 0,
            partitionId,
            leader: 1,
            replicas: t.replicas[partitionId] ?? Array.from({ length: t.replicationFactor }, (_, i) => i + 1),
            isr: t.replicas[partitionId] ?? Array.from({ length: t.replicationFactor }, (_, i) => i + 1),
            offlineReplicas: [],
          })),
        };
      }),
    };
  }
  async fetchTopicOffsets(topic: string) {
    this.c.guard("fetchTopicOffsets");

    if (this.c.isHidden(topic))
      throw namedError("KafkaJSProtocolError", "This server does not host this topic-partition", {
        type: "UNKNOWN_TOPIC_OR_PARTITION",
        code: 3,
      });

    this.targets.add(topic);

    // A metadata refresh covering a target that no longer exists fails for the whole client.
    for (const target of this.targets) {
      if (!this.c.topics.has(target)) {
        throw namedError("KafkaJSProtocolError", "This server does not host this topic-partition", {
          type: "UNKNOWN_TOPIC_OR_PARTITION",
          code: 3,
        });
      }
    }

    const t = this.c.topics.get(topic);

    if (!t) throw namedError("KafkaJSProtocolError", "unknown topic", { type: "UNKNOWN_TOPIC_OR_PARTITION" });

    return t.partitions.map((_, partition) => ({
      partition,
      offset: String(this.c.high(topic, partition)),
      high: String(this.c.high(topic, partition)),
      low: String(t.low[partition]),
    }));
  }
  async describeConfigs({ resources }: { resources: Array<{ name: string }> }) {
    this.c.guard("describeConfigs");

    return {
      throttleTime: 0,
      resources: resources.map((r) => {
        const t = this.c.topics.get(r.name);

        if (!t || this.c.isHidden(r.name)) {
          return {
            configEntries: [],
            errorCode: 3,
            errorMessage: "This server does not host this topic-partition",
            resourceName: r.name,
            resourceType: 2,
          };
        }

        return {
          errorCode: 0,
          errorMessage: "",
          resourceName: r.name,
          resourceType: 2,
          configEntries: [...this.staleView(r.name, t.configs)].map(([configName, e]) => ({
            configName,
            configValue: e.sensitive ? null : e.value,
            isDefault: e.source === 5,
            configSource: e.source,
            isSensitive: e.sensitive ?? false,
            readOnly: e.readOnly ?? false,
            configSynonyms: [],
          })),
        };
      }),
    };
  }
  private staleView(topic: string, current: Map<string, FakeConfigEntry>): Map<string, FakeConfigEntry> {
    const s = this.c.staleConfigs.get(topic);

    if (!s || s.remaining <= 0) return current;

    if (s.interleaved) {
      s.reads = (s.reads ?? 0) + 1;

      if (s.reads % 2 === 1) return current; // answered by a broker that has applied the change
    }

    s.remaining--;

    return s.entries;
  }
  async alterConfigs({
    validateOnly,
    resources,
  }: {
    validateOnly?: boolean;
    resources: Array<{ name: string; configEntries: Array<{ name: string; value: string }> }>;
  }) {
    this.c.guard("alterConfigs");

    for (const r of resources) {
      const t = this.c.topics.get(r.name);

      if (!t)
        throw namedError("KafkaJSProtocolError", "unknown topic", { type: "UNKNOWN_TOPIC_OR_PARTITION" });

      const entries = Object.fromEntries(r.configEntries.map((e) => [e.name, e.value]));

      this.c.alterCalls.push({ validateOnly: !!validateOnly, topic: r.name, entries });

      if (validateOnly) continue;

      if (this.c.propagationDelay > 0 || this.c.laggingBrokerReads > 0) {
        const interleaved = this.c.laggingBrokerReads > 0;

        this.c.staleConfigs.set(r.name, {
          entries: new Map([...t.configs].map(([k, v]) => [k, { ...v }])),
          remaining: interleaved ? this.c.laggingBrokerReads : this.c.propagationDelay,
          interleaved,
        });
      }

      // Legacy AlterConfigs semantics: overrides not present in the request are reset to default.
      for (const [k, e] of t.configs) {
        if (e.source === 1) t.configs.set(k, { value: DEFAULT_TOPIC_CONFIGS[k] ?? e.value, source: 5 });
      }

      for (const [k, v] of Object.entries(entries)) t.configs.set(k, { value: v, source: 1 });
    }

    return { resources: [] };
  }
  async createTopics({
    topics,
  }: {
    topics: Array<{
      topic: string;
      numPartitions?: number;
      replicationFactor?: number;
      configEntries?: Array<{ name: string; value: string }>;
    }>;
  }) {
    this.c.guard("createTopics");
    let created = false;

    for (const t of topics) {
      if (this.c.topics.has(t.topic)) continue;

      if ((t.replicationFactor ?? 1) > this.c.brokers.length) {
        throw namedError(
          "KafkaJSProtocolError",
          "Replication factor is larger than the number of available brokers",
          { type: "INVALID_REPLICATION_FACTOR" },
        );
      }

      this.c.addTopic(t.topic, {
        partitions: t.numPartitions,
        replicationFactor: t.replicationFactor,
        configs: Object.fromEntries((t.configEntries ?? []).map((e) => [e.name, e.value])),
      });

      if (this.c.propagationDelay > 0) this.c.hidden.set(t.topic, this.c.propagationDelay);

      created = true;
    }

    if (this.c.createReturnsFalseOnce) {
      this.c.createReturnsFalseOnce = false;

      return false;
    }

    return created;
  }
  async deleteTopics({ topics }: { topics: string[] }) {
    this.c.guard("deleteTopics");

    for (const t of topics) {
      this.c.topics.delete(t);

      if (this.c.propagationDelay > 0) this.c.zombies.set(t, this.c.propagationDelay);
    }
  }
  async createPartitions({ topicPartitions }: { topicPartitions: Array<{ topic: string; count: number }> }) {
    this.c.guard("createPartitions");

    for (const { topic, count } of topicPartitions) {
      const t = this.c.topics.get(topic);

      if (!t)
        throw namedError("KafkaJSProtocolError", "unknown topic", { type: "UNKNOWN_TOPIC_OR_PARTITION" });

      if (count <= t.partitions.length)
        throw namedError("KafkaJSProtocolError", "Topic already has that many partitions", {
          type: "INVALID_PARTITIONS",
        });

      while (t.partitions.length < count) {
        t.partitions.push([]);
        t.low.push(0);
      }

      for (let i = 0; i < this.c.leaderElectionDelay; i++) {
        this.c.failNext(
          "fetchTopicOffsets",
          namedError("KafkaJSProtocolError", "This server is not the leader for that topic-partition", {
            type: "NOT_LEADER_FOR_PARTITION",
            retriable: true,
          }),
        );
      }
    }
  }
  async alterPartitionReassignments({
    topics,
  }: {
    topics: Array<{ topic: string; partitionAssignment: Array<{ partition: number; replicas: number[] }> }>;
  }) {
    this.c.guard("alterPartitionReassignments");

    for (const { topic, partitionAssignment } of topics) {
      const t = this.c.topics.get(topic);

      if (!t)
        throw namedError("KafkaJSProtocolError", "unknown topic", { type: "UNKNOWN_TOPIC_OR_PARTITION" });

      for (const a of partitionAssignment) t.replicas[a.partition] = a.replicas;
    }
  }
  async listPartitionReassignments({ topics }: { topics?: Array<{ topic: string }> } = {}) {
    this.c.guard("listPartitionReassignments");
    const wanted = topics?.map((t) => t.topic);
    const byTopic = new Map<string, typeof this.c.reassigning>();

    for (const r of this.c.reassigning) {
      if (wanted && !wanted.includes(r.topic)) continue;

      byTopic.set(r.topic, [...(byTopic.get(r.topic) ?? []), r]);
    }

    return {
      topics: [...byTopic].map(([topic, parts]) => ({
        topic,
        partitions: parts.map((p) => ({
          partitionIndex: p.partitionIndex,
          replicas: p.replicas,
          addingReplicas: p.addingReplicas,
          removingReplicas: p.removingReplicas,
        })),
      })),
    };
  }
  private aclMatches(a: Record<string, number | string>, f: Record<string, unknown>) {
    const eq = (x: unknown, y: unknown, any = 1) => y === undefined || y === any || x === y;

    return (
      eq(a.resourceType, f.resourceType) &&
      eq(a.resourceName, f.resourceName) &&
      eq(a.principal, f.principal) &&
      eq(a.operation, f.operation) &&
      eq(a.permissionType, f.permissionType)
    );
  }
  async describeAcls(filter: Record<string, unknown>) {
    this.c.guard("describeAcls");

    if (!this.c.aclsEnabled)
      throw namedError("KafkaJSProtocolError", "No Authorizer is configured on the broker", {
        type: "SECURITY_DISABLED",
      });

    const groups = new Map<string, Array<Record<string, number | string>>>();

    for (const a of this.c.acls.filter((x) => this.aclMatches(x, filter))) {
      const k = `${a.resourceType}|${a.resourceName}|${a.resourcePatternType}`;

      groups.set(k, [...(groups.get(k) ?? []), a]);
    }

    return {
      throttleTime: 0,
      errorCode: 0,
      errorMessage: null,
      resources: [...groups.values()].map((list) => ({
        resourceType: list[0]!.resourceType,
        resourceName: list[0]!.resourceName,
        resourcePatternType: list[0]!.resourcePatternType,
        acls: list.map((a) => ({
          principal: a.principal,
          host: a.host,
          operation: a.operation,
          permissionType: a.permissionType,
        })),
      })),
    };
  }
  async createAcls({ acl }: { acl: Array<Record<string, number | string>> }) {
    this.c.guard("createAcls");

    if (!this.c.aclsEnabled)
      throw namedError("KafkaJSProtocolError", "No Authorizer is configured on the broker", {
        type: "SECURITY_DISABLED",
      });

    this.c.acls.push(...acl);

    return true;
  }
  async deleteAcls({ filters }: { filters: Array<Record<string, unknown>> }) {
    this.c.guard("deleteAcls");

    if (!this.c.aclsEnabled)
      throw namedError("KafkaJSProtocolError", "No Authorizer is configured on the broker", {
        type: "SECURITY_DISABLED",
      });

    return {
      throttleTime: 0,
      filterResponses: filters.map((f) => {
        const matching = this.c.acls.filter((a) => this.aclMatches(a, f));

        for (const m of matching) this.c.acls.splice(this.c.acls.indexOf(m), 1);

        return { errorCode: 0, errorMessage: null, matchingAcls: matching };
      }),
    };
  }
  async listGroups() {
    this.c.guard("listGroups");

    return { groups: [...this.c.groups].map(([groupId, g]) => ({ groupId, protocolType: g.protocolType })) };
  }
  async describeGroups(ids: string[]) {
    this.c.guard("describeGroups");

    return {
      groups: ids.map((groupId) => {
        const g = this.c.groups.get(groupId);

        if (!g) return { groupId, state: "Dead", protocol: "", protocolType: "", members: [] };

        return {
          groupId,
          state: g.state,
          protocol: g.protocol,
          protocolType: g.protocolType,
          members: g.members.map((m) => ({
            memberId: m.memberId,
            clientId: m.clientId,
            clientHost: m.clientHost,
            memberMetadata: Buffer.alloc(0),
            memberAssignment: encodeAssignment(m.assignment),
          })),
        };
      }),
    };
  }
  async fetchOffsets({ groupId }: { groupId: string }) {
    this.c.guard("fetchOffsets");
    const g = this.c.groups.get(groupId);

    return [...(g?.committed ?? [])].map(([topic, parts]) => ({
      topic,
      partitions: [...parts].map(([partition, offset]) => ({ partition, offset, metadata: null })),
    }));
  }
  async deleteGroups(ids: string[]) {
    if (this.c.groupDeleteFailures > 0) {
      this.c.groupDeleteFailures--;

      return ids.map((groupId) => ({ groupId, errorCode: 68 }));
    }

    for (const id of ids) this.c.groups.delete(id);

    return ids.map((groupId) => ({ groupId, errorCode: 0 }));
  }
}

function encodeAssignment(a: Record<string, number[]>): Buffer {
  const parts: Buffer[] = [];
  const i16 = (n: number) => Buffer.from([(n >> 8) & 0xff, n & 0xff]);
  const i32 = (n: number) => Buffer.from([(n >>> 24) & 0xff, (n >>> 16) & 0xff, (n >>> 8) & 0xff, n & 0xff]);

  parts.push(i16(0), i32(Object.keys(a).length));

  for (const [topic, partitions] of Object.entries(a)) {
    parts.push(i16(topic.length), Buffer.from(topic), i32(partitions.length), ...partitions.map(i32));
  }

  parts.push(i32(-1)); // null userData

  return Buffer.concat(parts);
}

type Handler = (e: { payload: any }) => void;

export class FakeConsumer {
  readonly events = {
    GROUP_JOIN: "consumer.group_join",
    CRASH: "consumer.crash",
    DISCONNECT: "consumer.disconnect",
  };
  readonly pausedPartitions = new Set<string>();
  readonly seeks: Array<{ topic: string; partition: number; offset: string }> = [];
  runOptions?: { autoCommit?: boolean };
  connected = false;
  stopped = false;
  private handlers = new Map<string, Handler[]>();
  private topic?: string;
  private fromBeginning = false;
  private eachMessage?: (p: { topic: string; partition: number; message: FakeRecord }) => Promise<void>;
  private positions = new Map<number, number>();
  private pumping = false;

  constructor(
    private readonly c: FakeKafkaCluster,
    readonly groupId: string,
  ) {}

  on(event: string, cb: Handler) {
    this.handlers.set(event, [...(this.handlers.get(event) ?? []), cb]);

    return () => undefined;
  }
  emit(event: string, payload: unknown) {
    for (const h of this.handlers.get(event) ?? []) h({ payload });
  }
  async connect() {
    this.c.guard("consumer.connect");
    this.connected = true;
  }
  async disconnect() {
    this.connected = false;
    this.c.consumers.delete(this);
  }
  async subscribe({ topics, fromBeginning }: { topics: string[]; fromBeginning?: boolean }) {
    this.c.guard("consumer.subscribe");
    this.topic = topics[0];
    this.fromBeginning = !!fromBeginning;
  }
  async run(opts: { autoCommit?: boolean; eachMessage: (p: any) => Promise<void> }) {
    this.runOptions = opts;
    this.eachMessage = opts.eachMessage;
    const t = this.c.topics.get(this.topic!);

    if (!t) throw namedError("KafkaJSProtocolError", "unknown topic", { type: "UNKNOWN_TOPIC_OR_PARTITION" });

    this.c.consumers.add(this);
    t.partitions.forEach((_, p) =>
      this.positions.set(p, this.fromBeginning ? t.low[p]! : this.c.high(this.topic!, p)),
    );
    queueMicrotask(() => {
      this.emit(this.events.GROUP_JOIN, {
        memberAssignment: { [this.topic!]: t.partitions.map((_, p) => p) },
      });
      void this.pump();
    });
  }
  seek({ topic, partition, offset }: { topic: string; partition: number; offset: string }) {
    this.seeks.push({ topic, partition, offset });
    this.positions.set(partition, Number(offset));
  }
  pause(list: Array<{ topic: string; partitions?: number[] }>) {
    for (const { topic, partitions } of list) {
      for (const p of partitions ?? [...this.positions.keys()]) this.pausedPartitions.add(`${topic}:${p}`);
    }
  }
  resume(list: Array<{ topic: string; partitions?: number[] }>) {
    for (const { topic, partitions } of list) {
      for (const p of partitions ?? [...this.positions.keys()]) this.pausedPartitions.delete(`${topic}:${p}`);
    }

    void this.pump();
  }
  async stop() {
    this.stopped = true;
  }
  /** Delivers everything available to unpaused partitions. */
  async pump(): Promise<void> {
    if (this.pumping || this.stopped || !this.eachMessage || !this.topic) return;

    this.pumping = true;

    try {
      for (const [partition, pos] of [...this.positions]) {
        let next = pos;
        const t = this.c.topics.get(this.topic)!;

        while (
          !this.stopped &&
          !this.pausedPartitions.has(`${this.topic}:${partition}`) &&
          next < this.c.high(this.topic, partition)
        ) {
          const record = t.partitions[partition]![next - t.low[partition]!]!;

          this.positions.set(partition, ++next);
          await this.eachMessage({ topic: this.topic, partition, message: record });
        }
      }
    } finally {
      this.pumping = false;
    }
  }
  /** Test helper: simulate KafkaJS's crash event. */
  crash(error: Error) {
    this.emit(this.events.CRASH, { error, groupId: this.groupId, restart: false });
  }
}

export class FakeProducer {
  connected = false;
  /** Mirrors KafkaJS: every topic ever sent to stays a metadata target, so a later-deleted one breaks the producer. */
  private readonly targets = new Set<string>();
  constructor(private readonly c: FakeKafkaCluster) {}
  async connect() {
    this.c.guard("producer.connect");
    this.connected = true;
  }
  async disconnect() {
    this.connected = false;
  }
  async send({
    topic,
    messages,
  }: {
    topic: string;
    acks?: number;
    messages: Array<{
      key?: Buffer | null;
      value?: Buffer | null;
      headers?: Record<string, Buffer | string>;
      partition?: number;
    }>;
  }) {
    this.c.guard("producer.send");
    this.targets.add(topic);

    for (const target of this.targets) {
      if (!this.c.topics.has(target) || this.c.isHidden(target)) {
        throw namedError("KafkaJSProtocolError", "This server does not host this topic-partition", {
          type: "UNKNOWN_TOPIC_OR_PARTITION",
          code: 3,
        });
      }
    }

    const t = this.c.topics.get(topic);

    if (!t)
      throw namedError("KafkaJSProtocolError", "This server does not host this topic-partition", {
        type: "UNKNOWN_TOPIC_OR_PARTITION",
      });

    return messages.map((m, i) => {
      const partition =
        m.partition ??
        (m.key
          ? [...m.key].reduce((h, b) => (h * 31 + b) >>> 0, 7) % t.partitions.length
          : i % t.partitions.length);

      if (!t.partitions[partition])
        throw namedError("KafkaJSProtocolError", "unknown partition", { type: "UNKNOWN_TOPIC_OR_PARTITION" });

      const offset = this.c.high(topic, partition);

      this.c.produce(topic, partition, {
        key: m.key,
        value: m.value,
        headers: Object.fromEntries(Object.entries(m.headers ?? {}).map(([k, v]) => [k, v.toString()])),
      });
      this.c.produced.push({
        topic,
        partition,
        key: m.key ?? null,
        value: m.value ?? null,
        headers: m.headers ?? {},
      });

      return {
        topicName: topic,
        partition,
        errorCode: 0,
        baseOffset: String(offset),
        logAppendTime: "-1",
        logStartOffset: "0",
      };
    });
  }
}
