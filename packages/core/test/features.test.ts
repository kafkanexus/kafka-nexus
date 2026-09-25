import { describe, expect, it, vi } from "vitest";
import { ClusterConfigSchema } from "@kafka-nexus/shared-dto";
import { KafkaClientManager, buildKafkaConfig } from "../src/index.js";
import { FakeKafkaCluster } from "../src/testing/index.js";
import { setup } from "./helpers.js";

describe("resetting topic overrides", () => {
  it("removes an override so the broker default applies, preserving the rest", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("t", { configs: { "max.message.bytes": "2000000", "segment.ms": "600000" } });
    const r = await admin.updateTopicConfigs("t", {}, { reset: ["segment.ms"] });

    expect(r.changes).toEqual([{ key: "segment.ms", from: "600000", to: null }]);
    expect(r.configs!.overrides).toEqual({ "max.message.bytes": "2000000" });
    expect(cluster.alterCalls[0]!.entries).toEqual({ "max.message.bytes": "2000000" });
  });
  it("resetting a key with no override is a no-op; data-affecting resets need confirmation", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("t", { configs: { "retention.ms": "3600000" } });
    expect(await admin.updateTopicConfigs("t", {}, { reset: ["segment.ms"] })).toMatchObject({
      applied: false,
      changes: [],
    });
    await expect(admin.updateTopicConfigs("t", {}, { reset: ["retention.ms"] })).rejects.toMatchObject({
      code: "DESTRUCTIVE_CHANGE_REQUIRES_CONFIRMATION",
    });
    await expect(
      admin.updateTopicConfigs("t", {}, { reset: ["retention.ms"], allowDestructive: true }),
    ).resolves.toMatchObject({ applied: true });
  });
  it("rejects setting and resetting the same key, and empty requests", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("t");
    await expect(
      admin.updateTopicConfigs("t", { "segment.ms": "1000" }, { reset: ["segment.ms"] }),
    ).rejects.toMatchObject({ code: "INVALID_CONFIGURATION" });
    await expect(admin.updateTopicConfigs("t", {}, {})).rejects.toMatchObject({
      code: "INVALID_CONFIGURATION",
    });
  });
});

describe("topic lifecycle", () => {
  it("creates topics with partitions and configs; duplicates and bad replication fail clearly", async () => {
    const { cluster, admin } = setup();

    const t = await admin.createTopic({
      name: "orders",
      partitions: 3,
      configs: { "retention.ms": "86400000" },
    });

    expect(t).toMatchObject({ name: "orders", partitionCount: 3 });
    expect((await admin.getTopicConfigs("orders")).overrides).toEqual({ "retention.ms": "86400000" });
    await expect(admin.createTopic({ name: "orders" })).rejects.toMatchObject({
      code: "TOPIC_ALREADY_EXISTS",
    });
    await expect(admin.createTopic({ name: "x", replicationFactor: 3 })).rejects.toMatchObject({
      code: "INVALID_CONFIGURATION",
    });
    await expect(admin.createTopic({ name: "bad name" })).rejects.toMatchObject({
      code: "INVALID_CONFIGURATION",
    });
    expect(cluster.topics.size).toBe(1);
  });
  it("deleting requires the topic name back, refuses internal topics, and 404s typos", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("orders").addTopic("__consumer_offsets");
    await expect(admin.deleteTopic("orders", "")).rejects.toMatchObject({
      code: "DESTRUCTIVE_CHANGE_REQUIRES_CONFIRMATION",
    });
    await expect(admin.deleteTopic("orders", "order")).rejects.toMatchObject({
      code: "DESTRUCTIVE_CHANGE_REQUIRES_CONFIRMATION",
    });
    await expect(admin.deleteTopic("__consumer_offsets", "__consumer_offsets")).rejects.toMatchObject({
      code: "INVALID_TOPIC",
    });
    await expect(admin.deleteTopic("ghost", "ghost")).rejects.toMatchObject({ code: "TOPIC_NOT_FOUND" });
    expect(cluster.topics.has("orders")).toBe(true);
    await admin.deleteTopic("orders", "orders");
    expect(cluster.topics.has("orders")).toBe(false);
  });
  it("waits out the leader-election window after adding partitions (NOT_LEADER_FOR_PARTITION on real brokers)", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("t", { partitions: 1 });
    cluster.leaderElectionDelay = 2; // the next two offset reads after createPartitions fail, like a real broker
    const t = await admin.increasePartitions("t", 3);

    expect(t.partitionCount).toBe(3);
  });

  it("only allows increasing the partition count", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("t", { partitions: 2 });
    expect((await admin.increasePartitions("t", 5)).partitionCount).toBe(5);
    await expect(admin.increasePartitions("t", 5)).rejects.toMatchObject({ code: "INVALID_CONFIGURATION" });
    await expect(admin.increasePartitions("t", 3)).rejects.toMatchObject({ code: "INVALID_CONFIGURATION" });
  });
});

describe("eventual consistency on multi-broker clusters", () => {
  it("createTopic returns only once the topic is visible everywhere it will be read", async () => {
    const { cluster, admin } = setup();

    cluster.propagationDelay = 4; // the next 4 reads of the topic still say "unknown topic"
    const t = await admin.createTopic({ name: "orders", partitions: 2 });

    expect(t).toMatchObject({ name: "orders", partitionCount: 2 });
  });

  it("does not mistake KafkaJS's answer to its own retried createTopics for 'already exists'", async () => {
    const { cluster, admin } = setup();

    cluster.createReturnsFalseOnce = true;
    await expect(admin.createTopic({ name: "orders" })).resolves.toMatchObject({ name: "orders" });
    await expect(admin.createTopic({ name: "orders" })).rejects.toMatchObject({
      code: "TOPIC_ALREADY_EXISTS",
    }); // a real duplicate still fails
  });

  it("config updates return the applied state, not a stale snapshot", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("t", { configs: { "max.message.bytes": "2000000", "retention.ms": "86400000" } });
    cluster.propagationDelay = 3;
    const r = await admin.updateTopicConfigs("t", { "retention.ms": "172800000" });

    expect(r.configs!.overrides).toEqual({ "max.message.bytes": "2000000", "retention.ms": "172800000" });
  });

  it("deleteTopic waits until the topic has left the listing", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("t");
    cluster.propagationDelay = 3;
    await admin.deleteTopic("t", "t");
    expect(await admin.listTopics()).toEqual([]);
  });

  it("adding partitions right after creation works while metadata is still propagating", async () => {
    const { cluster, admin } = setup();

    cluster.propagationDelay = 3;
    await admin.createTopic({ name: "t", partitions: 1 });
    cluster.propagationDelay = 0;
    expect((await admin.increasePartitions("t", 4)).partitionCount).toBe(4);
  });
});

describe("partition reassignment", () => {
  it("validates brokers/partitions, applies, and lists in-progress moves", async () => {
    const { cluster, admin } = setup();

    cluster.brokers = [1, 2, 3].map((n) => ({ nodeId: n, host: `b${n}`, port: 9092 }));
    cluster.addTopic("t", { partitions: 2, replicationFactor: 1 });
    await admin.reassignPartitions("t", [{ partition: 0, replicas: [2, 3] }]);
    expect((await admin.getTopic("t")).partitions[0]!.replicas).toEqual([2, 3]);
    await expect(admin.reassignPartitions("t", [{ partition: 0, replicas: [9] }])).rejects.toMatchObject({
      code: "INVALID_CONFIGURATION",
    });
    await expect(admin.reassignPartitions("t", [{ partition: 7, replicas: [1] }])).rejects.toMatchObject({
      code: "INVALID_CONFIGURATION",
    });
    await expect(admin.reassignPartitions("t", [{ partition: 0, replicas: [1, 1] }])).rejects.toMatchObject({
      code: "INVALID_CONFIGURATION",
    });
    cluster.reassigning = [
      { topic: "t", partitionIndex: 1, replicas: [1, 2], addingReplicas: [2], removingReplicas: [] },
    ];
    expect(await admin.listReassignments("t")).toEqual([
      { topic: "t", partition: 1, replicas: [1, 2], addingReplicas: [2], removingReplicas: [] },
    ]);
    expect(await admin.listReassignments()).toHaveLength(1);
  });
});

describe("ACLs", () => {
  const acl = {
    resourceType: "topic",
    resourceName: "orders",
    principal: "User:alice",
    operation: "read",
    permission: "allow",
  } as const;

  it("creates, lists (with filters) and deletes", async () => {
    const { admin } = setup();

    await admin.createAcl(acl);
    await admin.createAcl({
      ...acl,
      resourceName: "payments",
      principal: "User:bob",
      operation: "write",
      permission: "deny",
      patternType: "prefixed",
    });
    expect(await admin.listAcls()).toHaveLength(2);
    expect(await admin.listAcls({ resourceName: "orders" })).toEqual([
      { ...acl, patternType: "literal", host: "*" },
    ]);
    expect(await admin.listAcls({ principal: "User:bob" })).toMatchObject([
      { patternType: "prefixed", permission: "deny", operation: "write" },
    ]);
    expect(await admin.deleteAcl(acl)).toBe(1);
    expect(await admin.listAcls()).toHaveLength(1);
  });
  it("reports NOT_SUPPORTED without an authorizer and validates principals", async () => {
    const { cluster, admin } = setup();

    cluster.aclsEnabled = false;
    await expect(admin.listAcls()).rejects.toMatchObject({ code: "NOT_SUPPORTED" });
    cluster.aclsEnabled = true;
    await expect(admin.createAcl({ ...acl, principal: "alice" })).rejects.toMatchObject({
      code: "INVALID_CONFIGURATION",
    });
  });
});

describe("ProducerService", () => {
  it("produces text with key/headers and returns the assigned partition/offset", async () => {
    const { cluster, manager } = setup();

    cluster.addTopic("t", { partitions: 2 });

    const r = await manager
      .producer("c1")
      .produce("t", { key: "k", value: '{"a":1}', headers: { trace: "abc" }, partition: 1 });

    expect(r).toMatchObject({ topic: "t", partition: 1, offset: "0", sizeBytes: 1 + 7 + 8 });
    expect(cluster.produced[0]).toMatchObject({ partition: 1 });
    expect(cluster.produced[0]!.value!.toString()).toBe('{"a":1}');
    expect(cluster.produced[0]!.headers.trace!.toString()).toBe("abc");
  });
  it("supports base64 binary and tombstones (null value)", async () => {
    const { cluster, manager } = setup();

    cluster.addTopic("t");
    await manager
      .producer("c1")
      .produce("t", { value: Buffer.from([0, 1, 2, 255]).toString("base64"), encoding: "base64" });
    await manager.producer("c1").produce("t", { key: "gone", value: null });
    expect([...cluster.produced[0]!.value!]).toEqual([0, 1, 2, 255]);
    expect(cluster.produced[1]!.value).toBeNull();
  });
  it("validates input, size and destination, and maps broker failures", async () => {
    const { cluster, manager } = setup();

    cluster.addTopic("t");
    const p = manager.producer("c1");

    await expect(p.produce("bad topic", { value: "x" })).rejects.toMatchObject({ code: "INVALID_TOPIC" });
    await expect(p.produce("t", { value: "!!!", encoding: "base64" })).rejects.toMatchObject({
      code: "VALIDATION_ERROR",
    });
    await expect(p.produce("t", { value: "x".repeat(1024 * 1024 + 1) })).rejects.toMatchObject({
      code: "VALIDATION_ERROR",
    });
    await expect(p.produce("ghost", { value: "x" })).rejects.toMatchObject({ code: "TOPIC_NOT_FOUND" });
    await expect(p.produce("t", { value: "x", partition: 9 })).rejects.toMatchObject({
      code: "TOPIC_NOT_FOUND",
    });
    cluster.down = true;
    await manager.producer("c1").disconnect();
    await expect(p.produce("t", { value: "x" })).rejects.toMatchObject({ code: "BROKER_UNAVAILABLE" });
  });
  it("waits out topic propagation right after creation (fresh producer + retry)", async () => {
    const { cluster, manager } = setup();

    cluster.propagationDelay = 2;
    cluster.addTopic("t");
    cluster.hidden.set("t", 2); // the next 2 sends still say "unknown topic"
    await expect(manager.producer("c1").produce("t", { value: "x" })).resolves.toMatchObject({ topic: "t" });
  });

  it("survives a topic deleted after the producer sent to it (KafkaJS target-topic poisoning)", async () => {
    const { cluster, manager } = setup();

    cluster.addTopic("a").addTopic("b");
    const p = manager.producer("c1");

    await p.produce("a", { value: "1" });
    cluster.topics.delete("a"); // gone; a stale producer would now fail for EVERY topic
    await expect(p.produce("b", { value: "2" })).resolves.toMatchObject({ topic: "b" });
    await expect(p.produce("a", { value: "3" })).rejects.toMatchObject({ code: "TOPIC_NOT_FOUND" });
    await expect(p.produce("b", { value: "4" })).resolves.toMatchObject({ topic: "b" }); // and a typo doesn't poison the next call
  });

  it("round-trips through a live tail", async () => {
    const { cluster, manager, consumers } = setup();

    cluster.addTopic("t");
    const stream = consumers.tailMessages("t", undefined, 1);

    await new Promise((r) => setTimeout(r, 20));
    await manager.producer("c1").produce("t", { key: "k1", value: "hello" });
    const got = await stream.next();

    expect(got.value).toMatchObject({ key: { data: "k1" }, value: { data: "hello" }, valueFormat: "text" });
  });
  it("disconnectAll closes the producer", async () => {
    const { cluster, manager } = setup();

    cluster.addTopic("t");
    await manager.producer("c1").produce("t", { value: "x" });
    await manager.disconnectAll();
    // a later produce reconnects transparently
    await expect(manager.producer("c1").produce("t", { value: "y" })).resolves.toBeTruthy();
  });
});

describe("SASL configuration", () => {
  const base = { id: "x", bootstrapServers: ["b:1"], securityProtocol: "SASL_SSL" as const };
  const logger = { debug() {}, info() {}, warn() {}, error() {} };

  it("builds oauthbearer, aws and scram options", async () => {
    const oauth = buildKafkaConfig(
      ClusterConfigSchema.parse({
        ...base,
        sasl: {
          mechanism: "oauthbearer",
          tokenEndpoint: "https://idp/token",
          clientId: "c",
          clientSecret: "shh-secret",
        },
      }),
      logger,
    );

    expect(oauth.sasl).toMatchObject({ mechanism: "oauthbearer" });
    expect(typeof (oauth.sasl as { oauthBearerProvider: unknown }).oauthBearerProvider).toBe("function");

    const aws = buildKafkaConfig(
      ClusterConfigSchema.parse({
        ...base,
        sasl: {
          mechanism: "aws",
          authorizationIdentity: "AID",
          accessKeyId: "AK",
          secretAccessKey: "SK",
          sessionToken: "ST",
        },
      }),
      logger,
    );

    expect(aws.sasl).toEqual({
      mechanism: "aws",
      authorizationIdentity: "AID",
      accessKeyId: "AK",
      secretAccessKey: "SK",
      sessionToken: "ST",
    });

    const scram = buildKafkaConfig(
      ClusterConfigSchema.parse({
        ...base,
        sasl: { mechanism: "scram-sha-256", username: "u", password: "p" },
      }),
      logger,
    );

    expect(scram.sasl).toEqual({ mechanism: "scram-sha-256", username: "u", password: "p" });
  });
  it("never exposes oauth/aws secrets publicly or in scrubbed errors", async () => {
    const cluster = new FakeKafkaCluster();
    const manager = new KafkaClientManager({ kafkaFactory: () => cluster.kafka() });

    const pub = manager.registerCluster({
      ...base,
      id: "o",
      sasl: {
        mechanism: "oauthbearer",
        tokenEndpoint: "https://idp/token",
        clientId: "cid",
        clientSecret: "supersecretvalue",
      },
    });

    manager.registerCluster({
      ...base,
      id: "a",
      sasl: {
        mechanism: "aws",
        authorizationIdentity: "AID",
        accessKeyId: "AKIA-x",
        secretAccessKey: "awssecretvalue",
        sessionToken: "sessiontokenvalue",
      },
    });
    expect(JSON.stringify([pub, manager.listClusters()])).not.toMatch(
      /supersecretvalue|awssecretvalue|sessiontokenvalue/,
    );
    expect(pub.saslMechanism).toBe("oauthbearer");
    expect(manager.secretsFor("o")).toContain("supersecretvalue");
    expect(manager.secretsFor("a")).toEqual(expect.arrayContaining(["awssecretvalue", "sessiontokenvalue"]));
    expect(manager.sanitize("a", "failed with awssecretvalue")).toBe("failed with [REDACTED]");
  });
  it("rejects incomplete oauth/aws configs", () => {
    expect(
      ClusterConfigSchema.safeParse({ ...base, sasl: { mechanism: "oauthbearer", clientId: "c" } }).success,
    ).toBe(false);
    expect(
      ClusterConfigSchema.safeParse({ ...base, sasl: { mechanism: "aws", accessKeyId: "a" } }).success,
    ).toBe(false);
  });
});

describe("decoded payloads in tails (with registry)", () => {
  it("attaches decoded JSON for registry-framed values", async () => {
    const avro = (await import("avsc")).default;

    const type = avro.Type.forSchema({
      type: "record",
      name: "Order",
      fields: [
        { name: "id", type: "int" },
        { name: "note", type: ["null", "string"], default: null },
      ],
    });

    vi.stubGlobal("fetch", async (url: string) => {
      if (String(url).endsWith("/schemas/ids/7"))
        return new Response(JSON.stringify({ schema: JSON.stringify(type.schema()) }), { status: 200 });

      return new Response("{}", { status: 404 });
    });

    try {
      const cluster = new FakeKafkaCluster();
      const manager = new KafkaClientManager({ kafkaFactory: () => cluster.kafka() });

      manager.registerCluster({
        id: "r",
        bootstrapServers: ["b:1"],
        schemaRegistry: { url: "http://registry:8081" },
      });
      cluster.addTopic("t");
      const framed = Buffer.concat([Buffer.from([0, 0, 0, 0, 7]), type.toBuffer({ id: 42, note: "hi" })]);

      cluster.produce("t", 0, { value: framed });
      const stream = manager.consumers("r").tailMessages("t", 0, 1, { start: { type: "earliest" } });
      const m = (await stream.next()).value!;

      expect(m.schemaId).toBe(7);
      expect(m.decoded).toMatchObject({ format: "avro", schemaId: 7 });
      expect(JSON.parse(m.decoded!.json!)).toEqual({ id: 42, note: { string: "hi" } });
    } finally {
      vi.unstubAllGlobals();
    }
  });
});
