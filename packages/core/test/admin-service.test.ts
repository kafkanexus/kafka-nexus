import { describe, expect, it } from "vitest";
import { setup } from "./helpers.js";

describe("AdminService.listTopics", () => {
  it("returns partitions with leader, replicas and ISR", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("orders", { partitions: 3, replicationFactor: 2 }).addTopic("__consumer_offsets");
    const topics = await admin.listTopics();

    expect(topics.map((t) => t.name)).toEqual(["__consumer_offsets", "orders"]);
    const orders = topics[1]!;

    expect(orders.partitionCount).toBe(3);
    expect(orders.replicationFactor).toBe(2);
    expect(orders.partitions[0]).toMatchObject({
      partitionId: 0,
      leader: 1,
      replicas: [1, 2],
      isr: [1, 2],
      underReplicated: false,
    });
    expect(topics[0]!.isInternal).toBe(true);
  });

  it("returns [] for an empty cluster", async () => {
    expect(await setup().admin.listTopics()).toEqual([]);
  });

  it("maps a down broker to BROKER_UNAVAILABLE and reconnects afterwards", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("a");
    cluster.down = true;
    await expect(admin.listTopics()).rejects.toMatchObject({ code: "BROKER_UNAVAILABLE", retriable: true });
    cluster.down = false;
    await expect(admin.listTopics()).resolves.toHaveLength(1);
  });

  it("maps authorization and authentication failures", async () => {
    const { cluster, admin } = setup();

    cluster.failNext(
      "listTopics",
      Object.assign(new Error("denied"), {
        name: "KafkaJSProtocolError",
        type: "TOPIC_AUTHORIZATION_FAILED",
      }),
    );
    await expect(admin.listTopics()).rejects.toMatchObject({ code: "AUTHORIZATION_FAILED" });
    cluster.failNext(
      "listTopics",
      Object.assign(new Error("bad creds"), { name: "KafkaJSSASLAuthenticationError" }),
    );
    await expect(admin.listTopics()).rejects.toMatchObject({ code: "AUTHENTICATION_FAILED" });
    cluster.failNext("listTopics", Object.assign(new Error("slow"), { name: "KafkaJSRequestTimeoutError" }));
    await expect(admin.listTopics()).rejects.toMatchObject({ code: "TIMEOUT" });
  });

  it("scrubs the configured password from error messages", async () => {
    const { cluster, admin } = setup({ secret: "hunter22" });

    cluster.failNext(
      "listTopics",
      Object.assign(new Error("auth failed for password hunter22"), {
        name: "KafkaJSSASLAuthenticationError",
      }),
    );
    const err = await admin.listTopics().catch((e) => e);

    expect(err.message).not.toContain("hunter22");
    expect(err.message).toContain("[REDACTED]");
  });
});

describe("AdminService.getTopic", () => {
  it("includes offsets and message counts", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("t", { partitions: 2 });
    cluster.produce("t", 0, { value: "a" });
    cluster.produce("t", 0, { value: "b" });
    const t = await admin.getTopic("t");

    expect(t.partitions[0]).toMatchObject({
      earliestOffset: "0",
      latestOffset: "2",
      highWatermark: "2",
      messageCount: "2",
    });
    expect(t.partitions[1]).toMatchObject({ latestOffset: "0", messageCount: "0" });
  });
  it("404s unknown topics and rejects invalid names before hitting Kafka", async () => {
    const { admin } = setup();

    await expect(admin.getTopic("missing")).rejects.toMatchObject({ code: "TOPIC_NOT_FOUND" });
    expect(() => admin.getTopic("bad name!")).toThrowError(
      expect.objectContaining({ code: "INVALID_TOPIC" }),
    );
  });
});

describe("shared admin client health", () => {
  it("survives deleted and non-existent topics (KafkaJS target-topic poisoning)", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("a");
    cluster.produce("a", 0, { value: "x" });
    expect((await admin.getTopic("a")).partitions[0]!.latestOffset).toBe("1");

    cluster.topics.delete("a"); // topic removed behind the daemon's back
    cluster.addTopic("b");
    expect((await admin.getTopic("b")).name).toBe("b"); // would fail forever without recycling the admin

    await expect(admin.getTopic("ghost")).rejects.toMatchObject({ code: "TOPIC_NOT_FOUND" });
    expect((await admin.getTopic("b")).name).toBe("b"); // and a typo doesn't poison the next call either
    expect(cluster.adminConnects).toBeGreaterThan(1);
  });

  it("recycling does not break tail consumers that read offsets", async () => {
    const { cluster, consumers } = setup();

    cluster.addTopic("gone");
    await consumers.tailMessages("gone", undefined, 1, { maxDurationMs: 50 }).close();
    cluster.topics.delete("gone");
    cluster.addTopic("live");
    cluster.produce("live", 0, { value: "v" });
    const got = [];

    for await (const m of consumers.tailMessages("live", 0, 1, { start: { type: "earliest" } }))
      got.push(m.value?.data);

    expect(got).toEqual(["v"]);
  });
});

describe("AdminService topic configs", () => {
  it("returns overrides and effective entries", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("t", { configs: { "retention.ms": "3600000" } });
    const c = await admin.getTopicConfigs("t");

    expect(c.overrides).toEqual({ "retention.ms": "3600000" });
    expect(c.entries.find((e) => e.name === "cleanup.policy")).toMatchObject({
      value: "delete",
      isOverride: false,
      source: "DEFAULT_CONFIG",
    });
  });

  it("hides sensitive values", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("t");
    cluster.topics.get("t")!.configs.set("secret.thing", { value: "topsecret", source: 5, sensitive: true });
    const c = await admin.getTopicConfigs("t");

    expect(JSON.stringify(c)).not.toContain("topsecret");
  });

  it("preserves unrelated overrides when updating one key (AlterConfigs replaces the set)", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("t", { configs: { "max.message.bytes": "2000000", "retention.ms": "86400000" } });
    const r = await admin.updateTopicConfigs("t", { "retention.ms": "172800000" });

    expect(r.applied).toBe(true);
    expect(r.changes).toEqual([{ key: "retention.ms", from: "86400000", to: "172800000" }]);
    expect(cluster.alterCalls[0]!.entries).toEqual({
      "max.message.bytes": "2000000",
      "retention.ms": "172800000",
    });
    expect(r.configs!.overrides).toEqual({ "max.message.bytes": "2000000", "retention.ms": "172800000" });
  });

  it("is a no-op when nothing changes", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("t", { configs: { "retention.ms": "86400000" } });
    const r = await admin.updateTopicConfigs("t", { "retention.ms": "86400000" });

    expect(r).toMatchObject({ applied: false, changes: [] });
    expect(cluster.alterCalls).toHaveLength(0);
  });

  it("requires confirmation for destructive changes", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("t", { configs: { "retention.ms": "86400000" } });
    await expect(admin.updateTopicConfigs("t", { "retention.ms": "1000" })).rejects.toMatchObject({
      code: "DESTRUCTIVE_CHANGE_REQUIRES_CONFIRMATION",
    });
    await expect(admin.updateTopicConfigs("t", { "retention.ms": "3600000" })).rejects.toMatchObject({
      code: "DESTRUCTIVE_CHANGE_REQUIRES_CONFIRMATION",
    });
    await expect(admin.updateTopicConfigs("t", { "cleanup.policy": "compact" })).rejects.toMatchObject({
      code: "DESTRUCTIVE_CHANGE_REQUIRES_CONFIRMATION",
    });
    expect(cluster.alterCalls).toHaveLength(0);
    const ok = await admin.updateTopicConfigs("t", { "retention.ms": "3600000" }, { allowDestructive: true });

    expect(ok.applied).toBe(true);
  });

  it("allows raising retention and unlimited retention without confirmation", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("t", { configs: { "retention.ms": "86400000" } });
    await expect(admin.updateTopicConfigs("t", { "retention.ms": "-1" })).resolves.toMatchObject({
      applied: true,
    });
  });

  it("dry-run validates on the broker without applying", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("t");
    const r = await admin.updateTopicConfigs("t", { "retention.ms": "999999999" }, { dryRun: true });

    expect(r).toMatchObject({ applied: false, dryRun: true });
    expect(cluster.alterCalls[0]).toMatchObject({ validateOnly: true });
    expect((await admin.getTopicConfigs("t")).overrides).toEqual({});
  });

  it("rejects invalid config input and read-only keys", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("t");
    cluster.topics.get("t")!.configs.set("ro.key", { value: "1", source: 4, readOnly: true });
    await expect(admin.updateTopicConfigs("t", { "retention.ms": "abc" })).rejects.toMatchObject({
      code: "INVALID_CONFIGURATION",
    });
    await expect(admin.updateTopicConfigs("t", {})).rejects.toMatchObject({ code: "INVALID_CONFIGURATION" });
    await expect(admin.updateTopicConfigs("t", { "ro.key": "2" })).rejects.toMatchObject({
      code: "INVALID_CONFIGURATION",
    });
    await expect(admin.updateTopicConfigs("missing", { "retention.ms": "1000000" })).rejects.toMatchObject({
      code: "TOPIC_NOT_FOUND",
    });
  });

  it("never merges against a lagging broker's old overrides (KRaft sends each read to a random broker)", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("t", { configs: { "max.message.bytes": "2000000", "retention.ms": "86400000" } });
    cluster.laggingBrokerReads = 3;
    await admin.updateTopicConfigs("t", { "retention.ms": "172800000" });
    // The read this reset merges against lands on the lagging broker: without read-your-writes it re-sent the
    // old retention.ms and silently reverted the edit above (seen on a real 3-broker cluster).
    const reset = await admin.updateTopicConfigs("t", {}, { reset: ["max.message.bytes"] });

    expect(cluster.alterCalls.at(-1)!.entries).toEqual({ "retention.ms": "172800000" });
    expect(reset.configs!.overrides).toEqual({ "retention.ms": "172800000" });
    expect((await admin.getTopicConfigs("t")).overrides).toEqual({ "retention.ms": "172800000" });
  });

  it("does not skip a reset because a lagging broker has not seen the override yet", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("t");
    cluster.laggingBrokerReads = 3;
    await admin.updateTopicConfigs("t", { "max.message.bytes": "2000000" });
    const reset = await admin.updateTopicConfigs("t", {}, { reset: ["max.message.bytes"] });

    expect(reset).toMatchObject({ applied: true, changes: [{ key: "max.message.bytes", to: null }] });
    expect(cluster.alterCalls.at(-1)!.entries).toEqual({});
  });

  it("lets a change made outside this process win once no broker agrees with our last write", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("t");
    await admin.updateTopicConfigs("t", { "retention.ms": "1209600000" });
    cluster.topics.get("t")!.configs.set("retention.ms", { value: "2419200000", source: 1 }); // kafka-configs.sh

    expect((await admin.getTopicConfigs("t")).overrides).toEqual({ "retention.ms": "2419200000" });
    const r = await admin.updateTopicConfigs("t", { "max.message.bytes": "2000000" });

    expect(r.configs!.overrides).toEqual({ "retention.ms": "2419200000", "max.message.bytes": "2000000" });
  });

  it("edits a just-created topic even when the first config read hits a broker that does not know it yet", async () => {
    const { cluster, admin } = setup();

    await admin.createTopic({
      name: "t",
      partitions: 1,
      replicationFactor: 1,
      configs: { "retention.ms": "86400000" },
    });
    cluster.hidden.set("t", 3); // more misses than withAdmin's own unknown-topic retry absorbs
    const r = await admin.updateTopicConfigs("t", { "max.message.bytes": "2000000" });

    expect(r.configs!.overrides).toEqual({ "retention.ms": "86400000", "max.message.bytes": "2000000" });
  });

  it("supports arbitrary future config keys", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("t");
    await expect(
      admin.updateTopicConfigs("t", { "message.timestamp.type": "LogAppendTime" }),
    ).resolves.toMatchObject({ applied: true });
  });
});

describe("AdminService consumer groups", () => {
  it("lists, describes (with decoded assignments) and computes lag", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("t", { partitions: 2 });

    for (let i = 0; i < 10; i++) cluster.produce("t", 0, { value: String(i) });

    for (let i = 0; i < 4; i++) cluster.produce("t", 1, { value: String(i) });

    cluster.addGroup("g1", {
      members: [{ memberId: "m1", clientId: "app", clientHost: "/10.0.0.1", assignment: { t: [1, 0] } }],
    });
    cluster.commit("g1", "t", 0, 7);
    cluster.commit("g1", "t", 1, -1); // never committed: lag counts from log start

    expect(await admin.listConsumerGroups()).toEqual([
      { groupId: "g1", protocolType: "consumer", state: "Stable" },
    ]);
    const d = await admin.describeConsumerGroup("g1", { includeLag: true });

    expect(d.members[0]!.assignments).toEqual([{ topic: "t", partitions: [0, 1] }]);
    expect(d.lag!.totalLag).toBe(3 + 4);
    expect(d.lag!.partitions).toEqual([
      { topic: "t", partition: 0, committedOffset: "7", logEndOffset: "10", lag: 3 },
      { topic: "t", partition: 1, committedOffset: null, logEndOffset: "4", lag: 4 },
    ]);
    expect(d.lag!.topics).toEqual([{ topic: "t", lag: 7 }]);
  });

  it("includes partitions the group is assigned but never committed (OffsetFetch omits them)", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("t", { partitions: 2 });

    for (let i = 0; i < 6; i++) cluster.produce("t", 0, { value: "a" });

    for (let i = 0; i < 5; i++) cluster.produce("t", 1, { value: "b" });

    cluster.addGroup("g", {
      members: [{ memberId: "m", clientId: "c", clientHost: "/h", assignment: { t: [0, 1] } }],
    });
    cluster.commit("g", "t", 0, 6); // partition 1 has no commit and is not returned by fetchOffsets
    const lag = await admin.getConsumerGroupLag("g");

    expect(lag.partitions).toEqual([
      { topic: "t", partition: 0, committedOffset: "6", logEndOffset: "6", lag: 0 },
      { topic: "t", partition: 1, committedOffset: null, logEndOffset: "5", lag: 5 },
    ]);
    expect(lag.totalLag).toBe(5);
  });

  it("reports GROUP_NOT_FOUND for dead groups", async () => {
    await expect(setup().admin.describeConsumerGroup("ghost")).rejects.toMatchObject({
      code: "GROUP_NOT_FOUND",
    });
  });
});
