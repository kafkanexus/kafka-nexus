import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { WS_CLIENT_EVENTS as C, WS_SERVER_EVENTS as S } from "@kafka-nexus/shared-dto";
import { collect, emitAck, startDaemon, waitFor, type TestHarness } from "./helpers";
import { KAFKA_MANAGER } from "../src/kafka/kafka.module";
import type { KafkaClientManager } from "@kafka-nexus/core";

let h: TestHarness;

const activeStreams = () =>
  (h.app.get(KAFKA_MANAGER) as KafkaClientManager).consumers("default").activeStreams;

afterEach(() => h.close());

describe("ClusterGateway", () => {
  beforeEach(async () => {
    h = await startDaemon({}, (c) => c.addTopic("orders", { partitions: 2 }));
  });

  it("streams topic messages using the shared event contract", async () => {
    const s = await h.connect();
    const messages = collect(s, S.topicMessage);
    const ack = await emitAck(s, C.topicSubscribe, { topic: "orders" });

    expect(ack.ok).toBe(true);
    expect(typeof ack.subscriptionId).toBe("string");
    await waitFor(() => h.cluster.consumers.size === 1);
    await new Promise((r) => setTimeout(r, 30));
    h.cluster.produce("orders", 1, { key: "k", value: '{"a":1}' });
    await waitFor(() => messages.length === 1);
    expect(messages[0]).toMatchObject({
      subscriptionId: ack.subscriptionId,
      message: { topic: "orders", partition: 1, offset: "0", valueFormat: "json", key: { data: "k" } },
    });
  });

  it("ends the stream with topic.ended when the limit is reached", async () => {
    const s = await h.connect();
    const ended = collect(s, S.topicEnded);
    const messages = collect(s, S.topicMessage);

    const ack = await emitAck(s, C.topicSubscribe, {
      topic: "orders",
      partition: 0,
      limit: 2,
      start: { type: "earliest" },
    });

    for (let i = 0; i < 3; i++) h.cluster.produce("orders", 0, { value: String(i) });

    await waitFor(() => ended.length === 1);
    expect(messages.map((m) => m.message.offset)).toEqual(["0", "1"]);
    expect(ended[0]).toEqual({ subscriptionId: ack.subscriptionId, reason: "limit_reached", delivered: 2 });
    await waitFor(() => activeStreams() === 0);
  });

  it("rejects malformed payloads and unknown topics/clusters via acks", async () => {
    const s = await h.connect();
    const bad = await emitAck(s, C.topicSubscribe, { topic: "no spaces allowed" });

    expect(bad).toMatchObject({ ok: false, error: { code: "VALIDATION_ERROR" } });
    expect(await emitAck(s, C.topicSubscribe, "garbage")).toMatchObject({ ok: false });
    expect(await emitAck(s, C.topicSubscribe, { topic: "orders", cluster: "nope" })).toMatchObject({
      ok: false,
      error: { code: "CLUSTER_NOT_FOUND" },
    });
    const errors = collect(s, S.error);
    const missing = await emitAck(s, C.topicSubscribe, { topic: "ghost" });

    expect(missing.ok).toBe(true); // accepted, then the stream fails asynchronously
    await waitFor(() => errors.length === 1);
    expect(errors[0].error.code).toBe("TOPIC_NOT_FOUND");
    expect(errors[0].subscriptionId).toBe(missing.subscriptionId);
  });

  it("closes the Kafka consumer when the client disconnects", async () => {
    const s = await h.connect();

    await emitAck(s, C.topicSubscribe, { topic: "orders" });
    await waitFor(() => h.cluster.consumers.size === 1);
    s.close();
    await waitFor(() => h.cluster.consumers.size === 0 && activeStreams() === 0);
  });

  it("unsubscribe stops the consumer without dropping the connection", async () => {
    const s = await h.connect();
    const ended = collect(s, S.topicEnded);
    const { subscriptionId } = await emitAck(s, C.topicSubscribe, { topic: "orders" });

    await waitFor(() => h.cluster.consumers.size === 1);
    expect(await emitAck(s, C.topicUnsubscribe, { subscriptionId })).toEqual({ ok: true });
    await waitFor(() => h.cluster.consumers.size === 0);
    expect(s.connected).toBe(true);
    await waitFor(() => ended.length === 1);
    expect(ended[0].reason).toBe("unsubscribed");
  });

  it("supports multiple independent clients on the same topic", async () => {
    const [a, b] = [await h.connect(), await h.connect()];
    const ma = collect(a, S.topicMessage);
    const mb = collect(b, S.topicMessage);

    await emitAck(a, C.topicSubscribe, { topic: "orders" });
    await emitAck(b, C.topicSubscribe, { topic: "orders" });
    await waitFor(() => h.cluster.consumers.size === 2);
    await new Promise((r) => setTimeout(r, 30));
    h.cluster.produce("orders", 0, { value: "hello" });
    await waitFor(() => ma.length === 1 && mb.length === 1);
    a.close();
    await waitFor(() => h.cluster.consumers.size === 1);
    h.cluster.produce("orders", 0, { value: "again" });
    await waitFor(() => mb.length === 2);
    expect(ma).toHaveLength(1);
  });

  it("publishes consumer.lag and cluster.status snapshots", async () => {
    h.cluster.produce("orders", 0, { value: "x" });
    h.cluster.produce("orders", 0, { value: "y" });
    h.cluster.addGroup("g");
    h.cluster.commit("g", "orders", 0, 1);
    const s = await h.connect();
    const lag = collect(s, S.consumerLag);
    const status = collect(s, S.clusterStatus);
    const l = await emitAck(s, C.lagSubscribe, { groupId: "g", intervalMs: 1000 });
    const c = await emitAck(s, C.clusterSubscribe, { intervalMs: 1000 });

    await waitFor(() => lag.length >= 1 && status.length >= 1);
    expect(lag[0]).toMatchObject({
      subscriptionId: l.subscriptionId,
      clusterId: "default",
      lag: { groupId: "g", totalLag: 1 },
    });
    expect(status[0]).toMatchObject({ subscriptionId: c.subscriptionId, status: { state: "connected" } });
    await emitAck(s, C.lagUnsubscribe, { subscriptionId: l.subscriptionId });
    await emitAck(s, C.clusterUnsubscribe, { subscriptionId: c.subscriptionId });
  });

  it("reports polling errors (e.g. missing group) as nexus.error and keeps the socket open", async () => {
    const s = await h.connect();
    const errors = collect(s, S.error);

    await emitAck(s, C.lagSubscribe, { groupId: "ghost", intervalMs: 1000 });
    await waitFor(() => errors.length >= 1);
    expect(errors[0].error.code).toBe("GROUP_NOT_FOUND");
    expect(s.connected).toBe(true);
  });
});

describe("ClusterGateway limits and auth", () => {
  it("enforces the per-client subscription cap", async () => {
    h = await startDaemon({ NEXUS_MAX_STREAMS_PER_CLIENT: "2" }, (c) => c.addTopic("t"));
    const s = await h.connect();

    expect((await emitAck(s, C.topicSubscribe, { topic: "t" })).ok).toBe(true);
    expect((await emitAck(s, C.topicSubscribe, { topic: "t" })).ok).toBe(true);
    expect(await emitAck(s, C.topicSubscribe, { topic: "t" })).toMatchObject({
      ok: false,
      error: { code: "RATE_LIMITED" },
    });
  });

  it("rejects unauthenticated sockets when a token is configured", async () => {
    h = await startDaemon({ NEXUS_API_TOKEN: "a-sufficiently-long-token" }, (c) => c.addTopic("t"));
    await expect(h.connect()).rejects.toThrow(/UNAUTHORIZED/);
    await expect(h.connect({ token: "wrong-wrong-wrong-wrong" })).rejects.toThrow();
    const ok = await h.connect({ token: "a-sufficiently-long-token" });

    expect(ok.connected).toBe(true);
  });

  it("closes every consumer on application shutdown", async () => {
    h = await startDaemon({}, (c) => c.addTopic("t"));
    const s = await h.connect();

    await emitAck(s, C.topicSubscribe, { topic: "t" });
    await waitFor(() => h.cluster.consumers.size === 1);
    await h.app.close();
    expect(h.cluster.consumers.size).toBe(0);
  });
});
