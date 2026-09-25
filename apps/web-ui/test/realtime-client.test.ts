import { describe, expect, it, vi } from "vitest";
import { RealtimeClient } from "../src/realtime/realtime-client";
import { FakeSocket, sampleMessage } from "./fake-socket";

function setup() {
  const socket = new FakeSocket();
  const client = new RealtimeClient({ url: "http://x", socketFactory: () => socket });

  return { socket, client };
}

describe("RealtimeClient", () => {
  it("tracks connection state through connect / drop / reconnect", () => {
    const { socket, client } = setup();
    const states: string[] = [];

    client.subscribeState(() => states.push(client.getState().status));
    expect(client.getState().status).toBe("connecting");
    client.connect();
    socket.serverConnects();
    socket.serverDrops();
    socket.serverConnects();
    expect(states).toEqual(["connecting", "connected", "reconnecting", "connected"]);
    expect(client.getState().connectionEpoch).toBe(2);
  });

  it("subscribes on connect and routes validated topic messages to the right handler", () => {
    const { socket, client } = setup();
    const a = vi.fn();
    const b = vi.fn();

    client.connect();
    client.subscribeTopic({ topic: "orders" }, { onMessage: a });
    client.subscribeTopic({ topic: "payments" }, { onMessage: b });
    expect(socket.emitted).toHaveLength(0); // not connected yet: queued
    socket.serverConnects();
    expect(socket.emitted.map((e) => e.event)).toEqual(["topic.subscribe", "topic.subscribe"]);
    socket.trigger("topic.message", { subscriptionId: "srv-1", message: sampleMessage(1) });
    socket.trigger("topic.message", { subscriptionId: "srv-2", message: sampleMessage(2, "payments") });
    expect(a).toHaveBeenCalledTimes(1);
    expect(a.mock.calls[0]![0].offset).toBe("1");
    expect(b.mock.calls[0]![0].topic).toBe("payments");
  });

  it("drops malformed and unknown-subscription events without throwing", () => {
    const { socket, client } = setup();
    const h = vi.fn();

    client.connect();
    socket.serverConnects();
    client.subscribeTopic({ topic: "orders" }, { onMessage: h });
    expect(() => {
      socket.trigger("topic.message", { subscriptionId: "srv-1", message: { nope: true } });
      socket.trigger("topic.message", "garbage");
      socket.trigger("topic.message", { subscriptionId: "other", message: sampleMessage(1) });
    }).not.toThrow();
    expect(h).not.toHaveBeenCalled();
  });

  it("re-subscribes after reconnect from the live edge and flags the resume", () => {
    const { socket, client } = setup();
    const onSubscribed = vi.fn();

    client.connect();
    socket.serverConnects();
    client.subscribeTopic(
      { topic: "orders", start: { type: "earliest" } },
      { onMessage: () => {}, onSubscribed },
    );
    expect(onSubscribed).toHaveBeenLastCalledWith({ resumed: false });
    socket.serverDrops();
    socket.serverConnects();
    const subs = socket.emitted.filter((e) => e.event === "topic.subscribe");

    expect(subs).toHaveLength(2);
    expect(subs[1]!.payload.start).toEqual({ type: "latest" });
    expect(onSubscribed).toHaveBeenLastCalledWith({ resumed: true });
  });

  it("unsubscribe releases the server subscription and stops delivery", () => {
    const { socket, client } = setup();
    const h = vi.fn();

    client.connect();
    socket.serverConnects();
    const stop = client.subscribeTopic({ topic: "orders" }, { onMessage: h });

    stop();
    expect(socket.emitted.at(-1)).toMatchObject({
      event: "topic.unsubscribe",
      payload: { subscriptionId: "srv-1" },
    });
    socket.trigger("topic.message", { subscriptionId: "srv-1", message: sampleMessage(1) });
    expect(h).not.toHaveBeenCalled();
  });

  it("releases a subscription that was cancelled while its ack was in flight", () => {
    const { socket, client } = setup();

    socket.autoAck = false;
    client.connect();
    socket.serverConnects();
    let ack: ((r: unknown) => void) | undefined;
    const origEmit = socket.emit.bind(socket);

    socket.emit = (event: string, payload?: unknown, cb?: (...a: any[]) => void) => {
      if (event === "topic.subscribe") ack = cb;

      return origEmit(event, payload, cb);
    };

    const stop = client.subscribeTopic({ topic: "orders" }, { onMessage: () => {} });

    stop();
    ack!({ ok: true, subscriptionId: "late-1" });
    expect(socket.emitted.at(-1)).toMatchObject({
      event: "topic.unsubscribe",
      payload: { subscriptionId: "late-1" },
    });
  });

  it("delivers server errors and rejected subscribes to onError, and ended events to onEnded", () => {
    const { socket, client } = setup();
    const onError = vi.fn();
    const onEnded = vi.fn();

    client.connect();
    socket.serverConnects();
    client.subscribeTopic({ topic: "orders" }, { onMessage: () => {}, onError, onEnded });
    socket.trigger("nexus.error", {
      subscriptionId: "srv-1",
      error: { code: "TOPIC_NOT_FOUND", message: "nope", retriable: false },
    });
    expect(onError).toHaveBeenCalledWith(expect.objectContaining({ code: "TOPIC_NOT_FOUND" }));
    socket.trigger("topic.ended", { subscriptionId: "srv-1", reason: "limit_reached", delivered: 5 });
    expect(onEnded).toHaveBeenCalledWith({ subscriptionId: "srv-1", reason: "limit_reached", delivered: 5 });

    const rejected = vi.fn();

    socket.emit = (event: string, _p?: unknown, cb?: (...a: any[]) => void) => {
      cb?.({ ok: false, error: { code: "RATE_LIMITED", message: "too many", retriable: false } });

      return socket;
    };

    client.subscribeCluster({ cluster: "default" }, { onStatus: () => {}, onError: rejected });
    expect(rejected).toHaveBeenCalledWith(expect.objectContaining({ code: "RATE_LIMITED" }));
  });

  it("routes lag and cluster status snapshots", () => {
    const { socket, client } = setup();
    const onLag = vi.fn();
    const onStatus = vi.fn();

    client.connect();
    socket.serverConnects();
    client.subscribeLag({ groupId: "g" }, { onLag });
    client.subscribeCluster({}, { onStatus });
    socket.trigger("consumer.lag", {
      subscriptionId: "srv-1",
      clusterId: "default",
      lag: { groupId: "g", totalLag: 3, topics: [], partitions: [], checkedAt: "now" },
    });
    socket.trigger("cluster.status", {
      subscriptionId: "srv-2",
      status: {
        clusterId: "default",
        kafkaClusterId: null,
        state: "connected",
        brokers: [],
        controllerId: null,
        latencyMs: 4,
        checkedAt: "now",
        schemaRegistry: "not_configured",
      },
    });
    expect(onLag.mock.calls[0]![0].totalLag).toBe(3);
    expect(onStatus.mock.calls[0]![0].state).toBe("connected");
  });

  it("reconnect() re-authenticates while keeping subscriptions (token changed)", () => {
    const { socket, client } = setup();
    const connect = vi.spyOn(socket, "connect");

    client.connect();
    socket.serverConnects();
    client.subscribeCluster({}, { onStatus: () => {} });
    socket.serverError("UNAUTHORIZED"); // rejected: client stops retrying
    expect(client.getState().status).toBe("disconnected");
    client.reconnect();
    expect(connect).toHaveBeenCalledTimes(2);
    expect(client.getState().status).toBe("connecting");
    socket.serverConnects();
    expect(socket.emitted.filter((e) => e.event === "cluster.subscribe")).toHaveLength(2); // re-subscribed
  });

  it("stops retrying on UNAUTHORIZED but keeps retrying other connection errors", () => {
    const { socket, client } = setup();
    const disconnect = vi.spyOn(socket, "disconnect");

    client.connect();
    socket.serverError("xhr poll error");
    expect(client.getState()).toMatchObject({ status: "reconnecting", error: "Cannot reach daemon" });
    expect(disconnect).not.toHaveBeenCalled();
    socket.serverError("UNAUTHORIZED");
    expect(disconnect).toHaveBeenCalled();
    expect(client.getState().status).toBe("disconnected");
  });
});
