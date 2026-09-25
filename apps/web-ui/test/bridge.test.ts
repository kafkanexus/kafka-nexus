import { afterEach, describe, expect, it, vi } from "vitest";
import type { HostToWebview, WebviewToHost } from "@kafka-nexus/shared-dto";
import { ApiClient, ApiError } from "../src/lib/api";
import { createBridge } from "../src/embed/bridge";
import { RealtimeClient } from "../src/realtime/realtime-client";
import { sampleMessage } from "./fake-socket";

function setup() {
  const sent: WebviewToHost[] = [];
  const win = new EventTarget() as unknown as Window;
  const bridge = createBridge({ postMessage: (m) => sent.push(m) }, win);

  const fromHost = (m: HostToWebview) =>
    (win as unknown as EventTarget).dispatchEvent(Object.assign(new Event("message"), { data: m }));

  return { sent, bridge, fromHost };
}

afterEach(() => vi.useRealTimers());

describe("webview bridge: HTTP", () => {
  it("relays fetch calls to the host and rebuilds the Response", async () => {
    const { sent, bridge, fromHost } = setup();
    const api = new ApiClient({ fetchImpl: bridge.fetch });
    const p = api.topics("prod");

    expect(sent[0]).toMatchObject({ type: "http", method: "GET", path: "/api/topics?cluster=prod" });
    fromHost({ type: "http.result", id: (sent[0] as { id: number }).id, status: 200, body: { data: [] } });
    expect(await p).toEqual([]);
  });

  it("sends JSON bodies as objects and maps error envelopes to ApiError", async () => {
    const { sent, bridge, fromHost } = setup();
    const api = new ApiClient({ fetchImpl: bridge.fetch });
    const p = api.updateTopicConfigs("t", { configs: { "retention.ms": "1000000" }, dryRun: true });

    expect(sent[0]).toMatchObject({
      method: "PATCH",
      path: "/api/topics/t/configs",
      body: { configs: { "retention.ms": "1000000" }, dryRun: true },
    });
    fromHost({
      type: "http.result",
      id: (sent[0] as { id: number }).id,
      status: 409,
      body: {
        error: { code: "DESTRUCTIVE_CHANGE_REQUIRES_CONFIRMATION", message: "confirm", retriable: false },
      },
    });
    await expect(p).rejects.toMatchObject({
      status: 409,
      body: { code: "DESTRUCTIVE_CHANGE_REQUIRES_CONFIRMATION" },
    });
    await expect(p).rejects.toBeInstanceOf(ApiError);
  });

  it("correlates concurrent requests by id and times out silent hosts", async () => {
    vi.useFakeTimers();
    const { sent, bridge, fromHost } = setup();
    const a = bridge.fetch("/api/health");
    const b = bridge.fetch("/api/clusters");
    const [ida, idb] = sent.map((m) => (m as { id: number }).id);

    fromHost({ type: "http.result", id: idb!, status: 200, body: { data: "B" } });
    fromHost({ type: "http.result", id: ida!, status: 200, body: { data: "A" } });
    expect(await (await a).json()).toEqual({ data: "A" });
    expect(await (await b).json()).toEqual({ data: "B" });
    const stuck = bridge.fetch("/api/topics");
    const assertion = expect(stuck).rejects.toThrow(/timed out/);

    await vi.advanceTimersByTimeAsync(31_000);
    await assertion;
  });

  it("ignores malformed and unsolicited host messages", () => {
    const { bridge, fromHost } = setup();

    expect(() => {
      fromHost(null as never);
      fromHost({ type: 5 } as never);
      fromHost({ type: "http.result", id: 999, status: 200, body: {} });
      fromHost({ type: "ws.ack", id: 999, response: {} });
    }).not.toThrow();
    expect(bridge.socket.connected).toBe(false);
  });
});

describe("webview bridge: realtime over postMessage", () => {
  it("drives the real RealtimeClient: connect, subscribe (acked), stream, reconnect, unsubscribe", () => {
    const { sent, bridge, fromHost } = setup();
    const client = new RealtimeClient({ socketFactory: () => bridge.socket });

    client.connect();
    expect(sent.at(-1)).toEqual({ type: "ws.connect" });

    const onMessage = vi.fn();
    const stop = client.subscribeTopic({ topic: "orders" }, { onMessage });

    expect(sent.filter((m) => m.type === "ws.emit")).toHaveLength(0); // waits for the connection

    fromHost({ type: "ws.state", state: "connect" });
    expect(client.getState().status).toBe("connected");
    const subscribe = sent.find((m) => m.type === "ws.emit") as Extract<WebviewToHost, { type: "ws.emit" }>;

    expect(subscribe).toMatchObject({ event: "topic.subscribe", payload: { topic: "orders" } });
    fromHost({ type: "ws.ack", id: subscribe.id, response: { ok: true, subscriptionId: "srv-1" } });

    fromHost({
      type: "ws.event",
      event: "topic.message",
      payload: { subscriptionId: "srv-1", message: sampleMessage(1) },
    });
    expect(onMessage).toHaveBeenCalledTimes(1);

    fromHost({ type: "ws.state", state: "disconnect", reason: "transport close" });
    expect(client.getState().status).toBe("reconnecting");
    fromHost({ type: "ws.state", state: "connect" });
    expect(sent.filter((m) => m.type === "ws.emit" && m.event === "topic.subscribe")).toHaveLength(2); // resubscribed

    stop();
    expect(sent.some((m) => m.type === "ws.emit" && m.event === "topic.unsubscribe")).toBe(false); // new subscription was never acked
  });

  it("reports connection errors and unauthorized rejections", () => {
    const { bridge, fromHost } = setup();
    const client = new RealtimeClient({ socketFactory: () => bridge.socket });

    client.connect();
    fromHost({ type: "ws.state", state: "connect_error", message: "UNAUTHORIZED" });
    expect(client.getState()).toMatchObject({
      status: "disconnected",
      error: expect.stringMatching(/Unauthorized/),
    });
  });

  it("token.changed notifies subscribers; commands are relayed", () => {
    const { sent, bridge, fromHost } = setup();
    const cb = vi.fn();
    const off = bridge.onTokenChanged(cb);

    fromHost({ type: "token.changed" });
    expect(cb).toHaveBeenCalledTimes(1);
    off();
    fromHost({ type: "token.changed" });
    expect(cb).toHaveBeenCalledTimes(1);
    bridge.command("setApiToken");
    expect(sent.at(-1)).toEqual({ type: "command", command: "setApiToken" });
  });
});
