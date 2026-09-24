import { describe, expect, it, vi } from "vitest";
import type { KafkaMessagePayload } from "@kafka-nexus/shared-dto";
import {
  DaemonClient,
  DaemonError,
  parseDaemonUrl,
  type DaemonApi,
  type TailHandlers,
} from "../src/daemon-client";
import { DashboardController } from "../src/dashboard-controller";
import type { HostToWebview } from "../src/protocol";
import { renderWebviewHtml } from "../src/webview-html";
import { appendBounded, previewData } from "../src/webview/view-model";

class FakeDaemon implements DaemonApi {
  handlers: TailHandlers[] = [];
  stops = vi.fn();
  connectionCb?: (s: any, m?: string) => void;
  disposed = false;
  request = vi.fn(async (_req: unknown): Promise<unknown> => ["topic-a"]);
  startTail = vi.fn((_p: unknown, h: TailHandlers) => {
    this.handlers.push(h);
    return this.stops;
  });
  onConnectionState(cb: (s: any, m?: string) => void) {
    this.connectionCb = cb;
    return () => undefined;
  }
  connect = vi.fn();
  dispose() {
    this.disposed = true;
  }
}

const msg = {
  clusterId: "c",
  topic: "t",
  partition: 0,
  offset: "1",
  timestamp: "x",
  timestampMs: 0,
  key: null,
  value: null,
  headers: [],
  valueFormat: "empty",
} as KafkaMessagePayload;

function setup(maxTails?: number) {
  const daemon = new FakeDaemon();
  const out: HostToWebview[] = [];
  const controller = new DashboardController(daemon, (m) => out.push(m), maxTails);
  return { daemon, out, controller };
}

describe("DashboardController", () => {
  it("proxies allow-listed requests and returns structured errors", async () => {
    const { daemon, out, controller } = setup();
    await controller.handleMessage({ type: "request", id: 1, request: { method: "topics" } });
    expect(out.at(-1)).toEqual({ type: "response", id: 1, ok: true, data: ["topic-a"] });
    daemon.request.mockRejectedValueOnce(
      new DaemonError({ code: "AUTHORIZATION_FAILED", message: "denied", retriable: false }),
    );
    await controller.handleMessage({ type: "request", id: 2, request: { method: "topics" } });
    expect(out.at(-1)).toMatchObject({
      type: "response",
      id: 2,
      ok: false,
      error: { code: "AUTHORIZATION_FAILED" },
    });
    daemon.request.mockRejectedValueOnce(new Error("secret internal detail /home/user/x"));
    await controller.handleMessage({ type: "request", id: 3, request: { method: "topics" } });
    expect(JSON.stringify(out.at(-1))).not.toContain("secret internal detail");
  });

  it("ignores malformed or non-allow-listed webview messages", async () => {
    const { daemon, out, controller } = setup();
    for (const bad of [
      null,
      "x",
      { type: "request", id: 1, request: { method: "updateTopicConfigs" } },
      { type: "request", id: 1, request: { method: "topic", name: "../../etc" } },
      { type: "tail.start", id: "a", params: { topic: "bad topic" } },
      { type: "eval", code: "1" },
    ]) {
      await controller.handleMessage(bad);
    }
    expect(daemon.request).not.toHaveBeenCalled();
    expect(daemon.startTail).not.toHaveBeenCalled();
    expect(out).toHaveLength(0);
  });

  it("relays tail messages, stops tails on request, and enforces the concurrent tail cap", async () => {
    const { daemon, out, controller } = setup(1);
    await controller.handleMessage({ type: "tail.start", id: "a", params: { topic: "orders" } });
    daemon.handlers[0]!.onMessage(msg);
    expect(out.at(-1)).toEqual({ type: "tail.message", id: "a", message: msg });
    await controller.handleMessage({ type: "tail.start", id: "b", params: { topic: "orders" } });
    expect(out.at(-1)).toMatchObject({ type: "tail.error", id: "b", error: { code: "RATE_LIMITED" } });
    await controller.handleMessage({ type: "tail.stop", id: "a" });
    expect(daemon.stops).toHaveBeenCalledTimes(1);
  });

  it("forwards connection state and cleans up everything on dispose", async () => {
    const { daemon, out, controller } = setup();
    daemon.connectionCb!("connected");
    expect(out.at(-1)).toEqual({ type: "connection", state: "connected", message: undefined });
    await controller.handleMessage({ type: "tail.start", id: "a", params: { topic: "orders" } });
    controller.dispose();
    expect(daemon.stops).toHaveBeenCalled(); // no consumer outlives the panel
    expect(daemon.disposed).toBe(true);
    const n = out.length;
    daemon.handlers[0]!.onMessage(msg);
    expect(out).toHaveLength(n); // nothing posted after dispose
  });
});

describe("DaemonClient", () => {
  const ok = (data: unknown) => new Response(JSON.stringify({ data }), { status: 200 });
  it("builds safe URLs, sends the token, and unwraps data", async () => {
    const fetchImpl = vi.fn(async () => ok([1]));
    const c = new DaemonClient({
      baseUrl: "http://127.0.0.1:4000/ignored/path",
      getToken: () => "tkn",
      fetchImpl: fetchImpl as never,
    });
    expect(await c.request({ method: "topicConfigs", name: "orders", cluster: "prod" })).toEqual([1]);
    const [url, init] = fetchImpl.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toBe("http://127.0.0.1:4000/api/topics/orders/configs?cluster=prod");
    expect((init.headers as Record<string, string>).authorization).toBe("Bearer tkn");
  });
  it("maps daemon error envelopes and network failures", async () => {
    const denied = new DaemonClient({
      baseUrl: "http://h:1",
      getToken: () => undefined,
      fetchImpl: (async () =>
        new Response(JSON.stringify({ error: { code: "UNAUTHORIZED", message: "no", retriable: false } }), {
          status: 401,
        })) as never,
    });
    await expect(denied.request({ method: "health" })).rejects.toMatchObject({
      body: { code: "UNAUTHORIZED" },
    });
    const down = new DaemonClient({
      baseUrl: "http://h:1",
      getToken: () => undefined,
      fetchImpl: (async () => {
        throw new Error("ECONNREFUSED");
      }) as never,
    });
    await expect(down.request({ method: "health" })).rejects.toMatchObject({
      body: { code: "BROKER_UNAVAILABLE", retriable: true },
    });
  });
  it("validates the configured daemon URL", () => {
    expect(parseDaemonUrl("https://nexus.example.com:8443/x")).toBe("https://nexus.example.com:8443");
    expect(() => parseDaemonUrl("ftp://x")).toThrow(/http or https/);
    expect(() => parseDaemonUrl("http://user:pw@x")).toThrow(/credentials/);
    expect(() => parseDaemonUrl("nope")).toThrow(/Invalid/);
  });
  it("refuses to start a tail while disconnected", () => {
    const c = new DaemonClient({ baseUrl: "http://h:1", getToken: () => undefined });
    const onError = vi.fn();
    c.startTail({ topic: "t", start: { type: "latest" } }, { onMessage: vi.fn(), onEnded: vi.fn(), onError });
    expect(onError).toHaveBeenCalledWith(expect.objectContaining({ code: "BROKER_UNAVAILABLE" }));
  });
});

describe("webview", () => {
  it("emits a locked-down CSP with a nonce and no unsafe directives", () => {
    const html = renderWebviewHtml({
      nonce: "abc123",
      cspSource: "vscode-resource:",
      scriptUri: "s.js",
      styleUri: "s.css",
    });
    expect(html).toContain("script-src 'nonce-abc123'");
    expect(html).toContain("default-src 'none'");
    expect(html).not.toMatch(/unsafe-inline|unsafe-eval|connect-src/);
    expect(html).toContain('<script nonce="abc123" src="s.js">');
  });
  it("bounds the message list and previews payloads safely", () => {
    let state = { items: [] as number[], evicted: 0 };
    for (let i = 0; i < 25; i++) state = appendBounded(state.items, i, 10, state.evicted);
    expect(state.items).toHaveLength(10);
    expect(state.evicted).toBe(15);
    expect(state.items[0]).toBe(15);
    expect(previewData({ encoding: "base64", data: "AAA=", sizeBytes: 2, truncated: false })).toBe(
      "<binary 2 B>",
    );
    expect(previewData({ encoding: "utf8", data: "a\n  b", sizeBytes: 5, truncated: false })).toBe("a b");
    expect(previewData(null)).toBe("∅");
  });
});
