import type { Socket } from "socket.io-client";
import { describe, expect, it, vi } from "vitest";
import { RELAYED_SERVER_EVENTS, WS_CLIENT_EVENTS, type HostToWebview } from "@kafka-nexus/shared-dto";
import { parseDaemonUrl } from "../src/daemon-url";
import { WebviewBridge } from "../src/webview-bridge";
import { renderWebviewHtml } from "../src/webview-html";

class FakeSocket {
  connected = false;
  disconnected = true;
  handlers = new Map<string, Array<(...a: any[]) => void>>();
  emitted: Array<{ event: string; payload: unknown; cb: (err: Error | null, res?: unknown) => void }> = [];
  authFn?: (cb: (d: object) => void) => void;
  on(e: string, cb: (...a: any[]) => void) {
    this.handlers.set(e, [...(this.handlers.get(e) ?? []), cb]);

    return this;
  }
  fire(e: string, ...a: unknown[]) {
    for (const h of this.handlers.get(e) ?? []) h(...a);
  }
  timeout() {
    return {
      emit: (event: string, payload: unknown, cb: (err: Error | null, res?: unknown) => void) =>
        void this.emitted.push({ event, payload, cb }),
    };
  }
  connect = vi.fn(() => {
    this.connected = true;
    this.disconnected = false;
  });
  disconnect = vi.fn(() => {
    this.connected = false;
    this.disconnected = true;
  });
  serverConnects() {
    this.connected = true;
    this.disconnected = false;
    this.fire("connect");
  }
}

const TOKEN = "super-secret-token-value";

function setup(opts: { token?: string; fetchImpl?: typeof fetch; runCommand?: () => Promise<void> } = {}) {
  const posted: HostToWebview[] = [];
  const sockets: Array<{ url: string; opts: Record<string, any>; socket: FakeSocket }> = [];
  let token = "token" in opts ? opts.token : TOKEN;

  const bridge = new WebviewBridge({
    baseUrl: "http://daemon.local:4000/ignored",
    getToken: () => token,
    post: (m) => posted.push(m),
    runCommand: opts.runCommand ?? (async () => undefined),
    fetchImpl: opts.fetchImpl,
    socketFactory: (url, o) => {
      const socket = new FakeSocket();

      socket.authFn = o.auth as never;
      sockets.push({ url, opts: o, socket });

      return socket as unknown as Socket;
    },
  });

  return { bridge, posted, sockets, setToken: (t: string | undefined) => (token = t) };
}

const jsonResponse = (status: number, body: unknown) => new Response(JSON.stringify(body), { status });

describe("WebviewBridge: protocol hygiene", () => {
  it("ignores anything outside the protocol without touching the network", async () => {
    const fetchImpl = vi.fn();
    const { bridge, posted, sockets } = setup({ fetchImpl: fetchImpl as never });

    for (const bad of [
      null,
      "x",
      { type: "http", id: 1, method: "GET", path: "https://evil.example/api/x" },
      { type: "http", id: 1, method: "GET", path: "/etc/passwd" },
      { type: "http", id: 1, method: "GET", path: "/api/../secret" },
      { type: "http", id: 1, method: "PUT", path: "/api/topics" },
      { type: "ws.emit", id: 1, event: "admin.shutdown", payload: {} },
      { type: "command", command: "workbench.action.terminal.new" },
      { type: "eval", code: "1" },
    ]) {
      await bridge.handleMessage(bad);
    }

    expect(fetchImpl).not.toHaveBeenCalled();
    expect(sockets).toHaveLength(0);
    expect(posted).toHaveLength(0);
  });
});

describe("WebviewBridge: HTTP", () => {
  it("calls only the configured daemon origin, adds the token, and returns status + JSON", async () => {
    const fetchImpl = vi.fn(async () => jsonResponse(200, { data: [1] }));
    const { bridge, posted } = setup({ fetchImpl: fetchImpl as never });

    await bridge.handleMessage({
      type: "http",
      id: 7,
      method: "PATCH",
      path: "/api/topics/t/configs?cluster=prod",
      body: { configs: { a: "1" } },
    });
    const [url, init] = fetchImpl.mock.calls[0] as unknown as [string, RequestInit];

    expect(url).toBe("http://daemon.local:4000/api/topics/t/configs?cluster=prod");
    expect(init).toMatchObject({ method: "PATCH", redirect: "manual", body: '{"configs":{"a":"1"}}' });
    expect((init.headers as Record<string, string>).authorization).toBe(`Bearer ${TOKEN}`);
    expect(posted).toEqual([{ type: "http.result", id: 7, status: 200, body: { data: [1] } }]);
  });

  it("passes daemon error envelopes through and never leaks the token to the webview", async () => {
    const { bridge, posted } = setup({
      fetchImpl: (async () =>
        jsonResponse(403, { error: { code: "FORBIDDEN", message: "no", retriable: false } })) as never,
    });

    await bridge.handleMessage({
      type: "http",
      id: 1,
      method: "POST",
      path: "/api/topics",
      body: { name: "x" },
    });
    expect(posted[0]).toMatchObject({ status: 403, body: { error: { code: "FORBIDDEN" } } });
    expect(JSON.stringify(posted)).not.toContain(TOKEN);
  });

  it("omits Authorization when no token is set (open daemon)", async () => {
    const fetchImpl = vi.fn(async () => jsonResponse(200, { data: 1 }));
    const { bridge } = setup({ token: undefined, fetchImpl: fetchImpl as never });

    await bridge.handleMessage({ type: "http", id: 1, method: "GET", path: "/api/health" });
    expect(
      ((fetchImpl.mock.calls[0] as unknown as [string, RequestInit])[1].headers as Record<string, string>)
        .authorization,
    ).toBeUndefined();
  });

  it("maps network failures, redirects, non-JSON bodies and oversized requests to safe results", async () => {
    let mode = "down";

    const fetchImpl = (async () => {
      if (mode === "down") throw new Error("connect ECONNREFUSED 10.0.0.5:4000");

      if (mode === "redirect")
        return new Response(null, { status: 302, headers: { location: "http://evil.example" } });

      return new Response("<html>bad gateway</html>", { status: 502 });
    }) as unknown as typeof fetch;

    const { bridge, posted } = setup({ fetchImpl });

    await bridge.handleMessage({ type: "http", id: 1, method: "GET", path: "/api/topics" });
    expect(posted[0]).toMatchObject({
      status: 503,
      body: { error: { code: "BROKER_UNAVAILABLE", retriable: true } },
    });
    expect(JSON.stringify(posted[0])).not.toContain("10.0.0.5"); // internal details stay in the host
    mode = "redirect";
    await bridge.handleMessage({ type: "http", id: 2, method: "GET", path: "/api/topics" });
    expect(posted[1]).toMatchObject({ status: 502 });
    mode = "html";
    await bridge.handleMessage({ type: "http", id: 3, method: "GET", path: "/api/topics" });
    expect(posted[2]).toMatchObject({ status: 502, body: { error: { code: "INTERNAL_ERROR" } } });
    await bridge.handleMessage({
      type: "http",
      id: 4,
      method: "POST",
      path: "/api/topics/t/messages",
      body: { value: "x".repeat(2 * 1024 * 1024) },
    });
    expect(posted[3]).toMatchObject({ status: 413 });
  });
});

describe("WebviewBridge: WebSocket relay", () => {
  it("connects once, authenticates with the current token, and relays state + allow-listed server events", async () => {
    const { bridge, posted, sockets, setToken } = setup();

    await bridge.handleMessage({ type: "ws.connect" });
    await bridge.handleMessage({ type: "ws.connect" });
    expect(sockets).toHaveLength(1);
    expect(sockets[0]!.url).toBe("http://daemon.local:4000/ws");
    const auth = await new Promise<object>((r) => sockets[0]!.socket.authFn!(r));

    expect(auth).toEqual({ token: TOKEN });
    setToken("rotated-token");
    expect(await new Promise<object>((r) => sockets[0]!.socket.authFn!(r))).toEqual({
      token: "rotated-token",
    });

    const s = sockets[0]!.socket;

    s.serverConnects();
    s.fire("topic.message", { subscriptionId: "a", message: {} });
    s.fire("disconnect", "transport close");
    expect(posted).toEqual([
      { type: "ws.state", state: "connect" },
      { type: "ws.event", event: "topic.message", payload: { subscriptionId: "a", message: {} } },
      { type: "ws.state", state: "disconnect", reason: "transport close" },
    ]);
    // only documented server events are subscribed; nothing else can be relayed
    expect(
      [...s.handlers.keys()].filter((k) => !["connect", "disconnect", "connect_error"].includes(k)).sort(),
    ).toEqual([...RELAYED_SERVER_EVENTS].sort());
  });

  it("relays client events with acks, fails fast when disconnected, and reports ack timeouts", async () => {
    const { bridge, posted, sockets } = setup();

    await bridge.handleMessage({
      type: "ws.emit",
      id: 1,
      event: WS_CLIENT_EVENTS.topicSubscribe,
      payload: { topic: "t" },
    });
    expect(posted[0]).toMatchObject({
      type: "ws.ack",
      id: 1,
      response: { ok: false, error: { code: "BROKER_UNAVAILABLE" } },
    });

    await bridge.handleMessage({ type: "ws.connect" });
    const s = sockets[0]!.socket;

    s.serverConnects();
    await bridge.handleMessage({
      type: "ws.emit",
      id: 2,
      event: WS_CLIENT_EVENTS.topicSubscribe,
      payload: { topic: "t" },
    });
    expect(s.emitted[0]).toMatchObject({ event: "topic.subscribe", payload: { topic: "t" } });
    s.emitted[0]!.cb(null, { ok: true, subscriptionId: "srv-1" });
    expect(posted.at(-1)).toEqual({ type: "ws.ack", id: 2, response: { ok: true, subscriptionId: "srv-1" } });

    await bridge.handleMessage({
      type: "ws.emit",
      id: 3,
      event: WS_CLIENT_EVENTS.clusterSubscribe,
      payload: {},
    });
    s.emitted[1]!.cb(new Error("operation has timed out"));
    expect(posted.at(-1)).toMatchObject({
      id: 3,
      response: { ok: false, error: { code: "BROKER_UNAVAILABLE" } },
    });

    await bridge.handleMessage({
      type: "ws.emit",
      id: 4,
      event: WS_CLIENT_EVENTS.topicSubscribe,
      payload: "not-an-object",
    });
    expect(posted.at(-1)).toMatchObject({
      id: 4,
      response: { ok: false, error: { code: "VALIDATION_ERROR" } },
    });
    expect(s.emitted).toHaveLength(2);
  });

  it("stops retrying when the daemon rejects the token, and only reports a generic error otherwise", async () => {
    const { bridge, posted, sockets } = setup();

    await bridge.handleMessage({ type: "ws.connect" });
    const s = sockets[0]!.socket;

    s.fire("connect_error", new Error("xhr poll error 10.0.0.5"));
    expect(posted.at(-1)).toEqual({
      type: "ws.state",
      state: "connect_error",
      message: "Cannot reach daemon",
    });
    expect(s.disconnect).not.toHaveBeenCalled();
    s.fire("connect_error", new Error("UNAUTHORIZED"));
    expect(posted.at(-1)).toEqual({ type: "ws.state", state: "connect_error", message: "UNAUTHORIZED" });
    expect(s.disconnect).toHaveBeenCalled();
  });

  it("ws.disconnect closes the socket; a later ws.connect reconnects the same one", async () => {
    const { bridge, sockets } = setup();

    await bridge.handleMessage({ type: "ws.connect" });
    const s = sockets[0]!.socket;

    await bridge.handleMessage({ type: "ws.disconnect" });
    expect(s.disconnect).toHaveBeenCalled();
    await bridge.handleMessage({ type: "ws.connect" });
    expect(sockets).toHaveLength(1);
    expect(s.connect).toHaveBeenCalled();
  });
});

describe("WebviewBridge: commands and lifecycle", () => {
  it("setApiToken runs the command, reconnects with the new token and tells the webview", async () => {
    const runCommand = vi.fn(async () => undefined);
    const { bridge, posted, sockets } = setup({ runCommand });

    await bridge.handleMessage({ type: "ws.connect" });
    await bridge.handleMessage({ type: "command", command: "setApiToken" });
    expect(runCommand).toHaveBeenCalledWith("setApiToken");
    expect(sockets[0]!.socket.disconnect).toHaveBeenCalled();
    expect(sockets[0]!.socket.connect).toHaveBeenCalled();
    expect(posted.at(-1)).toEqual({ type: "token.changed" });
  });

  it("dispose closes the socket (stopping every tail on the daemon) and silences the bridge", async () => {
    const fetchImpl = vi.fn(async () => jsonResponse(200, {}));
    const { bridge, posted, sockets } = setup({ fetchImpl: fetchImpl as never });

    await bridge.handleMessage({ type: "ws.connect" });
    const s = sockets[0]!.socket;

    bridge.dispose();
    expect(s.disconnect).toHaveBeenCalled();
    s.fire("topic.message", {});
    await bridge.handleMessage({ type: "http", id: 1, method: "GET", path: "/api/topics" });
    expect(fetchImpl).not.toHaveBeenCalled();
    expect(posted).toHaveLength(0);
  });

  it("a disposal during an in-flight request drops the reply", async () => {
    let release!: () => void;

    const fetchImpl = vi.fn(
      () => new Promise<Response>((r) => (release = () => r(jsonResponse(200, { data: 1 })))),
    );

    const { bridge, posted } = setup({ fetchImpl: fetchImpl as never });
    const pending = bridge.handleMessage({ type: "http", id: 1, method: "GET", path: "/api/health" });

    bridge.dispose();
    release();
    await pending;
    expect(posted).toHaveLength(0);
  });
});

describe("daemon URL and webview HTML", () => {
  it("validates the configured daemon URL", () => {
    expect(parseDaemonUrl("https://nexus.example.com:8443/x")).toBe("https://nexus.example.com:8443");
    expect(() => parseDaemonUrl("ftp://x")).toThrow(/http or https/);
    expect(() => parseDaemonUrl("http://user:pw@x")).toThrow(/credentials/);
    expect(() => parseDaemonUrl("nope")).toThrow(/Invalid/);
    expect(
      () =>
        new WebviewBridge({
          baseUrl: "javascript:alert(1)",
          getToken: () => undefined,
          post: () => {},
          runCommand: async () => {},
        }),
    ).toThrow();
  });
  it("emits a locked-down CSP with a nonce, no network, and no unsafe directives", () => {
    const html = renderWebviewHtml({
      nonce: "abc123",
      cspSource: "vscode-resource:",
      scriptUri: "s.js",
      styleUri: "s.css",
    });

    expect(html).toContain("script-src 'nonce-abc123'");
    expect(html).toContain("default-src 'none'");
    expect(html).not.toMatch(/unsafe-inline|unsafe-eval|connect-src|https?:\/\//);
    expect(html).toContain('<script nonce="abc123" src="s.js">');
    expect(html).toContain('<div id="root">');
  });
});
