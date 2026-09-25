import type { HostToWebview, WebviewToHost } from "@kafka-nexus/shared-dto";
import { WsState } from "@kafka-nexus/shared-dto";
import type { SocketLike } from "../realtime/realtime-client";

export interface VsCodeApi {
  postMessage(message: WebviewToHost): void;
}

type Listener = (...args: any[]) => void; // eslint-disable-line @typescript-eslint/no-explicit-any -- mirrors socket.io's variadic listeners

/** Fixed timeout so a wedged host can't leave a request pending forever. */
const HTTP_TIMEOUT_MS = 30_000;

class BridgeSocket implements SocketLike {
  connected = false;
  private handlers = new Map<string, Listener[]>();
  private ioHandlers = new Map<string, Listener[]>();
  private acks = new Map<number, Listener>();

  constructor(
    private readonly post: (m: WebviewToHost) => void,
    private readonly nextId: () => number,
  ) {}

  readonly io = {
    on: (event: string, cb: Listener) =>
      void this.ioHandlers.set(event, [...(this.ioHandlers.get(event) ?? []), cb]),
  };

  on(event: string, cb: Listener) {
    this.handlers.set(event, [...(this.handlers.get(event) ?? []), cb]);

    return this;
  }

  emit(event: string, payload?: unknown, ack?: Listener) {
    const id = this.nextId();

    if (typeof ack === "function") this.acks.set(id, ack);

    this.post({ type: "ws.emit", id, event, payload });

    return this;
  }

  connect() {
    this.post({ type: "ws.connect" });

    return this;
  }

  disconnect() {
    this.post({ type: "ws.disconnect" });

    if (this.connected) {
      this.connected = false;
      this.trigger("disconnect", "io client disconnect");
    }

    return this;
  }

  private trigger(event: string, ...args: unknown[]) {
    for (const h of this.handlers.get(event) ?? []) h(...args);
  }

  handle(msg: HostToWebview): void {
    switch (msg.type) {
      case "ws.event":
        this.trigger(msg.event, msg.payload);

        return;
      case "ws.ack": {
        const cb = this.acks.get(msg.id);

        this.acks.delete(msg.id);
        cb?.(msg.response);

        return;
      }

      case "ws.state":
        if (msg.state === WsState.connect) {
          this.connected = true;
          this.trigger("connect");
        } else if (msg.state === WsState.disconnect) {
          this.connected = false;
          this.acks.clear(); // acks for a dead connection never arrive
          this.trigger("disconnect", msg.reason ?? "transport close");
        } else {
          this.trigger("connect_error", new Error(msg.message ?? "connect_error"));
        }

        return;
      default:
        return;
    }
  }
}

/**
 * The webview's replacement for `fetch` and the Socket.IO client: every call is relayed through the
 * extension host (which owns the daemon connection and the API token). The dashboard code above this
 * layer is identical in the browser and in VS Code.
 */
export function createBridge(api: VsCodeApi, win: Window = window) {
  let id = 0;
  const nextId = () => ++id;

  const pendingHttp = new Map<
    number,
    { resolve: (r: Response) => void; reject: (e: unknown) => void; timer: ReturnType<typeof setTimeout> }
  >();

  const tokenListeners = new Set<() => void>();
  const socket = new BridgeSocket((m) => api.postMessage(m), nextId);

  win.addEventListener("message", (event: MessageEvent<HostToWebview>) => {
    const msg = event.data;

    if (!msg || typeof msg !== "object" || typeof msg.type !== "string") return;

    if (msg.type === "http.result") {
      const p = pendingHttp.get(msg.id);

      if (!p) return;

      pendingHttp.delete(msg.id);
      clearTimeout(p.timer);
      const hasBody = msg.status !== 204 && msg.status !== 205 && msg.status !== 304;

      p.resolve(
        new Response(hasBody ? JSON.stringify(msg.body ?? null) : null, {
          status: msg.status,
          headers: { "content-type": "application/json" },
        }),
      );
    } else if (msg.type === "token.changed") {
      tokenListeners.forEach((l) => l());
    } else {
      socket.handle(msg);
    }
  });

  const bridgedFetch = (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
    const url = new URL(
      typeof input === "string" ? input : input instanceof URL ? input.href : input.url,
      "http://bridge.invalid",
    );

    const method = (init?.method ?? "GET").toUpperCase() as "GET" | "POST" | "PATCH" | "DELETE";
    let body: unknown;

    if (typeof init?.body === "string" && init.body.length > 0) {
      try {
        body = JSON.parse(init.body);
      } catch {
        return Promise.reject(new TypeError("Only JSON request bodies are supported"));
      }
    }

    return new Promise<Response>((resolve, reject) => {
      const requestId = nextId();

      const timer = setTimeout(() => {
        pendingHttp.delete(requestId);
        reject(new TypeError("Request timed out"));
      }, HTTP_TIMEOUT_MS);

      pendingHttp.set(requestId, { resolve, reject, timer });
      api.postMessage({ type: "http", id: requestId, method, path: `${url.pathname}${url.search}`, body });
    });
  };

  return {
    fetch: bridgedFetch as typeof fetch,
    socket,
    /** Ask the host to run one of its allow-listed commands (e.g. prompt for the API token). */
    command: (command: "setApiToken") => api.postMessage({ type: "command", command }),
    ready: () => api.postMessage({ type: "ready" }),
    onTokenChanged: (cb: () => void) => {
      tokenListeners.add(cb);

      return () => tokenListeners.delete(cb);
    },
  };
}

export type Bridge = ReturnType<typeof createBridge>;
