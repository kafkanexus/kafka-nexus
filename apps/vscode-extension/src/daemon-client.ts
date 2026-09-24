import { io, type Socket } from "socket.io-client";
import {
  ApiErrorResponseSchema,
  NexusErrorEventSchema,
  TopicEndedEventSchema,
  TopicMessageEventSchema,
  WS_CLIENT_EVENTS as C,
  WS_NAMESPACE,
  WS_SERVER_EVENTS as S,
  type ApiErrorBody,
  type KafkaMessagePayload,
  type TopicSubscribe,
  type WsAck,
} from "@kafka-nexus/shared-dto";
import type { ConnectionState, WebviewRequest } from "./protocol";

export class DaemonError extends Error {
  constructor(readonly body: ApiErrorBody) {
    super(body.message);
  }
}

export interface TailHandlers {
  onMessage(m: KafkaMessagePayload): void;
  onEnded(reason: string): void;
  onError(e: ApiErrorBody): void;
}

/** What the dashboard controller needs from the daemon; lets tests substitute a fake. */
export interface DaemonApi {
  request(req: WebviewRequest): Promise<unknown>;
  startTail(params: TopicSubscribe, handlers: TailHandlers): () => void;
  onConnectionState(cb: (state: ConnectionState, message?: string) => void): () => void;
  connect(): void;
  dispose(): void;
}

export interface DaemonClientOptions {
  baseUrl: string;
  getToken: () => string | undefined;
  fetchImpl?: typeof fetch;
  socketFactory?: (url: string, opts: Record<string, unknown>) => Socket;
}

/** Normalizes and validates the configured daemon URL (http/https only, no credentials, no path). */
export function parseDaemonUrl(raw: string): string {
  let u: URL;
  try {
    u = new URL(raw);
  } catch {
    throw new Error(`Invalid kafkaNexus.daemonUrl: "${raw}"`);
  }
  if (u.protocol !== "http:" && u.protocol !== "https:")
    throw new Error("kafkaNexus.daemonUrl must use http or https");
  if (u.username || u.password)
    throw new Error("kafkaNexus.daemonUrl must not contain credentials; use the API token command");
  return u.origin;
}

const PATHS: Record<WebviewRequest["method"], (r: never) => string> = {
  health: () => "/health",
  clusters: () => "/clusters",
  topics: () => "/topics",
  topic: (r: { name: string }) => `/topics/${encodeURIComponent(r.name)}`,
  topicConfigs: (r: { name: string }) => `/topics/${encodeURIComponent(r.name)}/configs`,
  consumerGroups: () => "/consumer-groups",
};

/** Extension-host side of the daemon connection: REST for snapshots, Socket.IO for live streams. */
export class DaemonClient implements DaemonApi {
  private readonly base: string;
  private socket?: Socket;
  private readonly listeners = new Set<(s: ConnectionState, m?: string) => void>();
  private readonly tails = new Map<string, TailHandlers>(); // serverSubscriptionId → handlers
  private readonly fetchImpl: typeof fetch;

  constructor(private readonly opts: DaemonClientOptions) {
    this.base = parseDaemonUrl(opts.baseUrl);
    this.fetchImpl = opts.fetchImpl ?? ((...a) => fetch(...a));
  }

  async request(req: WebviewRequest): Promise<unknown> {
    const query = "cluster" in req && req.cluster ? `?cluster=${encodeURIComponent(req.cluster)}` : "";
    const token = this.opts.getToken();
    let res: Response;
    try {
      res = await this.fetchImpl(`${this.base}/api${PATHS[req.method](req as never)}${query}`, {
        headers: { accept: "application/json", ...(token ? { authorization: `Bearer ${token}` } : {}) },
      });
    } catch {
      throw new DaemonError({
        code: "BROKER_UNAVAILABLE",
        message: `Cannot reach the Kafka Nexus daemon at ${this.base}`,
        retriable: true,
      });
    }
    const json: unknown = await res.json().catch(() => null);
    if (!res.ok) {
      const err = ApiErrorResponseSchema.safeParse(json);
      throw new DaemonError(
        err.success
          ? err.data.error
          : {
              code: "INTERNAL_ERROR",
              message: `Daemon responded ${res.status}`,
              retriable: res.status >= 500,
            },
      );
    }
    return (json as { data?: unknown } | null)?.data;
  }

  connect(): void {
    if (this.socket) return;
    this.emitState("connecting");
    const factory = this.opts.socketFactory ?? ((url, o) => io(url, o as never));
    const socket = factory(`${this.base}${WS_NAMESPACE}`, {
      transports: ["websocket"],
      reconnectionDelayMax: 10_000,
      auth: (cb: (d: object) => void) => cb({ token: this.opts.getToken() }),
    });
    this.socket = socket;
    socket.on("connect", () => this.emitState("connected"));
    socket.on("disconnect", () => {
      // Server-side streams die with the socket; tell every tail so the UI doesn't wait forever.
      for (const h of this.tails.values()) h.onEnded("connection lost");
      this.tails.clear();
      this.emitState("reconnecting");
    });
    socket.on("connect_error", (e: Error) => {
      const unauthorized = e.message === "UNAUTHORIZED";
      this.emitState(
        unauthorized ? "disconnected" : "reconnecting",
        unauthorized ? "Unauthorized: set the API token" : "Cannot reach daemon",
      );
      if (unauthorized) socket.disconnect();
    });
    socket.on(S.topicMessage, (raw: unknown) => {
      const p = TopicMessageEventSchema.safeParse(raw);
      if (p.success) this.tails.get(p.data.subscriptionId)?.onMessage(p.data.message);
    });
    socket.on(S.topicEnded, (raw: unknown) => {
      const p = TopicEndedEventSchema.safeParse(raw);
      if (!p.success) return;
      this.tails.get(p.data.subscriptionId)?.onEnded(p.data.reason);
      this.tails.delete(p.data.subscriptionId);
    });
    socket.on(S.error, (raw: unknown) => {
      const p = NexusErrorEventSchema.safeParse(raw);
      if (p.success && p.data.subscriptionId) this.tails.get(p.data.subscriptionId)?.onError(p.data.error);
    });
  }

  startTail(params: TopicSubscribe, handlers: TailHandlers): () => void {
    let serverId: string | undefined;
    let cancelled = false;
    const socket = this.socket;
    if (!socket?.connected) {
      handlers.onError({
        code: "BROKER_UNAVAILABLE",
        message: "Not connected to the daemon",
        retriable: true,
      });
      return () => undefined;
    }
    socket.emit(C.topicSubscribe, params, (ack: WsAck<{ subscriptionId: string }>) => {
      if (!ack.ok) return handlers.onError(ack.error);
      serverId = ack.subscriptionId;
      if (cancelled) socket.emit(C.topicUnsubscribe, { subscriptionId: serverId }, () => undefined);
      else this.tails.set(serverId, handlers);
    });
    return () => {
      cancelled = true;
      if (serverId) {
        this.tails.delete(serverId);
        socket.emit(C.topicUnsubscribe, { subscriptionId: serverId }, () => undefined);
      }
    };
  }

  onConnectionState(cb: (state: ConnectionState, message?: string) => void): () => void {
    this.listeners.add(cb);
    return () => this.listeners.delete(cb);
  }

  private emitState(state: ConnectionState, message?: string): void {
    for (const l of this.listeners) l(state, message);
  }

  dispose(): void {
    this.tails.clear();
    this.socket?.disconnect();
    this.socket = undefined;
    this.listeners.clear();
  }
}
