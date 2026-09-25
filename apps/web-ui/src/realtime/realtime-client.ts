import { io } from "socket.io-client";
import {
  ClusterStatusEventSchema,
  ConsumerLagEventSchema,
  NexusErrorEventSchema,
  TopicEndedEventSchema,
  TopicMessageEventSchema,
  LinkStatus,
  WS_CLIENT_EVENTS as C,
  WS_NAMESPACE,
  WS_SERVER_EVENTS as S,
  type ApiErrorBody,
  type ClusterStatus,
  type ClusterSubscribeInput,
  type ConsumerGroupLag,
  type KafkaMessagePayload,
  type LagSubscribeInput,
  type TopicEndedEvent,
  type TopicSubscribeInput,
  type WsAck,
} from "@kafka-nexus/shared-dto";

export interface RealtimeState {
  status: LinkStatus;
  /** Last connection error, cleared on connect. */
  error?: string;
  /** Bumped on every (re)connect so consumers can detect gaps in streamed data. */
  connectionEpoch: number;
}

/* eslint-disable @typescript-eslint/no-explicit-any -- socket.io's listener/emit signatures are variadic `any`; this mirrors them. */
/** The slice of the socket.io client we use; lets tests inject a fake. */
export interface SocketLike {
  connected: boolean;
  on(event: string, cb: (...args: any[]) => void): unknown;
  emit(event: string, ...args: any[]): unknown;
  connect(): unknown;
  disconnect(): unknown;
  io: { on(event: string, cb: (...args: any[]) => void): unknown };
}
/* eslint-enable @typescript-eslint/no-explicit-any */

export interface RealtimeClientOptions {
  /** Daemon origin; "" = same origin. */
  url?: string;
  getToken?: () => string | undefined;
  socketFactory?: (url: string, opts: Record<string, unknown>) => SocketLike;
}

interface TopicHandlers {
  onMessage(m: KafkaMessagePayload): void;
  onEnded?(e: TopicEndedEvent): void;
  onError?(e: ApiErrorBody): void;
  /** Called after the server accepted (or re-accepted after a reconnect) the subscription. */
  onSubscribed?(info: { resumed: boolean }): void;
}

interface Entry {
  kind: "topic" | "lag" | "cluster";
  event: string;
  params: unknown;
  serverId?: string;
  resumed: boolean;
  onError?(e: ApiErrorBody): void;
  onSubscribed?(info: { resumed: boolean }): void;
  dispatch(payload: unknown): void;
  /** Resubscription parameters (topic streams resume from "latest" to avoid replaying duplicates). */
  resumeParams(): unknown;
}

/**
 * Owns the WebSocket connection: reconnects (socket.io backoff), re-establishes every live
 * subscription after a reconnect, validates every inbound event against the shared contracts, and
 * exposes connection state as an external store. React never touches the socket directly.
 */
export class RealtimeClient {
  private readonly socket: SocketLike;
  private state: RealtimeState = { status: LinkStatus.connecting, connectionEpoch: 0 };
  private readonly listeners = new Set<() => void>();
  private readonly entries = new Set<Entry>();
  private started = false;

  constructor(opts: RealtimeClientOptions = {}) {
    const factory =
      opts.socketFactory ??
      ((url: string, o: Record<string, unknown>) => io(url, o as never) as unknown as SocketLike);

    const origin = opts.url ?? (typeof window !== "undefined" ? window.location.origin : "");

    this.socket = factory(`${origin}${WS_NAMESPACE}`, {
      autoConnect: false,
      transports: ["websocket"],
      reconnectionDelay: 500,
      reconnectionDelayMax: 10_000,
      // Function form: re-evaluated on every (re)connect, so a token entered later is picked up.
      auth: (cb: (data: object) => void) => cb({ token: opts.getToken?.() }),
    });

    this.socket.on("connect", () => {
      this.setState({
        status: LinkStatus.connected,
        error: undefined,
        connectionEpoch: this.state.connectionEpoch + 1,
      });

      for (const e of this.entries) this.subscribeEntry(e, this.state.connectionEpoch > 1);
    });
    this.socket.on("disconnect", (reason: string) => {
      for (const e of this.entries) e.serverId = undefined;

      this.setState({
        status: reason === "io client disconnect" ? LinkStatus.disconnected : LinkStatus.reconnecting,
      });
    });
    this.socket.on("connect_error", (err: Error) => {
      const unauthorized = err?.message === "UNAUTHORIZED";

      this.setState({
        status: unauthorized ? LinkStatus.disconnected : LinkStatus.reconnecting,
        error: unauthorized ? "Unauthorized: check the API token" : "Cannot reach daemon",
      });

      // The server rejected our credentials; retrying with the same token can't succeed.
      if (unauthorized) this.socket.disconnect();
    });
    this.socket.io.on("reconnect_attempt", () => this.setState({ status: LinkStatus.reconnecting }));

    this.socket.on(S.topicMessage, (raw: unknown) =>
      this.route(
        TopicMessageEventSchema.safeParse(raw),
        (d) => d.subscriptionId,
        (d) => d.message,
      ),
    );
    this.socket.on(S.topicEnded, (raw: unknown) => {
      const p = TopicEndedEventSchema.safeParse(raw);

      if (!p.success) return;

      const e = this.find(p.data.subscriptionId);

      if (e?.kind === "topic") {
        this.entries.delete(e);
        (e as Entry & { ended?: (x: TopicEndedEvent) => void }).ended?.(p.data);
      }
    });
    this.socket.on(S.consumerLag, (raw: unknown) =>
      this.route(
        ConsumerLagEventSchema.safeParse(raw),
        (d) => d.subscriptionId,
        (d) => d.lag,
      ),
    );
    this.socket.on(S.clusterStatus, (raw: unknown) =>
      this.route(
        ClusterStatusEventSchema.safeParse(raw),
        (d) => d.subscriptionId,
        (d) => d.status,
      ),
    );
    this.socket.on(S.error, (raw: unknown) => {
      const p = NexusErrorEventSchema.safeParse(raw);

      if (!p.success) return;

      const e = p.data.subscriptionId ? this.find(p.data.subscriptionId) : undefined;

      e?.onError?.(p.data.error);
    });
  }

  // ---- state store (useSyncExternalStore-compatible) --------------------------------------------

  getState = (): RealtimeState => this.state;

  subscribeState = (listener: () => void): (() => void) => {
    this.listeners.add(listener);

    return () => this.listeners.delete(listener);
  };

  private setState(patch: Partial<RealtimeState>): void {
    this.state = { ...this.state, ...patch };
    this.listeners.forEach((l) => l());
  }

  connect(): void {
    if (this.started) return;

    this.started = true;
    this.setState({ status: LinkStatus.connecting });
    this.socket.connect();
  }

  /**
   * Drops and re-establishes the connection while keeping every subscription (used when the API token
   * changes: the handshake is re-authenticated and subscriptions are re-sent on connect).
   */
  reconnect(): void {
    if (!this.started) return;

    this.socket.disconnect();
    this.setState({ status: LinkStatus.connecting, error: undefined });
    this.socket.connect();
  }

  disconnect(): void {
    this.started = false;
    this.entries.clear();
    this.socket.disconnect();
    this.setState({ status: LinkStatus.disconnected });
  }

  // ---- subscriptions ----------------------------------------------------------------------------

  subscribeTopic(params: TopicSubscribeInput, h: TopicHandlers): () => void {
    let live: TopicSubscribeInput = params;

    const entry: Entry & { ended?: (e: TopicEndedEvent) => void } = {
      kind: "topic",
      event: C.topicSubscribe,
      params,
      resumed: false,
      onError: h.onError,
      onSubscribed: h.onSubscribed,
      dispatch: (m) => h.onMessage(m as KafkaMessagePayload),
      ended: (e) => h.onEnded?.(e),
      resumeParams: () => {
        // After a reconnect, continue from the live edge; the epoch bump tells the UI there may be a gap.
        live = { ...live, start: { type: "latest" } };

        return live;
      },
    };

    return this.add(entry, C.topicUnsubscribe);
  }

  subscribeLag(
    params: LagSubscribeInput,
    h: { onLag(l: ConsumerGroupLag): void; onError?(e: ApiErrorBody): void },
  ): () => void {
    return this.add(
      {
        kind: "lag",
        event: C.lagSubscribe,
        params,
        resumed: false,
        onError: h.onError,
        dispatch: (l) => h.onLag(l as ConsumerGroupLag),
        resumeParams: () => params,
      },
      C.lagUnsubscribe,
    );
  }

  subscribeCluster(
    params: ClusterSubscribeInput,
    h: { onStatus(s: ClusterStatus): void; onError?(e: ApiErrorBody): void },
  ): () => void {
    return this.add(
      {
        kind: "cluster",
        event: C.clusterSubscribe,
        params,
        resumed: false,
        onError: h.onError,
        dispatch: (s) => h.onStatus(s as ClusterStatus),
        resumeParams: () => params,
      },
      C.clusterUnsubscribe,
    );
  }

  private add(entry: Entry, unsubscribeEvent: string): () => void {
    this.entries.add(entry);

    if (this.socket.connected) this.subscribeEntry(entry, false);

    return () => {
      this.entries.delete(entry);
      const id = entry.serverId;

      entry.serverId = undefined;

      if (id && this.socket.connected)
        this.socket.emit(unsubscribeEvent, { subscriptionId: id }, () => undefined);
    };
  }

  private subscribeEntry(entry: Entry, resumed: boolean): void {
    const params = resumed ? entry.resumeParams() : entry.params;

    this.socket.emit(entry.event, params, (ack: WsAck<{ subscriptionId: string }>) => {
      if (!this.entries.has(entry)) {
        // Unsubscribed while the request was in flight: release the server-side resource.
        if (ack?.ok)
          this.socket.emit(unsubFor(entry.kind), { subscriptionId: ack.subscriptionId }, () => undefined);

        return;
      }

      if (ack?.ok) {
        entry.serverId = ack.subscriptionId;
        entry.onSubscribed?.({ resumed });
      } else if (ack) {
        entry.onError?.(ack.error);
      }
    });
  }

  private find(serverId: string): Entry | undefined {
    for (const e of this.entries) if (e.serverId === serverId) return e;

    return undefined;
  }

  private route<T>(
    parsed: { success: true; data: T } | { success: false },
    id: (d: T) => string,
    payload: (d: T) => unknown,
  ): void {
    if (!parsed.success) return; // malformed server event: drop, never crash the UI

    this.find(id(parsed.data))?.dispatch(payload(parsed.data));
  }
}

const unsubFor = (kind: Entry["kind"]) =>
  kind === "topic" ? C.topicUnsubscribe : kind === "lag" ? C.lagUnsubscribe : C.clusterUnsubscribe;
