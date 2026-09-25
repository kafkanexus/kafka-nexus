import type { SocketLike } from "../src/realtime/realtime-client";

type Handler = (...args: any[]) => void;

/** Test double for the socket.io client: records emits, auto-acks subscribes, lets tests push server events. */
export class FakeSocket implements SocketLike {
  connected = false;
  private handlers = new Map<string, Handler[]>();
  private ioHandlers = new Map<string, Handler[]>();
  readonly emitted: Array<{ event: string; payload: any }> = [];
  private counter = 0;
  autoAck = true;
  readonly io = {
    on: (e: string, cb: Handler) => void this.ioHandlers.set(e, [...(this.ioHandlers.get(e) ?? []), cb]),
  };

  on(event: string, cb: Handler) {
    this.handlers.set(event, [...(this.handlers.get(event) ?? []), cb]);

    return this;
  }
  emit(event: string, payload?: unknown, ack?: Handler) {
    this.emitted.push({ event, payload });

    if (ack && this.autoAck) {
      if (event.endsWith(".subscribe")) ack({ ok: true, subscriptionId: `srv-${++this.counter}` });
      else ack({ ok: true });
    }

    return this;
  }
  connect() {
    return this;
  }
  disconnect() {
    this.connected = false;
    this.trigger("disconnect", "io client disconnect");

    return this;
  }
  // ---- test controls ----
  trigger(event: string, ...args: unknown[]) {
    for (const h of this.handlers.get(event) ?? []) h(...args);
  }
  serverConnects() {
    this.connected = true;
    this.trigger("connect");
  }
  serverDrops(reason = "transport close") {
    this.connected = false;
    this.trigger("disconnect", reason);
  }
  serverError(message: string) {
    this.trigger("connect_error", new Error(message));
  }
}

export const sampleMessage = (offset: number, topic = "orders") => ({
  clusterId: "default",
  topic,
  partition: 0,
  offset: String(offset),
  timestamp: new Date(1_700_000_000_000).toISOString(),
  timestampMs: 1_700_000_000_000,
  key: { encoding: "utf8", data: "k", sizeBytes: 1, truncated: false },
  value: { encoding: "utf8", data: `{"n":${offset}}`, sizeBytes: 8, truncated: false },
  headers: [],
  valueFormat: "json",
});
