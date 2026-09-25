import { io, type Socket } from "socket.io-client";
import {
  RELAYED_SERVER_EVENTS,
  WS_NAMESPACE,
  WebviewToHostSchema,
  type ApiErrorBody,
  type HostToWebview,
  WsState,
} from "@kafka-nexus/shared-dto";
import { parseDaemonUrl } from "./daemon-url";

export interface BridgeDeps {
  baseUrl: string;
  getToken: () => string | undefined;
  post: (message: HostToWebview) => void;
  /** Runs an allow-listed extension command (only "setApiToken"). Resolves when it finished. */
  runCommand: (command: "setApiToken") => Promise<void>;
  fetchImpl?: typeof fetch;
  socketFactory?: (url: string, opts: Record<string, unknown>) => Socket;
}

const MAX_REQUEST_BYTES = 1.5 * 1024 * 1024;
const MAX_RESPONSE_BYTES = 8 * 1024 * 1024;
const HTTP_TIMEOUT_MS = 30_000;
const ACK_TIMEOUT_MS = 15_000;

const unavailable = (message: string): ApiErrorBody => ({
  code: "BROKER_UNAVAILABLE",
  message,
  retriable: true,
});

/**
 * Host side of the webview bridge (free of any `vscode` import so it is unit-testable).
 *
 * The webview is untrusted. This class:
 *  - validates every inbound message against the shared Zod protocol,
 *  - only performs HTTP against the configured daemon (fixed origin, `/api/...` paths, no redirects),
 *  - only relays the documented Socket.IO events, and
 *  - owns the API token: it is attached here and never sent to the webview.
 * When disposed it closes the socket, which makes the daemon tear down every live Kafka tail.
 */
export class WebviewBridge {
  private readonly base: string;
  private socket?: Socket;
  private disposed = false;

  constructor(private readonly deps: BridgeDeps) {
    this.base = parseDaemonUrl(deps.baseUrl);
  }

  async handleMessage(raw: unknown): Promise<void> {
    if (this.disposed) return;

    const parsed = WebviewToHostSchema.safeParse(raw);

    if (!parsed.success) return; // not part of the protocol: ignore silently

    const msg = parsed.data;

    switch (msg.type) {
      case "ready":
        return;
      case "http":
        return this.http(msg.id, msg.method, msg.path, msg.body);
      case "ws.connect":
        return this.connectSocket();
      case "ws.disconnect":
        this.socket?.disconnect();

        return;
      case "ws.emit":
        return this.emit(msg.id, msg.event, msg.payload);
      case "command":
        return this.command(msg.command);
    }
  }

  private send(m: HostToWebview): void {
    if (!this.disposed) this.deps.post(m);
  }

  private async http(id: number, method: string, path: string, body: unknown): Promise<void> {
    const token = this.deps.getToken();
    let payload: string | undefined;

    if (body !== undefined) {
      payload = JSON.stringify(body);

      if (Buffer.byteLength(payload) > MAX_REQUEST_BYTES) {
        return this.send({
          type: "http.result",
          id,
          status: 413,
          body: {
            error: { code: "VALIDATION_ERROR", message: "Request body is too large", retriable: false },
          },
        });
      }
    }

    try {
      const res = await (this.deps.fetchImpl ?? fetch)(`${this.base}${path}`, {
        method,
        redirect: "manual",
        signal: AbortSignal.timeout(HTTP_TIMEOUT_MS),
        headers: {
          accept: "application/json",
          ...(payload ? { "content-type": "application/json" } : {}),
          ...(token ? { authorization: `Bearer ${token}` } : {}),
        },
        body: payload,
      });

      const text = await res.text();
      let json: unknown = null;

      if (text.length > MAX_RESPONSE_BYTES)
        json = { error: { code: "INTERNAL_ERROR", message: "Response too large", retriable: false } };
      else {
        try {
          json = text ? JSON.parse(text) : null;
        } catch {
          json = {
            error: {
              code: "INTERNAL_ERROR",
              message: `Daemon responded ${res.status} with a non-JSON body`,
              retriable: res.status >= 500,
            },
          };
        }
      }

      this.send({
        type: "http.result",
        id,
        status: res.status >= 300 && res.status < 400 ? 502 : res.status,
        body: json,
      });
    } catch {
      this.send({
        type: "http.result",
        id,
        status: 503,
        body: { error: unavailable(`Cannot reach the Kafka Nexus daemon at ${this.base}`) },
      });
    }
  }

  private connectSocket(): void {
    if (this.socket) {
      if (this.socket.disconnected) this.socket.connect();

      return;
    }

    const factory = this.deps.socketFactory ?? ((url, o) => io(url, o as never));

    const socket = factory(`${this.base}${WS_NAMESPACE}`, {
      transports: ["websocket"],
      reconnectionDelayMax: 10_000,
      auth: (cb: (d: object) => void) => cb({ token: this.deps.getToken() }),
    });

    this.socket = socket;
    socket.on("connect", () => this.send({ type: "ws.state", state: WsState.connect }));
    socket.on("disconnect", (reason: string) =>
      this.send({ type: "ws.state", state: WsState.disconnect, reason }),
    );
    socket.on("connect_error", (e: Error) => {
      const unauthorized = e.message === "UNAUTHORIZED";

      this.send({
        type: "ws.state",
        state: WsState.connect_error,
        message: unauthorized ? "UNAUTHORIZED" : "Cannot reach daemon",
      });

      if (unauthorized) socket.disconnect(); // retrying the same token can't succeed
    });

    for (const event of RELAYED_SERVER_EVENTS)
      socket.on(event, (payload: unknown) => this.send({ type: "ws.event", event, payload }));
  }

  private emit(id: number, event: string, payload: unknown): void {
    const socket = this.socket;

    if (!socket?.connected)
      return this.send({
        type: "ws.ack",
        id,
        response: { ok: false, error: unavailable("Not connected to the daemon") },
      });

    if (
      payload !== undefined &&
      (typeof payload !== "object" || payload === null || JSON.stringify(payload).length > 64 * 1024)
    ) {
      return this.send({
        type: "ws.ack",
        id,
        response: {
          ok: false,
          error: { code: "VALIDATION_ERROR", message: "Invalid payload", retriable: false },
        },
      });
    }

    socket.timeout(ACK_TIMEOUT_MS).emit(event, payload ?? {}, (err: Error | null, response: unknown) => {
      this.send({
        type: "ws.ack",
        id,
        response: err ? { ok: false, error: unavailable("The daemon did not answer in time") } : response,
      });
    });
  }

  private async command(command: "setApiToken"): Promise<void> {
    await this.deps.runCommand(command);

    if (this.disposed) return;

    // A new token needs a fresh handshake; the webview re-subscribes on connect.
    if (this.socket) {
      this.socket.disconnect();
      this.socket.connect();
    }

    this.send({ type: "token.changed" });
  }

  dispose(): void {
    this.disposed = true;
    this.socket?.disconnect();
    this.socket = undefined;
  }
}
