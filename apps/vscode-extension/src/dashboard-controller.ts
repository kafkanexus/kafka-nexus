import { toApiError } from "./errors";
import type { DaemonApi } from "./daemon-client";
import { WebviewToHostSchema, type HostToWebview } from "./protocol";

/**
 * The webview ⇄ daemon bridge, free of any `vscode` import so it is unit-testable. It validates every
 * message from the (untrusted) webview, proxies allow-listed operations, and owns the lifetime of the
 * live tails it starts so none survive the panel.
 */
export class DashboardController {
  private readonly tails = new Map<string, () => void>();
  private readonly offConnection: () => void;
  private disposed = false;

  constructor(
    private readonly daemon: DaemonApi,
    private readonly post: (message: HostToWebview) => void,
    private readonly maxTails = 4,
  ) {
    this.offConnection = daemon.onConnectionState((state, message) =>
      this.send({ type: "connection", state, message }),
    );
    daemon.connect();
  }

  async handleMessage(raw: unknown): Promise<void> {
    const parsed = WebviewToHostSchema.safeParse(raw);
    if (!parsed.success) return; // ignore anything that isn't part of the protocol
    const msg = parsed.data;
    switch (msg.type) {
      case "ready":
        return;
      case "request": {
        try {
          const data = await this.daemon.request(msg.request);
          this.send({ type: "response", id: msg.id, ok: true, data });
        } catch (err) {
          this.send({ type: "response", id: msg.id, ok: false, error: toApiError(err) });
        }
        return;
      }
      case "tail.start": {
        if (this.tails.has(msg.id)) return;
        if (this.tails.size >= this.maxTails) {
          this.send({
            type: "tail.error",
            id: msg.id,
            error: {
              code: "RATE_LIMITED",
              message: `At most ${this.maxTails} live tails at once`,
              retriable: false,
            },
          });
          return;
        }
        const stop = this.daemon.startTail(msg.params, {
          onMessage: (message) => this.send({ type: "tail.message", id: msg.id, message }),
          onEnded: (reason) => {
            this.tails.delete(msg.id);
            this.send({ type: "tail.ended", id: msg.id, reason });
          },
          onError: (error) => this.send({ type: "tail.error", id: msg.id, error }),
        });
        this.tails.set(msg.id, stop);
        return;
      }
      case "tail.stop": {
        this.tails.get(msg.id)?.();
        this.tails.delete(msg.id);
        return;
      }
    }
  }

  private send(message: HostToWebview): void {
    if (!this.disposed) this.post(message);
  }

  dispose(): void {
    this.disposed = true;
    this.offConnection();
    for (const stop of this.tails.values()) stop();
    this.tails.clear();
    this.daemon.dispose();
  }
}
