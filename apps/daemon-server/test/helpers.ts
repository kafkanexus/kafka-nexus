import type { INestApplication } from "@nestjs/common";
import { io, type Socket } from "socket.io-client";
import { FakeKafkaCluster } from "@kafka-nexus/core/testing";
import { WS_NAMESPACE } from "@kafka-nexus/shared-dto";
import { createApp } from "../src/bootstrap";
import { loadConfig, type NexusConfig } from "../src/config/config";

export interface TestHarness {
  app: INestApplication;
  cluster: FakeKafkaCluster;
  base: string;
  config: NexusConfig;
  get(path: string, headers?: Record<string, string>): Promise<{ status: number; body: any }>;
  patch(
    path: string,
    body: unknown,
    headers?: Record<string, string>,
  ): Promise<{ status: number; body: any }>;
  connect(auth?: Record<string, string>): Promise<Socket>;
  close(): Promise<void>;
}

export async function startDaemon(
  env: Record<string, string> = {},
  configure?: (cluster: FakeKafkaCluster) => void,
): Promise<TestHarness> {
  const cluster = new FakeKafkaCluster();

  configure?.(cluster);
  const config = loadConfig({ NEXUS_PORT: "0", NEXUS_HOST: "127.0.0.1", ...env });
  const app = await createApp({ config, kafkaFactory: () => cluster.kafka(), quiet: true });

  await app.listen(0, "127.0.0.1");
  const base = (await app.getUrl()).replace("[::1]", "127.0.0.1");
  const sockets: Socket[] = [];

  const call = async (method: string, path: string, body?: unknown, headers: Record<string, string> = {}) => {
    const res = await fetch(`${base}${path}`, {
      method,
      headers: { "content-type": "application/json", ...headers },
      body: body === undefined ? undefined : JSON.stringify(body),
    });

    return { status: res.status, body: await res.json().catch(() => null) };
  };

  return {
    app,
    cluster,
    base,
    config,
    get: (p, h) => call("GET", p, undefined, h),
    patch: (p, b, h) => call("PATCH", p, b, h),
    async connect(auth) {
      const socket = io(`${base}${WS_NAMESPACE}`, { transports: ["websocket"], auth, reconnection: false });

      sockets.push(socket);
      await new Promise<void>((resolve, reject) => {
        socket.once("connect", () => resolve());
        socket.once("connect_error", (e) => reject(e));
      });

      return socket;
    },
    async close() {
      for (const s of sockets) s.close();

      await app.close();
    },
  };
}

export const emitAck = <T = any>(socket: Socket, event: string, payload: unknown): Promise<T> =>
  new Promise((resolve) => socket.emit(event, payload, resolve));

export const waitFor = async (cond: () => boolean, ms = 3000) => {
  const start = Date.now();

  while (!cond()) {
    if (Date.now() - start > ms) throw new Error("waitFor timed out");

    await new Promise((r) => setTimeout(r, 10));
  }
};

export function collect<T = any>(socket: Socket, event: string): T[] {
  const out: T[] = [];

  socket.on(event, (e: T) => out.push(e));

  return out;
}
