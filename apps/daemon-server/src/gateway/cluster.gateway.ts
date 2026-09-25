import { randomUUID } from "node:crypto";
import { Inject, Logger, type OnApplicationShutdown } from "@nestjs/common";
import {
  WebSocketGateway,
  type OnGatewayConnection,
  type OnGatewayDisconnect,
  type OnGatewayInit,
} from "@nestjs/websockets";
import type { Namespace, Socket } from "socket.io";
import type { ZodType } from "zod";
import {
  ClusterSubscribeSchema,
  LagSubscribeSchema,
  SubscriptionRefSchema,
  TopicSubscribeSchema,
  WS_CLIENT_EVENTS,
  WS_NAMESPACE,
  WS_SERVER_EVENTS,
  type ApiErrorBody,
  type ClusterStatusEvent,
  type ConsumerLagEvent,
  type NexusErrorEvent,
  type TopicEndedEvent,
  type TopicMessageEvent,
  type WsAck,
  TopicEndReason,
} from "@kafka-nexus/shared-dto";
import { NexusError, isNexusError, toNexusError } from "@kafka-nexus/core";
import { AuthService } from "../auth/auth.service";
import { bearerFrom } from "../common/auth";
import { ClusterService } from "../cluster/cluster.service";
import { NEXUS_CONFIG, type NexusConfig } from "../config/config";
import { MetricsService } from "../metrics/metrics.service";

type Ack = (response: WsAck<Record<string, unknown>>) => void;

interface Subscription {
  stop: () => void | Promise<void>;
}

/** Socket.IO writeBuffer depth above which we stop pulling from Kafka for that client. */
const WRITE_BUFFER_HIGH_WATER = 256;

/**
 * Real-time API (Socket.IO namespace `/ws`). Event names and payloads are the contracts in
 * `@kafka-nexus/shared-dto` (`WS_CLIENT_EVENTS` / `WS_SERVER_EVENTS`); every inbound payload is
 * Zod-validated and every client→server event is acknowledged with a {@link WsAck}.
 *
 * Every subscription is owned by its socket and torn down on disconnect, so a vanished client can
 * never leave a Kafka consumer or a poller running.
 */
@WebSocketGateway({ namespace: WS_NAMESPACE })
export class ClusterGateway
  implements OnGatewayInit, OnGatewayConnection, OnGatewayDisconnect, OnApplicationShutdown
{
  private readonly logger = new Logger("Gateway");
  private readonly sessions = new Map<string, Map<string, Subscription>>();
  private topicStreams = 0;

  constructor(
    @Inject(NEXUS_CONFIG) private readonly config: NexusConfig,
    @Inject(AuthService) private readonly auth: AuthService,
    @Inject(ClusterService) private readonly clusters: ClusterService,
    @Inject(MetricsService) private readonly metrics: MetricsService,
  ) {}

  afterInit(server: Namespace): void {
    // Every role may stream (read); the handshake only needs to identify the caller.
    server.use((socket, next) => {
      const presented = (socket.handshake.auth as { token?: unknown } | undefined)?.token;

      const token =
        typeof presented === "string" ? presented : bearerFrom(socket.handshake.headers.authorization);

      const principal = this.auth.authenticate(token);

      if (!principal) return next(new Error("UNAUTHORIZED"));

      socket.data.principal = principal;
      next();
    });
  }

  handleConnection(client: Socket): void {
    this.sessions.set(client.id, new Map());
    this.logger.debug(`client connected (${this.sessions.size} total)`);

    this.on(client, WS_CLIENT_EVENTS.topicSubscribe, TopicSubscribeSchema, (p) =>
      this.subscribeTopic(client, p),
    );
    this.on(client, WS_CLIENT_EVENTS.lagSubscribe, LagSubscribeSchema, (p) => this.subscribeLag(client, p));
    this.on(client, WS_CLIENT_EVENTS.clusterSubscribe, ClusterSubscribeSchema, (p) =>
      this.subscribeCluster(client, p),
    );

    for (const ev of [
      WS_CLIENT_EVENTS.topicUnsubscribe,
      WS_CLIENT_EVENTS.lagUnsubscribe,
      WS_CLIENT_EVENTS.clusterUnsubscribe,
    ]) {
      this.on(client, ev, SubscriptionRefSchema, (p) => this.unsubscribe(client, p.subscriptionId));
    }
  }

  async handleDisconnect(client: Socket): Promise<void> {
    await this.closeSession(client.id);
    this.logger.debug(`client disconnected (${this.sessions.size} remaining)`);
  }

  async onApplicationShutdown(): Promise<void> {
    await Promise.all([...this.sessions.keys()].map((id) => this.closeSession(id)));
  }

  // ---- plumbing ---------------------------------------------------------------------------------

  /** Registers a validated, acknowledged handler. Never throws into socket.io. */
  private on<T>(
    client: Socket,
    event: string,
    schema: ZodType<T>,
    handler: (payload: T) => Promise<Record<string, unknown>> | Record<string, unknown>,
  ): void {
    client.on(event, (raw: unknown, ack?: Ack) => {
      const reply = typeof ack === "function" ? ack : () => undefined;
      const parsed = schema.safeParse(raw);

      if (!parsed.success) {
        return reply({
          ok: false,
          error: {
            code: "VALIDATION_ERROR",
            message: "Invalid payload",
            retriable: false,
            details: {
              issues: parsed.error.issues.map((i) => ({ path: i.path.join("."), message: i.message })),
            },
          },
        });
      }

      Promise.resolve()
        .then(() => handler(parsed.data))
        .then((result) => reply({ ok: true, ...result }))
        .catch((err) => reply({ ok: false, error: toBody(err) }));
    });
  }

  private register(client: Socket, sub: Subscription): string {
    const id = randomUUID();

    this.sessions.get(client.id)?.set(id, sub);

    return id;
  }

  private assertCapacity(client: Socket, kind: "topic" | "other"): void {
    const mine = this.sessions.get(client.id);

    if (!mine) throw new NexusError("INTERNAL_ERROR", "Session not found");

    if (mine.size >= this.config.maxStreamsPerClient) {
      throw new NexusError(
        "RATE_LIMITED",
        `Too many subscriptions (max ${this.config.maxStreamsPerClient} per client)`,
      );
    }

    if (kind === "topic" && this.topicStreams >= this.config.maxStreamsTotal) {
      throw new NexusError("RATE_LIMITED", "Daemon is at its message-stream capacity; try again shortly", {
        retriable: true,
      });
    }
  }

  private async unsubscribe(client: Socket, subscriptionId: string): Promise<Record<string, unknown>> {
    const sub = this.sessions.get(client.id)?.get(subscriptionId);

    if (sub) {
      this.sessions.get(client.id)?.delete(subscriptionId);
      await sub.stop();
    }

    return {};
  }

  private async closeSession(socketId: string): Promise<void> {
    const subs = this.sessions.get(socketId);

    this.sessions.delete(socketId);

    if (subs) await Promise.allSettled([...subs.values()].map((s) => s.stop()));
  }

  // ---- subscriptions ----------------------------------------------------------------------------

  private subscribeTopic(
    client: Socket,
    p: ReturnType<typeof TopicSubscribeSchema.parse>,
  ): Record<string, unknown> {
    this.assertCapacity(client, "topic");
    const clusterId = this.clusters.resolve(p.cluster);

    const stream = this.clusters
      .consumers(clusterId)
      .tailMessages(p.topic, p.partition, p.limit, { start: p.start });

    this.topicStreams++;
    let released = false;

    const release = () => {
      if (!released) {
        released = true;
        this.topicStreams--;
      }
    };

    const subscriptionId = this.register(client, {
      stop: async () => {
        await stream.close();
        release();
      },
    });

    // Start pumping only after the ack has been sent so clients see the subscriptionId first.
    setImmediate(() => void this.pump(client, subscriptionId, stream, release));

    return { subscriptionId };
  }

  private async pump(
    client: Socket,
    subscriptionId: string,
    stream: AsyncIterable<import("@kafka-nexus/shared-dto").KafkaMessagePayload> & {
      close(): Promise<void>;
      endReason?: string;
      deliveredCount: number;
    },
    release: () => void,
  ): Promise<void> {
    let reason: TopicEndedEvent["reason"] = TopicEndReason.unsubscribed;

    try {
      for await (const message of stream) {
        while (client.connected && pendingWrites(client) > WRITE_BUFFER_HIGH_WATER) {
          await new Promise((r) => setTimeout(r, 25));
        }

        if (!client.connected) break;

        client.emit(WS_SERVER_EVENTS.topicMessage, { subscriptionId, message } satisfies TopicMessageEvent);
      }

      if (stream.endReason === TopicEndReason.limit_reached) reason = TopicEndReason.limit_reached;
    } catch (err) {
      reason = "error";
      client.emit(WS_SERVER_EVENTS.error, { subscriptionId, error: toBody(err) } satisfies NexusErrorEvent);
    } finally {
      await stream.close().catch(() => undefined);
      release();
      this.sessions.get(client.id)?.delete(subscriptionId);

      if (client.connected) {
        client.emit(WS_SERVER_EVENTS.topicEnded, {
          subscriptionId,
          reason,
          delivered: stream.deliveredCount,
        } satisfies TopicEndedEvent);
      }
    }
  }

  private subscribeLag(
    client: Socket,
    p: ReturnType<typeof LagSubscribeSchema.parse>,
  ): Record<string, unknown> {
    this.assertCapacity(client, "other");
    const clusterId = this.clusters.resolve(p.cluster);
    const subscriptionId = randomUUID();

    const stop = this.metrics.poll(
      () => this.metrics.getGroupLag(clusterId, p.groupId),
      p.intervalMs,
      (lag) =>
        client.emit(WS_SERVER_EVENTS.consumerLag, {
          subscriptionId,
          clusterId,
          lag,
        } satisfies ConsumerLagEvent),
      (error) => client.emit(WS_SERVER_EVENTS.error, { subscriptionId, error } satisfies NexusErrorEvent),
    );

    this.sessions.get(client.id)?.set(subscriptionId, { stop });

    return { subscriptionId };
  }

  private subscribeCluster(
    client: Socket,
    p: ReturnType<typeof ClusterSubscribeSchema.parse>,
  ): Record<string, unknown> {
    this.assertCapacity(client, "other");
    const clusterId = this.clusters.resolve(p.cluster);
    const subscriptionId = randomUUID();

    const stop = this.metrics.poll(
      () => this.metrics.getClusterStatus(clusterId),
      p.intervalMs,
      (status) =>
        client.emit(WS_SERVER_EVENTS.clusterStatus, { subscriptionId, status } satisfies ClusterStatusEvent),
      (error) => client.emit(WS_SERVER_EVENTS.error, { subscriptionId, error } satisfies NexusErrorEvent),
    );

    this.sessions.get(client.id)?.set(subscriptionId, { stop });

    return { subscriptionId };
  }
}

/** Engine.IO's outbound queue depth (its `writeBuffer` is private in the typings). */
function pendingWrites(client: Socket): number {
  return (client.conn as unknown as { writeBuffer?: unknown[] } | undefined)?.writeBuffer?.length ?? 0;
}

function toBody(err: unknown): ApiErrorBody {
  return (isNexusError(err) ? err : toNexusError(err)).toBody();
}
