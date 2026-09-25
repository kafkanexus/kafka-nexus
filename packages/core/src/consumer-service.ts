import { randomUUID } from "node:crypto";
import type { Consumer } from "kafkajs";
import {
  PartitionIdSchema,
  TopicNameSchema,
  type KafkaMessagePayload,
  type TailStart,
  TopicEndReason,
  ConsumerGroupState,
} from "@kafka-nexus/shared-dto";
import type { KafkaClientManager } from "./client-manager.js";
import { NexusError, isNexusError, toNexusError } from "./errors.js";
import type { NexusLogger } from "./logger.js";
import { DEFAULT_MAX_PAYLOAD_BYTES, toMessagePayload } from "./message-decoder.js";

/** Every ephemeral tail consumer group starts with this; the sweeper only ever touches groups with it. */
export const TAIL_GROUP_PREFIX = "kafka-nexus-tail-";

export interface TailOptions {
  /** Where to start reading. Default: only new records ("latest"). */
  start?: TailStart;
  /** Cancels the stream; equivalent to calling `close()`. */
  signal?: AbortSignal;
  /** Soft bound on buffered records; the consumer is paused above it and resumed at half. Default 500. */
  maxBuffered?: number;
  /** Per-record value cap in bytes; larger values are truncated (flagged). Default 256 KiB. */
  maxPayloadBytes?: number;
  /** Safety net: the stream closes itself after this long. Default 1 hour, 0 disables. */
  maxDurationMs?: number;
}

export type TailEndReason = "limit_reached" | "closed" | "error";

/**
 * A live, cancellable stream of Kafka records: `for await (const msg of stream)`.
 *
 * - Pull-based: the internal queue is bounded; when the reader is slow the underlying consumer is
 *   paused (real broker-side backpressure) instead of buffering without bound.
 * - Always release it: `close()` (or abort the signal, or finish iterating / `break`) stops the
 *   consumer, disconnects, and deletes the ephemeral consumer group.
 */
export class MessageStream implements AsyncIterableIterator<KafkaMessagePayload> {
  private queue: KafkaMessagePayload[] = [];
  private waiter?: {
    resolve: (r: IteratorResult<KafkaMessagePayload>) => void;
    reject: (e: unknown) => void;
  };
  private error?: NexusError;
  private finished = false;
  private paused = false;
  private enqueued = 0;
  private delivered = 0;
  /** Records discarded because the reader fell far behind while the consumer was still draining a batch. */
  dropped = 0;
  endReason?: TailEndReason;
  private readonly closeCallbacks: Array<() => Promise<void>> = [];
  private closing?: Promise<void>;

  constructor(
    private readonly limit: number | undefined,
    private readonly maxBuffered: number,
    private readonly hooks: { pause(): void; resume(): void },
  ) {}

  get isClosed(): boolean {
    return this.finished;
  }
  get deliveredCount(): number {
    return this.delivered;
  }

  /** @internal registers cleanup work to run once on close. */
  onClose(cb: () => Promise<void>): void {
    this.closeCallbacks.push(cb);
  }

  /** @internal called by the consumer for each record. Returns false once no more records are wanted. */
  push(msg: KafkaMessagePayload): boolean {
    if (this.finished) return false;

    if (this.limit !== undefined && this.enqueued >= this.limit) return false;

    this.enqueued++;

    if (this.waiter) {
      const w = this.waiter;

      this.waiter = undefined;
      this.deliver();
      w.resolve({ value: msg, done: false });
    } else {
      this.queue.push(msg);

      // Hard cap: a batch already in flight can overshoot a pause; keep memory bounded anyway.
      while (this.queue.length > this.maxBuffered * 4) {
        this.queue.shift();
        this.dropped++;
      }

      if (!this.paused && this.queue.length >= this.maxBuffered) {
        this.paused = true;
        this.hooks.pause();
      }
    }

    if (this.limit !== undefined && this.enqueued >= this.limit && this.queue.length === 0)
      void this.close(TopicEndReason.limit_reached);

    return true;
  }

  /** @internal terminal failure from the consumer. Buffered records are still delivered first. */
  fail(err: NexusError): void {
    if (this.finished) return;

    this.error = err;

    if (this.waiter && this.queue.length === 0) {
      const w = this.waiter;

      this.waiter = undefined;
      w.reject(err);
    }

    void this.close("error");
  }

  private deliver(): void {
    this.delivered++;

    if (this.paused && this.queue.length <= this.maxBuffered / 2) {
      this.paused = false;
      this.hooks.resume();
    }
  }

  next(): Promise<IteratorResult<KafkaMessagePayload>> {
    const item = this.queue.shift();

    if (item) {
      this.deliver();

      if (this.limit !== undefined && this.delivered >= this.limit)
        void this.close(TopicEndReason.limit_reached);

      return Promise.resolve({ value: item, done: false });
    }

    if (this.error) {
      const e = this.error;

      this.error = undefined;

      return Promise.reject(e);
    }

    if (this.finished) return Promise.resolve({ value: undefined, done: true });

    return new Promise((resolve, reject) => {
      this.waiter = { resolve, reject };
    });
  }

  /** Called by `for await` when the loop exits early. */
  async return(): Promise<IteratorResult<KafkaMessagePayload>> {
    await this.close("closed");

    return { value: undefined, done: true };
  }

  [Symbol.asyncIterator](): this {
    return this;
  }

  /** Idempotent. Resolves once the consumer is stopped and disconnected. */
  close(reason: TailEndReason = "closed"): Promise<void> {
    if (this.closing) return this.closing;

    this.finished = true;
    this.endReason = reason;

    if (this.waiter) {
      const w = this.waiter;

      this.waiter = undefined;

      if (this.error) {
        const e = this.error;

        this.error = undefined;
        w.reject(e);
      } else w.resolve({ value: undefined, done: true });
    }

    this.closing = (async () => {
      for (const cb of this.closeCallbacks) await cb().catch(() => undefined);
    })();

    return this.closing;
  }
}

/** Live consumption for one registered cluster. Obtain via `KafkaClientManager.consumers(id)`. */
export class ConsumerService {
  private readonly active = new Set<MessageStream>();
  private readonly deletions = new Set<Promise<void>>();
  /** Group ids of streams that are open or whose deletion is still in flight: the sweeper must not touch them. */
  private readonly ownedGroups = new Set<string>();

  constructor(
    private readonly manager: KafkaClientManager,
    private readonly clusterId: string,
    private readonly logger: NexusLogger,
  ) {}

  get activeStreams(): number {
    return this.active.size;
  }

  /**
   * Streams records from `topic` (optionally a single `partition`), stopping after `limit` records.
   *
   * Uses an ephemeral consumer group with auto-commit disabled: tailing never moves any real group's
   * offsets and leaves no committed state behind (the group is deleted on close).
   */
  tailMessages(topic: string, partition?: number, limit?: number, options: TailOptions = {}): MessageStream {
    const topicName = TopicNameSchema.safeParse(topic);

    if (!topicName.success) throw new NexusError("INVALID_TOPIC", "Invalid topic name");

    if (partition !== undefined && !PartitionIdSchema.safeParse(partition).success) {
      throw new NexusError("VALIDATION_ERROR", "Invalid partition");
    }

    if (limit !== undefined && (!Number.isInteger(limit) || limit < 1)) {
      throw new NexusError("VALIDATION_ERROR", "limit must be a positive integer");
    }

    const clusterId = this.clusterId;
    const groupId = `${TAIL_GROUP_PREFIX}${randomUUID()}`;

    this.ownedGroups.add(groupId);
    const maxPayload = options.maxPayloadBytes ?? DEFAULT_MAX_PAYLOAD_BYTES;
    const start = options.start ?? { type: "latest" };
    const kafka = this.manager.getKafka(clusterId);
    const consumer: Consumer = kafka.consumer({ groupId, allowAutoTopicCreation: false });
    const assigned: Array<{ topic: string; partitions: number[] }> = [];

    const stream = new MessageStream(limit, options.maxBuffered ?? 500, {
      pause: () => {
        try {
          consumer.pause(assigned.length ? assigned : [{ topic: topicName.data }]);
        } catch {
          /* consumer already stopped */
        }
      },
      resume: () => {
        try {
          consumer.resume(assigned.length ? assigned : [{ topic: topicName.data }]);
        } catch {
          /* consumer already stopped */
        }
      },
    });

    this.active.add(stream);

    let timer: NodeJS.Timeout | undefined;

    stream.onClose(async () => {
      if (timer) clearTimeout(timer);

      this.active.delete(stream);
      await consumer.stop().catch(() => undefined);
      await consumer.disconnect().catch(() => undefined);
      // Remove the ephemeral group so it does not linger in group listings. Done in the background (closing a
      // stream must stay fast) and tracked so shutdown can wait for it.
      this.trackDeletion(groupId);
      this.logger.debug("tail stream closed", {
        cluster: clusterId,
        topic: topicName.data,
        delivered: stream.deliveredCount,
      });
    });

    const fail = (err: unknown) =>
      stream.fail(
        isNexusError(err)
          ? err
          : toNexusError(err, {
              context: `tailing ${topicName.data}`,
              topic: topicName.data,
              secrets: this.manager.secretsFor(clusterId),
            }),
      );

    options.signal?.addEventListener("abort", () => void stream.close("closed"), { once: true });

    if (options.signal?.aborted) void stream.close("closed");

    const maxDuration = options.maxDurationMs ?? 60 * 60 * 1000;

    if (maxDuration > 0) timer = setTimeout(() => void stream.close("closed"), maxDuration).unref();

    void this.start({
      consumer,
      stream,
      topic: topicName.data,
      partition,
      start,
      maxPayload,
      groupId,
      assigned,
    }).catch(fail);

    return stream;
  }

  private async start(ctx: {
    consumer: Consumer;
    stream: MessageStream;
    topic: string;
    partition: number | undefined;
    start: TailStart;
    maxPayload: number;
    groupId: string;
    assigned: Array<{ topic: string; partitions: number[] }>;
  }): Promise<void> {
    const { consumer, stream, topic, partition, start, maxPayload } = ctx;
    const clusterId = this.clusterId;

    // Resolve start offsets up-front so seeking is a pure function of the join assignment.
    const offsets = await this.manager
      .withAdmin(clusterId, (a) => a.fetchTopicOffsets(topic))
      .catch((err) => {
        throw toNexusError(err, {
          context: `reading offsets of ${topic}`,
          topic,
          secrets: this.manager.secretsFor(clusterId),
        });
      });

    if (offsets.length === 0)
      throw new NexusError("TOPIC_NOT_FOUND", `Topic "${topic}" does not exist`, { details: { topic } });

    if (partition !== undefined && !offsets.some((o) => o.partition === partition)) {
      throw new NexusError("VALIDATION_ERROR", `Topic "${topic}" has no partition ${partition}`, {
        details: { topic, partition },
      });
    }

    const startOffset = new Map<number, string>();

    for (const o of offsets) {
      if (start.type === "last") {
        const target = BigInt(o.high) - BigInt(start.count);

        startOffset.set(o.partition, (target > BigInt(o.low) ? target : BigInt(o.low)).toString());
      } else if (start.type === "earliest") startOffset.set(o.partition, o.low);
    }

    consumer.on(consumer.events.GROUP_JOIN, ({ payload }) => {
      const assignment = payload.memberAssignment[topic] ?? [];

      ctx.assigned.splice(0, ctx.assigned.length, { topic, partitions: assignment });

      if (partition !== undefined) {
        const others = assignment.filter((p) => p !== partition);

        if (others.length) consumer.pause([{ topic, partitions: others }]);
      }

      for (const p of assignment) {
        const off = startOffset.get(p);

        if (off !== undefined && (partition === undefined || p === partition))
          consumer.seek({ topic, partition: p, offset: off });
      }
    });
    consumer.on(consumer.events.CRASH, ({ payload }) => {
      if (stream.isClosed) return;

      stream.fail(
        new NexusError("CONSUMER_DISCONNECTED", "Consumer crashed while tailing", {
          retriable: true,
          details: { topic },
          cause: payload.error,
        }),
      );
    });
    consumer.on(consumer.events.DISCONNECT, () => {
      if (!stream.isClosed)
        stream.fail(
          new NexusError("CONSUMER_DISCONNECTED", "Consumer disconnected unexpectedly", {
            retriable: true,
            details: { topic },
          }),
        );
    });

    await consumer.connect();

    if (stream.isClosed) return;

    await consumer.subscribe({ topics: [topic], fromBeginning: start.type === "earliest" });
    await consumer.run({
      autoCommit: false,
      eachMessage: async ({ partition: p, message }) => {
        if (partition !== undefined && p !== partition) return;

        const payload = toMessagePayload(clusterId, topic, p, message, maxPayload);

        if (payload.schemaId !== undefined && message.value) {
          // Awaiting here is fine: schemas are compiled once, and failures degrade to `decoded.error`.
          payload.decoded = await this.manager.schemaDecoder(clusterId)?.decode(message.value);
        }

        stream.push(payload);
      },
    });
  }

  /** Closes every active stream (used on shutdown and when a cluster is removed). */
  async closeAll(): Promise<void> {
    await Promise.allSettled([...this.active].map((s) => s.close("closed")));
    await Promise.allSettled([...this.deletions]);
  }

  private trackDeletion(groupId: string): void {
    const p = this.deleteGroupWithRetry(groupId).finally(() => {
      this.deletions.delete(p);
      this.ownedGroups.delete(groupId);
    });

    this.deletions.add(p);
  }

  /**
   * Deletes `kafka-nexus-tail-*` groups that no live stream of THIS process owns and that have no members.
   * They are left behind when a daemon is killed mid-stream and otherwise linger until Kafka expires them.
   * Returns how many were removed.
   */
  async sweepOrphanedGroups(): Promise<number> {
    const admin = await this.manager.getAdminClient(this.clusterId);
    const { groups } = await admin.listGroups();

    const candidates = groups
      .map((g) => g.groupId)
      .filter((id) => id.startsWith(TAIL_GROUP_PREFIX) && !this.ownedGroups.has(id));

    if (candidates.length === 0) return 0;

    const { groups: described } = await admin.describeGroups(candidates);

    // Only members-free groups: another daemon may be tailing right now, and its groups have members.
    const orphans = described
      .filter(
        (g) =>
          g.members.length === 0 &&
          (g.state === ConsumerGroupState.Empty || g.state === ConsumerGroupState.Dead),
      )
      .map((g) => g.groupId);

    if (orphans.length === 0) return 0;

    const res = await admin.deleteGroups(orphans);

    return res.filter((r) => r.errorCode === 0).length;
  }

  /**
   * DeleteGroups reports per-group failures as error codes, not exceptions. Right after a consumer leaves, the
   * coordinator can still see it (GROUP_NOT_EMPTY) or be loading (COORDINATOR_LOAD_IN_PROGRESS / NOT_COORDINATOR),
   * so retry briefly. Groups that never got a member (or were already removed) count as done.
   */
  private async deleteGroupWithRetry(groupId: string): Promise<void> {
    const RETRIABLE = new Set([14, 15, 16, 68]); // LOAD_IN_PROGRESS, COORDINATOR_NOT_AVAILABLE, NOT_COORDINATOR, GROUP_NOT_EMPTY
    const GONE = new Set([0, 69]); // NONE, GROUP_ID_NOT_FOUND

    for (let attempt = 0; attempt < 20; attempt++) {
      try {
        const res = await this.manager.getAdminClient(this.clusterId).then((a) => a.deleteGroups([groupId]));
        const code = res[0]?.errorCode ?? 0;

        if (GONE.has(code)) return;

        if (!RETRIABLE.has(code)) {
          this.logger.debug("could not delete ephemeral group", { cluster: this.clusterId, errorCode: code });

          return;
        }
      } catch {
        return; // admin connection unavailable: nothing more we can do; the group expires on its own
      }

      await new Promise((r) => setTimeout(r, this.manager.settleDelayMs * 2));
    }
  }
}
