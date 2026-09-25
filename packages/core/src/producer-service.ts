import type { Producer } from "kafkajs";
import {
  MAX_PRODUCE_BYTES,
  ProduceRequestSchema,
  TopicNameSchema,
  type ProduceRequestInput,
  type ProduceResult,
} from "@kafka-nexus/shared-dto";
import type { KafkaClientManager } from "./client-manager.js";
import { NexusError, isNexusError, toNexusError } from "./errors.js";

/** Errors that a fresh producer (plus a moment) fixes: unknown topic (propagation / poisoning), leader elections. */
function isStaleMetadata(err: unknown): boolean {
  for (
    let e: unknown = err, i = 0;
    typeof e === "object" && e !== null && i < 4;
    i++, e = (e as { cause?: unknown }).cause
  ) {
    const type = (e as { type?: string }).type;

    if (
      type === "UNKNOWN_TOPIC_OR_PARTITION" ||
      type === "LEADER_NOT_AVAILABLE" ||
      type === "NOT_LEADER_FOR_PARTITION"
    )
      return true;
  }

  return false;
}

/** Writes single messages to a topic through one shared, lazily-connected producer per cluster. */
export class ProducerService {
  private producer?: Producer;
  private connecting?: Promise<Producer>;

  constructor(
    private readonly manager: KafkaClientManager,
    private readonly clusterId: string,
  ) {}

  private async client(): Promise<Producer> {
    if (this.producer) return this.producer;

    this.connecting ??= (async () => {
      const p = this.manager
        .getKafka(this.clusterId)
        .producer({ allowAutoTopicCreation: false, idempotent: false });

      try {
        await p.connect();
      } catch (err) {
        await p.disconnect().catch(() => undefined);

        throw err;
      }

      this.producer = p;

      return p;
    })().finally(() => {
      this.connecting = undefined;
    });

    return this.connecting;
  }

  /**
   * Produces one record with acks=all. `value: null` produces a tombstone (delete marker for compacted
   * topics). Binary payloads are sent as base64. Total payload is capped at 1 MiB.
   */
  async produce(topic: string, input: ProduceRequestInput): Promise<ProduceResult> {
    const t = TopicNameSchema.safeParse(topic);

    if (!t.success) throw new NexusError("INVALID_TOPIC", "Invalid topic name");

    const parsed = ProduceRequestSchema.safeParse(input);

    if (!parsed.success) {
      throw new NexusError("VALIDATION_ERROR", "Invalid message", {
        details: { issues: parsed.error.issues.map((i) => ({ path: i.path.join("."), message: i.message })) },
      });
    }

    const req = parsed.data;

    const bytes = (v: string | null | undefined): Buffer | null => {
      if (v === null || v === undefined) return null;

      if (req.encoding === "base64") {
        if (!/^[A-Za-z0-9+/]*={0,2}$/.test(v) || v.length % 4 !== 0) {
          throw new NexusError("VALIDATION_ERROR", "value is not valid base64");
        }

        return Buffer.from(v, "base64");
      }

      return Buffer.from(v, "utf8");
    };

    const key = bytes(req.key);
    const value = bytes(req.value);

    const headers = Object.fromEntries(
      Object.entries(req.headers).map(([k, v]) => [k, Buffer.from(v, "utf8")]),
    );

    const size =
      (key?.length ?? 0) +
      (value?.length ?? 0) +
      Object.entries(req.headers).reduce((n, [k, v]) => n + k.length + v.length, 0);

    if (size > MAX_PRODUCE_BYTES) {
      throw new NexusError(
        "VALIDATION_ERROR",
        `Message is ${size} bytes; the limit is ${MAX_PRODUCE_BYTES}`,
        { details: { size } },
      );
    }

    // A topic created moments ago may not be visible on the broker yet, and KafkaJS producers remember every topic
    // they sent to: once one is deleted, every later metadata refresh on that producer fails. In both cases the
    // fix is a fresh producer (and, for propagation, a short wait), so recycle and retry a few times.
    let lastError: unknown;

    for (let attempt = 0; attempt < 4; attempt++) {
      try {
        const producer = await this.client();

        const [meta] = await producer.send({
          topic: t.data,
          acks: -1,
          messages: [{ key, value, headers, partition: req.partition }],
        });

        if (!meta) throw new NexusError("KAFKA_ERROR", "Broker returned no acknowledgement");

        return {
          topic: t.data,
          partition: meta.partition,
          offset: meta.baseOffset ?? meta.offset ?? "0",
          timestamp: new Date(
            meta.logAppendTime && meta.logAppendTime !== "-1" ? Number(meta.logAppendTime) : Date.now(),
          ).toISOString(),
          sizeBytes: size,
        };
      } catch (err) {
        lastError = err;

        if (isNexusError(err)) throw err;

        if (!isStaleMetadata(err) || attempt === 3) break;

        await this.disconnect();
        await new Promise((r) => setTimeout(r, this.manager.settleDelayMs));
      }
    }

    const ne = toNexusError(lastError, {
      context: `producing to ${t.data}`,
      topic: t.data,
      secrets: this.manager.secretsFor(this.clusterId),
    });

    if (
      ne.code === "BROKER_UNAVAILABLE" ||
      ne.code === "AUTHENTICATION_FAILED" ||
      ne.code === "TOPIC_NOT_FOUND"
    ) {
      await this.disconnect(); // never keep a producer that may be tainted
    }

    throw ne;
  }

  async disconnect(): Promise<void> {
    const p = this.producer;

    this.producer = undefined;
    await p?.disconnect().catch(() => undefined);
  }
}
