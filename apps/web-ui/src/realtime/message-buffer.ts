import type { KafkaMessagePayload } from "@kafka-nexus/shared-dto";

/**
 * Fixed-capacity FIFO for streamed messages. When full, the oldest message is evicted and counted,
 * so an unbounded stream can never grow memory without limit.
 */
export class MessageBuffer {
  private items: KafkaMessagePayload[] = [];
  private _evicted = 0;

  constructor(readonly capacity = 2000) {
    if (!Number.isInteger(capacity) || capacity < 1)
      throw new RangeError("capacity must be a positive integer");
  }

  push(message: KafkaMessagePayload): void {
    this.items.push(message);

    if (this.items.length > this.capacity) {
      // Evict in chunks so a hot stream doesn't pay O(n) per message.
      const drop = Math.max(1, Math.floor(this.capacity / 10), this.items.length - this.capacity);

      this.items.splice(0, drop);
      this._evicted += drop;
    }
  }

  clear(): void {
    this.items = [];
    this._evicted = 0;
  }

  get size(): number {
    return this.items.length;
  }
  get evicted(): number {
    return this._evicted;
  }
  /** Oldest → newest copy, safe to hand to React state. */
  snapshot(): KafkaMessagePayload[] {
    return this.items.slice();
  }
}
