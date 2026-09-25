import { describe, expect, it } from "vitest";
import type { KafkaMessagePayload } from "@kafka-nexus/shared-dto";
import { MessageBuffer } from "../src/realtime/message-buffer";
import { sampleMessage } from "./fake-socket";

const m = (i: number) => sampleMessage(i) as unknown as KafkaMessagePayload;

describe("MessageBuffer", () => {
  it("never exceeds capacity and counts evictions (drops oldest first)", () => {
    const b = new MessageBuffer(100);

    for (let i = 0; i < 10_000; i++) {
      b.push(m(i));
      expect(b.size).toBeLessThanOrEqual(100);
    }

    expect(b.size + b.evicted).toBe(10_000);
    const snap = b.snapshot();

    expect(snap.at(-1)!.offset).toBe("9999");
    expect(Number(snap[0]!.offset)).toBe(10_000 - snap.length);
  });
  it("snapshot is a copy; clear resets counters", () => {
    const b = new MessageBuffer(5);

    b.push(m(1));
    const s = b.snapshot();

    b.push(m(2));
    expect(s).toHaveLength(1);
    b.clear();
    expect(b.size).toBe(0);
    expect(b.evicted).toBe(0);
  });
  it("works with capacity 1 and rejects invalid capacity", () => {
    const b = new MessageBuffer(1);

    b.push(m(1));
    b.push(m(2));
    expect(b.snapshot().map((x) => x.offset)).toEqual(["2"]);
    expect(() => new MessageBuffer(0)).toThrow(RangeError);
  });
});
