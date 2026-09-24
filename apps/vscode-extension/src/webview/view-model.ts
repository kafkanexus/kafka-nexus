import type { KafkaMessagePayload, MessageData } from "@kafka-nexus/shared-dto";

/** Appends to a bounded list, evicting the oldest entries and counting them. */
export function appendBounded<T>(
  items: T[],
  item: T,
  capacity: number,
  evicted: number,
): { items: T[]; evicted: number } {
  const next = [...items, item];
  if (next.length <= capacity) return { items: next, evicted };
  const drop = next.length - capacity;
  return { items: next.slice(drop), evicted: evicted + drop };
}

export function previewData(d: MessageData | null | undefined, max = 200): string {
  if (!d) return "∅";
  if (d.encoding === "base64") return `<binary ${d.sizeBytes} B>`;
  const one = d.data.replace(/\s+/g, " ");
  return one.length > max ? `${one.slice(0, max)}…` : one;
}

export type { KafkaMessagePayload };
