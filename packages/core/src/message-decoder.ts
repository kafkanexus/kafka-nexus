import { type KafkaMessagePayload, type MessageData, type MessageFormat } from "@kafka-nexus/shared-dto";

export const DEFAULT_MAX_PAYLOAD_BYTES = 256 * 1024;

const utf8 = new TextDecoder("utf-8", { fatal: true });

/** Bytes → wire representation: UTF-8 text when valid, base64 otherwise; truncated at `maxBytes`. */
export function encodeBytes(buf: Buffer, maxBytes = DEFAULT_MAX_PAYLOAD_BYTES): MessageData {
  const truncated = buf.length > maxBytes;
  const slice = truncated ? buf.subarray(0, maxBytes) : buf;

  // A byte-level cut can split a multi-byte character; back off up to 3 bytes to find a valid boundary.
  for (let trim = 0; trim <= (truncated ? 3 : 0); trim++) {
    try {
      return {
        encoding: "utf8",
        data: utf8.decode(slice.subarray(0, slice.length - trim)),
        sizeBytes: buf.length,
        truncated,
      };
    } catch {
      /* try a shorter slice, then fall through to base64 */
    }
  }

  return { encoding: "base64", data: slice.toString("base64"), sizeBytes: buf.length, truncated };
}

function detectFormat(value: MessageData | null): MessageFormat {
  if (!value || value.sizeBytes === 0) return "empty";

  if (value.encoding === "base64") return "binary";

  if (!value.truncated) {
    const first = value.data.trimStart()[0];

    if (first === "{" || first === "[") {
      try {
        JSON.parse(value.data);

        return "json";
      } catch {
        /* plain text that merely looks like JSON */
      }
    }
  }

  return "text";
}

/** Confluent wire format: magic byte 0x0 followed by a big-endian 4-byte schema id. */
export function extractSchemaId(buf: Buffer | null | undefined): number | undefined {
  return buf && buf.length >= 5 && buf[0] === 0 ? buf.readUInt32BE(1) : undefined;
}

export interface RawKafkaMessage {
  key: Buffer | null;
  value: Buffer | null;
  timestamp: string;
  offset: string;
  headers?: Record<string, Buffer | string | (Buffer | string)[] | undefined> | null;
}

/**
 * Converts a raw KafkaJS record into the wire payload. Never throws: anything undecodable degrades to
 * base64/"binary" so a single poison record cannot break a stream.
 */
export function toMessagePayload(
  clusterId: string,
  topic: string,
  partition: number,
  msg: RawKafkaMessage,
  maxPayloadBytes = DEFAULT_MAX_PAYLOAD_BYTES,
): KafkaMessagePayload {
  const value = msg.value ? encodeBytes(msg.value, maxPayloadBytes) : null;
  const headers: KafkaMessagePayload["headers"] = [];

  for (const [key, raw] of Object.entries(msg.headers ?? {})) {
    for (const item of Array.isArray(raw) ? raw : [raw]) {
      headers.push({
        key,
        value:
          item === undefined ? null : encodeBytes(Buffer.isBuffer(item) ? item : Buffer.from(item), 8 * 1024),
      });
    }
  }

  const timestampMs = Number(msg.timestamp);
  const safeMs = Number.isFinite(timestampMs) ? timestampMs : 0;

  return {
    clusterId,
    topic,
    partition,
    offset: msg.offset,
    timestamp: new Date(safeMs).toISOString(),
    timestampMs: safeMs,
    key: msg.key ? encodeBytes(msg.key, 8 * 1024) : null,
    value,
    headers,
    valueFormat: detectFormat(value),
    schemaId: extractSchemaId(msg.value),
  };
}
