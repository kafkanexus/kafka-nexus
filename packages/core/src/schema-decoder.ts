import avro from "avsc";
import protobuf from "protobufjs";
import type { DecodedValue } from "@kafka-nexus/shared-dto";
import type { SchemaRegistryClient } from "./schema-registry.js";

const MAX_DECODED_CHARS = 256 * 1024;
const FAILURE_TTL_MS = 30_000;

type Decoder = (payload: Buffer) => string;

interface CacheEntry {
  format: DecodedValue["format"];
  decoderFor: (payload: Buffer) => { decode: Decoder; consumed: number };
}

/**
 * Decodes values framed in the Confluent wire format (magic byte 0, big-endian 4-byte schema id,
 * then the payload) using schemas from a Schema Registry: Avro, Protobuf and JSON Schema.
 * Schemas are compiled once per id. Decoding never throws; failures become `{ error }`.
 */
export class SchemaDecoder {
  private readonly compiled = new Map<number, Promise<CacheEntry>>();
  private readonly failedAt = new Map<number, { at: number; error: string }>();

  constructor(
    private readonly registry: SchemaRegistryClient,
    private readonly now: () => number = Date.now,
  ) {}

  async decode(value: Buffer): Promise<DecodedValue | undefined> {
    if (value.length < 5 || value[0] !== 0) return undefined;

    const schemaId = value.readUInt32BE(1);
    const body = value.subarray(5);

    const recent = this.failedAt.get(schemaId);

    if (recent && this.now() - recent.at < FAILURE_TTL_MS) {
      return { format: "avro", schemaId, error: recent.error };
    }

    let entry: CacheEntry;

    try {
      let p = this.compiled.get(schemaId);

      if (!p) {
        p = this.compile(schemaId);
        this.compiled.set(schemaId, p);
      }

      entry = await p;
    } catch (err) {
      this.compiled.delete(schemaId);
      const error = err instanceof Error ? err.message : "schema unavailable";

      this.failedAt.set(schemaId, { at: this.now(), error });

      return { format: "avro", schemaId, error };
    }

    try {
      const { decode, consumed } = entry.decoderFor(body);
      const json = decode(body.subarray(consumed));

      if (json.length > MAX_DECODED_CHARS)
        return { format: entry.format, schemaId, error: "Decoded value is too large to display" };

      return { format: entry.format, schemaId, json };
    } catch (err) {
      return {
        format: entry.format,
        schemaId,
        error: `Payload does not match schema #${schemaId}: ${err instanceof Error ? err.message : "decode failed"}`,
      };
    }
  }

  private async compile(schemaId: number): Promise<CacheEntry> {
    const s = await this.registry.getSchemaById(schemaId);

    if ((s.references ?? 0) > 0) throw new Error("Schemas with references are not supported for decoding");

    switch (s.schemaType) {
      case "AVRO": {
        const type = avro.Type.forSchema(JSON.parse(s.schema));

        return {
          format: "avro",
          decoderFor: () => ({
            consumed: 0,
            decode: (payload) => pretty(type.toString(type.fromBuffer(payload))),
          }),
        };
      }

      case "JSON":
        return {
          format: "json",
          decoderFor: () => ({ consumed: 0, decode: (payload) => pretty(payload.toString("utf8")) }),
        };
      case "PROTOBUF": {
        const parsed = protobuf.parse(s.schema, { keepCase: true });
        const scope = parsed.package ? parsed.root.lookup(parsed.package) : parsed.root;
        const messages = scope instanceof protobuf.Namespace ? topLevelMessages(scope) : [];

        return {
          format: "protobuf",
          decoderFor: (payload) => {
            const { path, consumed } = readMessageIndexes(payload);
            let type: protobuf.Type | undefined;
            let level = messages;

            for (const idx of path) {
              type = level[idx];

              if (!type) throw new Error(`message index ${path.join(",")} not found in schema`);

              level = topLevelMessages(type);
            }

            const t = type;

            if (!t) throw new Error("no message type in schema");

            return {
              consumed,
              decode: (rest) =>
                pretty(
                  JSON.stringify(
                    t.toObject(t.decode(rest), {
                      longs: String,
                      enums: String,
                      bytes: String,
                      defaults: true,
                    }),
                  ),
                ),
            };
          },
        };
      }

      default:
        throw new Error(`Unsupported schema type ${String(s.schemaType)}`);
    }
  }
}

const topLevelMessages = (ns: protobuf.NamespaceBase): protobuf.Type[] =>
  ns.nestedArray.filter((n): n is protobuf.Type => n instanceof protobuf.Type);

function pretty(json: string): string {
  return JSON.stringify(JSON.parse(json), null, 2);
}

/** Protobuf framing: zigzag-varint count followed by that many zigzag-varint message indexes ([0] when the count is 0). */
function readMessageIndexes(buf: Buffer): { path: number[]; consumed: number } {
  let pos = 0;

  const readZigzag = () => {
    let result = 0;
    let shift = 0;

    for (;;) {
      const b = buf[pos++];

      if (b === undefined) throw new Error("truncated protobuf message index header");

      result |= (b & 0x7f) << shift;

      if ((b & 0x80) === 0) break;

      shift += 7;

      if (shift > 28) throw new Error("invalid message index varint");
    }

    return (result >>> 1) ^ -(result & 1);
  };

  const count = readZigzag();

  if (count === 0) return { path: [0], consumed: pos };

  const path: number[] = [];

  for (let i = 0; i < count; i++) path.push(readZigzag());

  return { path, consumed: pos };
}
