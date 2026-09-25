import avro from "avsc";
import protobuf from "protobufjs";
import { describe, expect, it, vi } from "vitest";
import { SchemaDecoder, SchemaRegistryClient, createOAuthTokenProvider } from "../src/index.js";

const frame = (id: number, body: Buffer, prefix: number[] = []) => {
  const h = Buffer.alloc(5);

  h.writeUInt32BE(id, 1);

  return Buffer.concat([h, Buffer.from(prefix), body]);
};

function registry(
  schemas: Record<number, { schema: string; schemaType?: string; references?: unknown[] } | number>,
) {
  const calls: string[] = [];

  const fetchImpl = (async (url: string) => {
    calls.push(url);
    const id = Number(String(url).split("/").pop());
    const s = schemas[id];

    if (s === undefined || typeof s === "number")
      return new Response(JSON.stringify({ message: "not found" }), {
        status: typeof s === "number" ? s : 404,
      });

    return new Response(JSON.stringify(s), { status: 200 });
  }) as unknown as typeof fetch;

  return { client: new SchemaRegistryClient({ url: "http://reg", fetchImpl }), calls };
}

describe("SchemaDecoder", () => {
  const avroType = avro.Type.forSchema({
    type: "record",
    name: "User",
    fields: [
      { name: "name", type: "string" },
      { name: "age", type: "long" },
    ],
  });

  it("decodes Avro and caches the compiled schema", async () => {
    const { client, calls } = registry({ 1: { schema: JSON.stringify(avroType.schema()) } });
    const d = new SchemaDecoder(client);
    const a = await d.decode(frame(1, avroType.toBuffer({ name: "Ada", age: 36 })));
    const b = await d.decode(frame(1, avroType.toBuffer({ name: "Bob", age: 41 })));

    expect(a).toMatchObject({ format: "avro", schemaId: 1 });
    expect(JSON.parse(a!.json!)).toEqual({ name: "Ada", age: 36 });
    expect(JSON.parse(b!.json!).name).toBe("Bob");
    expect(calls).toHaveLength(1);
  });

  it("decodes JSON Schema payloads", async () => {
    const { client } = registry({ 2: { schema: "{}", schemaType: "JSON" } });
    const r = await new SchemaDecoder(client).decode(frame(2, Buffer.from('{"ok":true,"n":[1,2]}')));

    expect(r).toMatchObject({ format: "json" });
    expect(JSON.parse(r!.json!)).toEqual({ ok: true, n: [1, 2] });
  });

  describe("Protobuf", () => {
    const proto = `syntax = "proto3"; package shop; message Order { string id = 1; int64 total = 2; Status status = 3; enum Status { NEW = 0; PAID = 1; } } message Other { string x = 1; }`;
    const root = protobuf.parse(proto).root;
    const Order = root.lookupType("shop.Order");
    const Other = root.lookupType("shop.Other");
    const enc = (t: protobuf.Type, o: object) => Buffer.from(t.encode(t.create(o)).finish());

    it("decodes the first message using the [0] shorthand index header", async () => {
      const { client } = registry({ 3: { schema: proto, schemaType: "PROTOBUF" } });

      const r = await new SchemaDecoder(client).decode(
        frame(3, enc(Order, { id: "o-1", total: 1234567890123, status: 1 }), [0]),
      );

      expect(r).toMatchObject({ format: "protobuf", schemaId: 3 });
      expect(JSON.parse(r!.json!)).toEqual({ id: "o-1", total: "1234567890123", status: "PAID" });
    });

    it("selects the message type from the index header (second message)", async () => {
      const { client } = registry({ 3: { schema: proto, schemaType: "PROTOBUF" } });
      // zigzag: count=1 → 0x02, index=1 → 0x02
      const r = await new SchemaDecoder(client).decode(frame(3, enc(Other, { x: "hello" }), [0x02, 0x02]));

      expect(JSON.parse(r!.json!)).toEqual({ x: "hello" });
    });
  });

  it("degrades to a clear error for missing schemas, references, corrupt payloads, and non-framed values", async () => {
    const { client, calls } = registry({
      1: { schema: JSON.stringify(avroType.schema()) },
      4: { schema: "{}", references: [{ name: "x" }] },
      5: 500,
    });

    const d = new SchemaDecoder(client);

    expect(await d.decode(Buffer.from("plain text"))).toBeUndefined();
    expect(await d.decode(Buffer.from([0, 0, 0]))).toBeUndefined();
    expect((await d.decode(frame(99, Buffer.from("x"))))!.error).toMatch(/404/);
    expect((await d.decode(frame(4, Buffer.from("x"))))!.error).toMatch(/references/);
    expect((await d.decode(frame(1, Buffer.from([0xff, 0xff, 0xff]))))!.error).toMatch(
      /does not match schema #1/,
    );
    // a failed lookup is remembered briefly so a hot topic doesn't hammer the registry
    const before = calls.length;

    await d.decode(frame(99, Buffer.from("x")));
    await d.decode(frame(99, Buffer.from("x")));
    expect(calls.length).toBe(before);
  });

  it("retries failed lookups after the TTL", async () => {
    let t = 0;
    const { client, calls } = registry({});
    const d = new SchemaDecoder(client, () => t);

    await d.decode(frame(9, Buffer.from("x")));
    t = 31_000;
    await d.decode(frame(9, Buffer.from("x")));
    expect(calls).toHaveLength(2);
  });
});

describe("OAuth token provider", () => {
  const ok = (token: string, expires = 3600) =>
    new Response(JSON.stringify({ access_token: token, expires_in: expires }), { status: 200 });

  const cfg = {
    tokenEndpoint: "https://idp/token",
    clientId: "cid",
    clientSecret: "sec ret",
    scope: "kafka",
  };

  it("uses client credentials with basic auth, caches until near expiry, then refreshes", async () => {
    let now = 0;
    const fetchImpl = vi.fn(async () => ok(`tok-${fetchImpl.mock.calls.length}`, 100));
    const get = createOAuthTokenProvider(cfg, fetchImpl as never, () => now);

    expect((await get()).value).toBe("tok-1");
    expect((await get()).value).toBe("tok-1");
    now = 75_000; // within the 30s safety margin of a 100s token
    expect((await get()).value).toBe("tok-2");
    const [url, init] = fetchImpl.mock.calls[0] as unknown as [string, RequestInit];

    expect(url).toBe("https://idp/token");
    expect(String(init.body)).toBe("grant_type=client_credentials&scope=kafka");
    expect((init.headers as Record<string, string>).authorization).toBe(
      `Basic ${Buffer.from("cid:sec%20ret").toString("base64")}`,
    );
  });

  it("shares one in-flight request between concurrent callers", async () => {
    const fetchImpl = vi.fn(async () => ok("t"));
    const get = createOAuthTokenProvider(cfg, fetchImpl as never);

    await Promise.all([get(), get(), get()]);
    expect(fetchImpl).toHaveBeenCalledTimes(1);
  });

  it("maps failures to AUTHENTICATION_FAILED without leaking the secret", async () => {
    const bad = createOAuthTokenProvider(cfg, (async () => new Response("no", { status: 401 })) as never);

    await expect(bad()).rejects.toMatchObject({ code: "AUTHENTICATION_FAILED" });

    const down = createOAuthTokenProvider(cfg, (async () => {
      throw new Error("connect ECONNREFUSED sec ret");
    }) as never);

    const err = await down().catch((e) => e);

    expect(err.code).toBe("AUTHENTICATION_FAILED");
    expect(err.retriable).toBe(true);
    expect(JSON.stringify(err.toBody())).not.toContain("sec ret");
    const empty = createOAuthTokenProvider(cfg, (async () => new Response("{}", { status: 200 })) as never);

    await expect(empty()).rejects.toMatchObject({ code: "AUTHENTICATION_FAILED" });
  });
});
