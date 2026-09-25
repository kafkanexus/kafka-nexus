import { describe, expect, it } from "vitest";
import { NexusError, SchemaRegistryClient, encodeBytes, isNexusError, toNexusError } from "../src/index.js";

const kerr = (name: string, extra: Record<string, unknown> = {}) =>
  Object.assign(new Error(name), { name, ...extra });

describe("toNexusError", () => {
  it.each([
    [kerr("KafkaJSNumBrokersAvailableError"), "BROKER_UNAVAILABLE"],
    [kerr("KafkaJSConnectionError"), "BROKER_UNAVAILABLE"],
    [Object.assign(new Error("x"), { code: "ECONNREFUSED" }), "BROKER_UNAVAILABLE"],
    [kerr("KafkaJSProtocolError", { type: "GROUP_AUTHORIZATION_FAILED" }), "AUTHORIZATION_FAILED"],
    [kerr("KafkaJSProtocolError", { type: "UNKNOWN_TOPIC_OR_PARTITION" }), "TOPIC_NOT_FOUND"],
    [kerr("KafkaJSProtocolError", { type: "INVALID_TOPIC_EXCEPTION" }), "INVALID_TOPIC"],
    [kerr("KafkaJSProtocolError", { type: "INVALID_CONFIG" }), "INVALID_CONFIGURATION"],
    [kerr("KafkaJSSASLAuthenticationError"), "AUTHENTICATION_FAILED"],
    [kerr("KafkaJSRequestTimeoutError"), "TIMEOUT"],
    [kerr("KafkaJSProtocolError", { type: "SOMETHING_ELSE" }), "KAFKA_ERROR"],
    [new Error("weird"), "INTERNAL_ERROR"],
  ])("maps %s → %s", (err, code) => expect(toNexusError(err).code).toBe(code));

  it("looks inside KafkaJSAggregateError (createTopics) for the real protocol error", () => {
    const inner = kerr("KafkaJSCreateTopicError", { type: "TOPIC_AUTHORIZATION_FAILED", topic: "t" });

    const agg = Object.assign(new Error("Topic creation errors"), {
      name: "KafkaJSAggregateError",
      errors: [inner],
    });

    const e = toNexusError(agg, { topic: "t" });

    expect(e.code).toBe("AUTHORIZATION_FAILED");
    expect(e.details).toMatchObject({ kafkaType: "TOPIC_AUTHORIZATION_FAILED" });

    const invalidRf = Object.assign(new Error("Topic creation errors"), {
      name: "KafkaJSAggregateError",
      errors: [kerr("KafkaJSCreateTopicError", { type: "INVALID_REPLICATION_FACTOR" })],
    });

    expect(toNexusError(invalidRf).code).toBe("INVALID_CONFIGURATION");

    const exists = Object.assign(new Error("x"), {
      name: "KafkaJSAggregateError",
      errors: [kerr("KafkaJSCreateTopicError", { type: "TOPIC_ALREADY_EXISTS" })],
    });

    expect(toNexusError(exists).code).toBe("TOPIC_ALREADY_EXISTS");
  });

  it("unwraps causes and keeps the Kafka type for diagnosis", () => {
    const wrapped = Object.assign(new Error("retries exceeded"), {
      name: "KafkaJSNumberOfRetriesExceeded",
      cause: kerr("KafkaJSConnectionError"),
    });

    expect(toNexusError(wrapped).code).toBe("BROKER_UNAVAILABLE");

    const e = toNexusError(kerr("KafkaJSProtocolError", { type: "TOPIC_AUTHORIZATION_FAILED" }), {
      topic: "t",
    });

    expect(e.details).toMatchObject({ kafkaType: "TOPIC_AUTHORIZATION_FAILED", topic: "t" });
  });

  it("passes NexusErrors through and never serializes the cause", () => {
    const n = new NexusError("TIMEOUT", "t", { cause: new Error("secret-cause") });

    expect(toNexusError(n)).toBe(n);
    expect(isNexusError(n)).toBe(true);
    expect(JSON.stringify(n.toBody())).not.toContain("secret-cause");
  });
});

describe("encodeBytes", () => {
  it("does not split multi-byte characters when truncating", () => {
    const r = encodeBytes(Buffer.from("héllo wörld"), 2);

    expect(r).toMatchObject({ encoding: "utf8", truncated: true, data: "h" });
  });
});

describe("SchemaRegistryClient", () => {
  const mk = (fetchImpl: typeof fetch) =>
    new SchemaRegistryClient({
      url: "http://user:pw@reg:8081/",
      auth: { username: "a", password: "b" },
      fetchImpl,
    });

  it("lists subjects with basic auth and without URL credentials", async () => {
    let seen: { url: string; auth?: string } | undefined;

    const c = mk((async (url: string, init: RequestInit) => {
      seen = { url, auth: (init.headers as Record<string, string>).authorization };

      return new Response(JSON.stringify(["a-value"]), { status: 200 });
    }) as unknown as typeof fetch);

    expect(await c.listSubjects()).toEqual(["a-value"]);
    expect(seen!.url).toBe("http://reg:8081/subjects");
    expect(seen!.auth).toBe(`Basic ${Buffer.from("a:b").toString("base64")}`);
  });
  it("maps HTTP and network failures to SCHEMA_REGISTRY_ERROR", async () => {
    const http = mk(
      (async () =>
        new Response(JSON.stringify({ message: "Subject not found." }), {
          status: 404,
        })) as unknown as typeof fetch,
    );

    await expect(http.getLatestSchema("x")).rejects.toMatchObject({
      code: "SCHEMA_REGISTRY_ERROR",
      message: expect.stringContaining("404"),
    });

    const net = mk((async () => {
      throw new TypeError("fetch failed");
    }) as unknown as typeof fetch);

    await expect(net.ping()).rejects.toMatchObject({ code: "SCHEMA_REGISTRY_ERROR", retriable: true });
  });
});
