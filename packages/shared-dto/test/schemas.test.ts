import { describe, expect, it } from "vitest";
import {
  ClusterConfigSchema,
  KafkaMessagePayloadSchema,
  REDACTED,
  TopicConfigOverrideSchema,
  TopicNameSchema,
  TopicSubscribeSchema,
  redactSecrets,
  stripUrlCredentials,
  toPublicClusterConfig,
} from "../src/index.js";

describe("ClusterConfigSchema", () => {
  it("applies defaults for a minimal plaintext cluster", () => {
    const cfg = ClusterConfigSchema.parse({ id: "local", bootstrapServers: ["localhost:9092"] });

    expect(cfg.clientId).toBe("kafka-nexus");
    expect(cfg.securityProtocol).toBe("PLAINTEXT");
  });

  it("requires sasl for SASL protocols", () => {
    const r = ClusterConfigSchema.safeParse({
      id: "p",
      bootstrapServers: ["b:9093"],
      securityProtocol: "SASL_SSL",
    });

    expect(r.success).toBe(false);
  });

  it("rejects sasl on PLAINTEXT and ssl on SASL_PLAINTEXT", () => {
    const sasl = { mechanism: "plain", username: "u", password: "p" };

    expect(ClusterConfigSchema.safeParse({ id: "p", bootstrapServers: ["b:1"], sasl }).success).toBe(false);
    expect(
      ClusterConfigSchema.safeParse({
        id: "p",
        bootstrapServers: ["b:1"],
        securityProtocol: "SASL_PLAINTEXT",
        sasl,
        ssl: {},
      }).success,
    ).toBe(false);
  });

  it("rejects malformed bootstrap servers and cluster ids", () => {
    expect(ClusterConfigSchema.safeParse({ id: "x", bootstrapServers: ["nohostport"] }).success).toBe(false);
    expect(ClusterConfigSchema.safeParse({ id: "../etc", bootstrapServers: ["a:1"] }).success).toBe(false);
    expect(ClusterConfigSchema.safeParse({ id: "x", bootstrapServers: [] }).success).toBe(false);
  });

  it("never leaks secrets through the public projection", () => {
    const cfg = ClusterConfigSchema.parse({
      id: "prod",
      bootstrapServers: ["b1:9093"],
      securityProtocol: "SASL_SSL",
      sasl: { mechanism: "scram-sha-512", username: "svc", password: "hunter2" },
      ssl: { key: "-----BEGIN PRIVATE KEY-----", passphrase: "pp" },
      schemaRegistry: {
        url: "https://user:regpass@registry.example.com",
        auth: { username: "a", password: "regpass" },
      },
    });

    const json = JSON.stringify(toPublicClusterConfig(cfg));

    for (const secret of ["hunter2", "PRIVATE KEY", 'pp"', "regpass"]) expect(json).not.toContain(secret);

    expect(toPublicClusterConfig(cfg).saslMechanism).toBe("scram-sha-512");
  });
});

describe("redaction", () => {
  it("redacts sensitive keys recursively", () => {
    const out = redactSecrets({ a: 1, sasl: { password: "x" }, nested: [{ apiToken: "t", ok: "y" }] });

    expect(JSON.stringify(out)).not.toContain('"x"');
    expect(out.nested[0]).toEqual({ apiToken: REDACTED, ok: "y" });
  });
  it("strips URL credentials", () => {
    expect(stripUrlCredentials("http://u:p@host:8081")).toBe("http://host:8081/");
    expect(stripUrlCredentials("not a url")).toBe("not a url");
  });
});

describe("TopicNameSchema", () => {
  it.each(["orders", "a.b-c_d", "x".repeat(249)])("accepts %s", (n) =>
    expect(TopicNameSchema.safeParse(n).success).toBe(true),
  );
  it.each(["", ".", "..", "has space", "a/b", "x".repeat(250), "é"])("rejects %j", (n) =>
    expect(TopicNameSchema.safeParse(n).success).toBe(false),
  );
});

describe("TopicConfigOverrideSchema", () => {
  it("accepts retention.ms and cleanup.policy plus arbitrary known-shaped keys", () => {
    const r = TopicConfigOverrideSchema.parse({
      configs: { "retention.ms": "86400000", "cleanup.policy": "compact,delete", "flush.messages": "10" },
    });

    expect(r.dryRun).toBe(false);
    expect(r.allowDestructive).toBe(false);
  });
  it("rejects bad values, bad keys and empty bodies", () => {
    expect(TopicConfigOverrideSchema.safeParse({ configs: { "retention.ms": "-5" } }).success).toBe(false);
    expect(TopicConfigOverrideSchema.safeParse({ configs: { "cleanup.policy": "purge" } }).success).toBe(
      false,
    );
    expect(TopicConfigOverrideSchema.safeParse({ configs: { "bad key!": "1" } }).success).toBe(false);
    expect(TopicConfigOverrideSchema.safeParse({ configs: {} }).success).toBe(false);
    expect(TopicConfigOverrideSchema.safeParse({ configs: { a: "line\nbreak" } }).success).toBe(false);
  });
});

describe("KafkaMessagePayloadSchema / ws", () => {
  const base = {
    clusterId: "local",
    topic: "t",
    partition: 0,
    offset: "42",
    timestamp: new Date(0).toISOString(),
    timestampMs: 0,
    key: null,
    value: { encoding: "utf8", data: "{}", sizeBytes: 2 },
    headers: [],
    valueFormat: "json",
  };

  it("parses a valid message", () => expect(KafkaMessagePayloadSchema.safeParse(base).success).toBe(true));
  it("rejects non-numeric offsets", () =>
    expect(KafkaMessagePayloadSchema.safeParse({ ...base, offset: "abc" }).success).toBe(false));
  it("validates topic subscribe payloads and defaults start", () => {
    expect(TopicSubscribeSchema.parse({ topic: "orders" }).start).toEqual({ type: "latest" });
    expect(TopicSubscribeSchema.safeParse({ topic: "bad topic" }).success).toBe(false);
    expect(TopicSubscribeSchema.safeParse({ topic: "t", start: { type: "last", count: 0 } }).success).toBe(
      false,
    );
  });
});
