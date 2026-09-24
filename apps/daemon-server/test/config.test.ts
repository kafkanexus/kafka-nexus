import { describe, expect, it } from "vitest";
import { ConfigError, loadConfig } from "../src/config/config";

describe("loadConfig", () => {
  it("defaults to a single local plaintext cluster on loopback", () => {
    const c = loadConfig({});
    expect(c.host).toBe("127.0.0.1");
    expect(c.port).toBe(4000);
    expect(c.clusters).toHaveLength(1);
    expect(c.clusters[0]).toMatchObject({
      id: "default",
      bootstrapServers: ["localhost:9092"],
      securityProtocol: "PLAINTEXT",
    });
  });

  it("builds a SASL_SSL cluster from KAFKA_* variables", () => {
    const c = loadConfig({
      KAFKA_BROKERS: "b1:9093, b2:9093",
      KAFKA_SECURITY_PROTOCOL: "SASL_SSL",
      KAFKA_SASL_MECHANISM: "scram-sha-512",
      KAFKA_SASL_USERNAME: "svc",
      KAFKA_SASL_PASSWORD: "pw",
      SCHEMA_REGISTRY_URL: "https://reg:8081",
    });
    expect(c.clusters[0]).toMatchObject({
      bootstrapServers: ["b1:9093", "b2:9093"],
      sasl: { mechanism: "scram-sha-512" },
    });
    expect(c.clusters[0]!.schemaRegistry?.url).toBe("https://reg:8081");
  });

  it("loads multiple clusters from NEXUS_CLUSTERS and rejects duplicates", () => {
    const two = JSON.stringify([
      { id: "a", bootstrapServers: ["a:9092"] },
      { id: "b", bootstrapServers: ["b:9092"] },
    ]);
    expect(loadConfig({ NEXUS_CLUSTERS: two }).clusters.map((c) => c.id)).toEqual(["a", "b"]);
    const dup = JSON.stringify([
      { id: "a", bootstrapServers: ["a:1"] },
      { id: "a", bootstrapServers: ["b:1"] },
    ]);
    expect(() => loadConfig({ NEXUS_CLUSTERS: dup })).toThrow(ConfigError);
  });

  it("fails fast without echoing secret values", () => {
    const bad = JSON.stringify([
      {
        id: "a",
        bootstrapServers: ["a:1"],
        securityProtocol: "SASL_SSL",
        sasl: { mechanism: "plain", username: "u", password: "" },
      },
    ]);
    expect(() => loadConfig({ NEXUS_CLUSTERS: bad })).toThrow(ConfigError);
    expect(() => loadConfig({ NEXUS_CLUSTERS: "{not json" })).toThrow(/invalid JSON/);
    expect(() => loadConfig({ NEXUS_API_TOKEN: "short" })).toThrow(/at least 16/);
    try {
      loadConfig({
        KAFKA_SECURITY_PROTOCOL: "SASL_SSL",
        KAFKA_SASL_MECHANISM: "plain",
        KAFKA_SASL_USERNAME: "u",
        KAFKA_SASL_PASSWORD: "supersecretvalue",
        KAFKA_BROKERS: "bad",
      });
    } catch (e) {
      expect((e as Error).message).not.toContain("supersecretvalue");
    }
  });
});
