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

describe("loadConfig: users, read-only, audit, metrics, sasl variants", () => {
  const hash = "sha256:" + "a".repeat(64);

  it("parses users and rejects malformed/duplicate entries", () => {
    const c = loadConfig({
      NEXUS_USERS: JSON.stringify([{ name: "alice", role: "viewer", tokenHash: hash }]),
    });

    expect(c.users).toEqual([{ name: "alice", role: "viewer", tokenHash: hash }]);
    expect(() =>
      loadConfig({ NEXUS_USERS: JSON.stringify([{ name: "a", role: "root", tokenHash: hash }]) }),
    ).toThrow(ConfigError);
    expect(() =>
      loadConfig({
        NEXUS_USERS: JSON.stringify([{ name: "a", role: "admin", tokenHash: "plaintext-token" }]),
      }),
    ).toThrow(/tokenHash/);
    expect(() =>
      loadConfig({
        NEXUS_USERS: JSON.stringify([
          { name: "a", role: "admin", tokenHash: hash },
          { name: "a", role: "viewer", tokenHash: "sha256:" + "b".repeat(64) },
        ]),
      }),
    ).toThrow(/unique/);
    expect(() =>
      loadConfig({
        NEXUS_USERS: JSON.stringify([
          { name: "a", role: "admin", tokenHash: hash },
          { name: "b", role: "viewer", tokenHash: hash },
        ]),
      }),
    ).toThrow(/share the same token/);
  });
  it("reads read-only, audit and metrics settings with safe defaults", () => {
    expect(loadConfig({})).toMatchObject({
      readOnly: false,
      users: [],
      metricsIntervalMs: 15000,
      metricsRetentionPoints: 240,
      auditMemoryEntries: 1000,
    });
    expect(
      loadConfig({
        NEXUS_READ_ONLY: "true",
        NEXUS_AUDIT_LOG_FILE: "/var/log/a.jsonl",
        NEXUS_METRICS_INTERVAL_MS: "0",
      }),
    ).toMatchObject({ readOnly: true, auditLogFile: "/var/log/a.jsonl", metricsIntervalMs: 0 });
    expect(() => loadConfig({ NEXUS_READ_ONLY: "yes" })).toThrow(ConfigError);
  });
  it("builds oauthbearer and aws clusters from KAFKA_* variables", () => {
    const o = loadConfig({
      KAFKA_SECURITY_PROTOCOL: "SASL_SSL",
      KAFKA_SASL_MECHANISM: "oauthbearer",
      KAFKA_OAUTH_TOKEN_ENDPOINT: "https://idp/token",
      KAFKA_OAUTH_CLIENT_ID: "c",
      KAFKA_OAUTH_CLIENT_SECRET: "s",
      KAFKA_OAUTH_SCOPE: "kafka",
    });

    expect(o.clusters[0]!.sasl).toMatchObject({
      mechanism: "oauthbearer",
      tokenEndpoint: "https://idp/token",
      scope: "kafka",
    });

    const a = loadConfig({
      KAFKA_SECURITY_PROTOCOL: "SASL_SSL",
      KAFKA_SASL_MECHANISM: "aws",
      KAFKA_AWS_AUTHORIZATION_IDENTITY: "id",
      KAFKA_AWS_ACCESS_KEY_ID: "k",
      KAFKA_AWS_SECRET_ACCESS_KEY: "s",
    });

    expect(a.clusters[0]!.sasl).toMatchObject({ mechanism: "aws", accessKeyId: "k" });
    expect(() =>
      loadConfig({ KAFKA_SECURITY_PROTOCOL: "SASL_SSL", KAFKA_SASL_MECHANISM: "oauthbearer" }),
    ).toThrow(ConfigError);
  });
});

describe("loadConfig: refuses an open API on a network-reachable address", () => {
  it("fails closed unless authentication is configured or explicitly waived", () => {
    expect(() => loadConfig({ NEXUS_HOST: "0.0.0.0" })).toThrow(/no authentication is configured/);
    expect(() => loadConfig({ NEXUS_HOST: "10.1.2.3" })).toThrow(ConfigError);
    expect(loadConfig({ NEXUS_HOST: "0.0.0.0", NEXUS_API_TOKEN: "a-long-enough-token-1234" }).host).toBe(
      "0.0.0.0",
    );
    expect(
      loadConfig({
        NEXUS_HOST: "0.0.0.0",
        NEXUS_USERS: JSON.stringify([{ name: "a", role: "viewer", tokenHash: "sha256:" + "a".repeat(64) }]),
      }).host,
    ).toBe("0.0.0.0");
    expect(loadConfig({ NEXUS_HOST: "0.0.0.0", NEXUS_ALLOW_UNAUTHENTICATED: "true" }).host).toBe("0.0.0.0");

    for (const host of ["127.0.0.1", "localhost", "::1"])
      expect(loadConfig({ NEXUS_HOST: host }).host).toBe(host);
  });
});
