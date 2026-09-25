import { describe, expect, it } from "vitest";
import { buildKafkaConfig, KafkaClientManager, NexusError } from "../src/index.js";
import { ClusterConfigSchema } from "@kafka-nexus/shared-dto";
import { setup } from "./helpers.js";

describe("KafkaClientManager", () => {
  it("registers clusters and exposes only public config", () => {
    const { manager } = setup({ secret: "s3cr3t-pass" });
    const list = manager.listClusters();

    expect(list).toHaveLength(1);
    expect(JSON.stringify(list)).not.toContain("s3cr3t-pass");
    expect(manager.defaultClusterId).toBe("c1");
  });

  it("rejects invalid and duplicate clusters without echoing values", () => {
    const { manager } = setup();

    expect(() => manager.registerCluster({ id: "c1", bootstrapServers: ["a:1"] })).toThrow(
      /already registered/,
    );

    try {
      manager.registerCluster({ id: "bad", bootstrapServers: ["a:1"], securityProtocol: "SASL_SSL" });
      expect.unreachable();
    } catch (e) {
      expect(e).toBeInstanceOf(NexusError);
      expect((e as NexusError).code).toBe("INVALID_CONFIGURATION");
    }
  });

  it("throws CLUSTER_NOT_FOUND for unknown ids", () => {
    const { manager } = setup();

    expect(() => manager.admin("nope")).toThrowError(expect.objectContaining({ code: "CLUSTER_NOT_FOUND" }));
  });

  it("reuses one admin connection across calls and concurrent callers", async () => {
    const { cluster, admin } = setup();

    cluster.addTopic("a");
    await Promise.all([admin.listTopics(), admin.listTopics(), admin.listTopics()]);
    await admin.listTopics();
    expect(cluster.adminConnects).toBe(1);
  });

  it("reports connected health with broker info", async () => {
    const { manager } = setup();
    const s = await manager.checkHealth("c1");

    expect(s.state).toBe("connected");
    expect(s.brokers).toHaveLength(1);
    expect(s.kafkaClusterId).toBe("fake-cluster-id");
    expect(s.schemaRegistry).toBe("not_configured");
  });

  it("reports unavailable health (never throws) and recovers on reconnect", async () => {
    const { manager, cluster } = setup();

    cluster.down = true;
    const down = await manager.checkHealth("c1");

    expect(down.state).toBe("unavailable");
    expect(down.error?.code).toBe("BROKER_UNAVAILABLE");
    cluster.down = false;
    expect((await manager.checkHealth("c1")).state).toBe("connected");
  });

  it("degrades when the schema registry is down but brokers are up", async () => {
    const cluster = new (await import("../src/testing/index.js")).FakeKafkaCluster();
    const manager = new KafkaClientManager({ kafkaFactory: () => cluster.kafka() });

    manager.registerCluster({
      id: "r",
      bootstrapServers: ["b:1"],
      schemaRegistry: { url: "http://127.0.0.1:1" },
    });
    const s = await manager.checkHealth("r");

    expect(s.state).toBe("degraded");
    expect(s.schemaRegistry).toBe("unavailable");
    await expect(
      Promise.resolve().then(() => manager.schemaRegistry("r").listSubjects()),
    ).rejects.toMatchObject({ code: "SCHEMA_REGISTRY_ERROR" });
    expect(() => setup().manager.schemaRegistry("c1")).toThrowError(
      expect.objectContaining({ code: "SCHEMA_REGISTRY_NOT_CONFIGURED" }),
    );
  });

  it("disconnectAll closes active streams", async () => {
    const { manager, cluster, consumers } = setup();

    cluster.addTopic("t");
    const stream = consumers.tailMessages("t");

    await new Promise((r) => setTimeout(r, 20));
    expect(consumers.activeStreams).toBe(1);
    await manager.disconnectAll();
    expect(consumers.activeStreams).toBe(0);
    expect(stream.isClosed).toBe(true);
  });

  it("builds kafkajs options with tls/sasl and routes logs without extras", () => {
    const cfg = ClusterConfigSchema.parse({
      id: "x",
      bootstrapServers: ["b:1"],
      securityProtocol: "SASL_SSL",
      sasl: { mechanism: "scram-sha-256", username: "u", password: "p" },
      ssl: { rejectUnauthorized: false, ca: ["PEM"] },
    });

    const logs: unknown[] = [];

    const k = buildKafkaConfig(cfg, {
      debug() {},
      info() {},
      warn: (...a) => logs.push(a),
      error: (...a) => logs.push(a),
    });

    expect(k.ssl).toMatchObject({ rejectUnauthorized: false, ca: ["PEM"] });
    expect(k.sasl).toMatchObject({ mechanism: "scram-sha-256" });

    const write = (k.logCreator as any)(1)({
      namespace: "Connection",
      level: 1,
      label: "ERROR",
      log: { message: "boom", extra: "password=p" },
    });

    expect(write).toBeUndefined();
    expect(JSON.stringify(logs)).not.toContain("password=p");
  });
});
