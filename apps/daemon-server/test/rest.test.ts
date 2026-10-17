import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { startDaemon, type TestHarness } from "./helpers";

let h: TestHarness;

afterEach(() => h.close());

describe("REST API", () => {
  beforeEach(async () => {
    h = await startDaemon({}, (c) => {
      c.addTopic("orders", {
        partitions: 3,
        configs: { "retention.ms": "86400000", "max.message.bytes": "2000000" },
      });
      c.addTopic("payments");
      c.produce("orders", 0, { value: "a" });
      c.addGroup("billing", {
        members: [
          { memberId: "m", clientId: "svc", clientHost: "/1.2.3.4", assignment: { orders: [0, 1, 2] } },
        ],
      });
      c.commit("billing", "orders", 0, 0);
    });
  });

  it("GET /api/health reports ok with cluster states", async () => {
    const r = await h.get("/api/health");

    expect(r.status).toBe(200);
    expect(r.body.data).toMatchObject({ status: "ok", clusters: [{ id: "default", state: "connected" }] });
  });

  it("GET /api/health stays 200 but reports down when Kafka is unreachable", async () => {
    h.cluster.down = true;
    const r = await h.get("/api/health");

    expect(r.status).toBe(200);
    expect(r.body.data.status).toBe("down");
  });

  it("GET /api/topics lists topics with partition metadata", async () => {
    const r = await h.get("/api/topics");

    expect(r.status).toBe(200);
    const orders = r.body.data.find((t: any) => t.name === "orders");

    expect(orders).toMatchObject({ partitionCount: 3, replicationFactor: 1 });
    expect(orders.partitions[0]).toMatchObject({ leader: 1, isr: [1] });
  });

  it("GET /api/topics/:name includes offsets", async () => {
    const r = await h.get("/api/topics/orders");

    expect(r.body.data.partitions[0]).toMatchObject({
      earliestOffset: "0",
      latestOffset: "1",
      highWatermark: "1",
    });
  });

  it("GET /api/topics/:name/configs returns overrides", async () => {
    const r = await h.get("/api/topics/orders/configs");

    expect(r.status).toBe(200);
    expect(r.body.data.overrides).toEqual({ "retention.ms": "86400000", "max.message.bytes": "2000000" });
  });

  it("PATCH /api/topics/:name/configs merges into existing overrides", async () => {
    const r = await h.patch("/api/topics/orders/configs", { configs: { "retention.ms": "172800000" } });

    expect(r.status).toBe(200);
    expect(r.body.data).toMatchObject({
      applied: true,
      changes: [{ key: "retention.ms", from: "86400000", to: "172800000" }],
    });
    expect(r.body.data.configs.overrides).toEqual({
      "retention.ms": "172800000",
      "max.message.bytes": "2000000",
    });
  });

  it("PATCH refuses destructive changes with 409 unless confirmed", async () => {
    const denied = await h.patch("/api/topics/orders/configs", { configs: { "cleanup.policy": "compact" } });

    expect(denied.status).toBe(409);
    expect(denied.body.error.code).toBe("DESTRUCTIVE_CHANGE_REQUIRES_CONFIRMATION");

    const ok = await h.patch("/api/topics/orders/configs", {
      configs: { "cleanup.policy": "compact" },
      allowDestructive: true,
    });

    expect(ok.status).toBe(200);
  });

  it("PATCH dry-run does not apply", async () => {
    const r = await h.patch("/api/topics/orders/configs", {
      configs: { "retention.ms": "999999999" },
      dryRun: true,
    });

    expect(r.body.data).toMatchObject({ applied: false, dryRun: true });
    expect((await h.get("/api/topics/orders/configs")).body.data.overrides["retention.ms"]).toBe("86400000");
  });

  it("validates input consistently", async () => {
    const badBody = await h.patch("/api/topics/orders/configs", { configs: { "retention.ms": "nope" } });

    expect(badBody.status).toBe(400);
    expect(badBody.body.error).toMatchObject({ code: "VALIDATION_ERROR" });
    expect(badBody.body.error.details.issues[0].path).toBe("configs.retention.ms");
    expect((await h.patch("/api/topics/orders/configs", {})).status).toBe(400);
    const badTopic = await h.get("/api/topics/bad%20topic/configs");

    expect(badTopic.status).toBe(400);
    expect(badTopic.body.error.code).toBe("INVALID_TOPIC");
    expect((await h.get("/api/topics?cluster=../x")).body.error.code).toBe("VALIDATION_ERROR");
  });

  it("maps Kafka failures to structured errors", async () => {
    const missing = await h.get("/api/topics/ghost/configs");

    expect(missing.status).toBe(404);
    expect(missing.body.error.code).toBe("TOPIC_NOT_FOUND");
    h.cluster.down = true;
    const down = await h.get("/api/topics");

    expect(down.status).toBe(503);
    expect(down.body.error).toMatchObject({ code: "BROKER_UNAVAILABLE", retriable: true });
    h.cluster.down = false;
    h.cluster.failNext(
      "listTopics",
      Object.assign(new Error("nope"), { name: "KafkaJSProtocolError", type: "TOPIC_AUTHORIZATION_FAILED" }),
    );
    const authz = await h.get("/api/topics");

    expect(authz.status).toBe(403);
    expect(authz.body.error.code).toBe("AUTHORIZATION_FAILED");
  });

  it("returns 404 for unknown clusters and unknown routes in the error envelope", async () => {
    const c = await h.get("/api/topics?cluster=nope");

    expect(c.status).toBe(404);
    expect(c.body.error.code).toBe("CLUSTER_NOT_FOUND");
    const r = await h.get("/api/nope");

    expect(r.status).toBe(404);
    expect(r.body.error.code).toBe("NOT_FOUND");
  });

  it("serves consumer groups with lag", async () => {
    expect((await h.get("/api/consumer-groups")).body.data).toEqual([
      { groupId: "billing", protocolType: "consumer", state: "Stable" },
    ]);
    const d = (await h.get("/api/consumer-groups/billing")).body.data;

    expect(d.members[0].assignments).toEqual([{ topic: "orders", partitions: [0, 1, 2] }]);
    expect(d.lag.totalLag).toBe(1);
    expect((await h.get("/api/consumer-groups/billing/lag")).body.data.partitions).toHaveLength(3); // assigned-but-uncommitted partitions included
    expect((await h.get("/api/consumer-groups/ghost")).status).toBe(404);
  });

  it("reports schema registry as not configured", async () => {
    const r = await h.get("/api/schema-registry/subjects");

    expect(r.status).toBe(404);
    expect(r.body.error.code).toBe("SCHEMA_REGISTRY_NOT_CONFIGURED");
  });

  it("GET /api/clusters and status never expose credentials", async () => {
    await h.close();
    h = await startDaemon({
      KAFKA_SECURITY_PROTOCOL: "SASL_SSL",
      KAFKA_SASL_MECHANISM: "plain",
      KAFKA_SASL_USERNAME: "svc-account",
      KAFKA_SASL_PASSWORD: "p4ssw0rd-very-secret",
    });
    const list = await h.get("/api/clusters");

    expect(list.body.data[0]).toMatchObject({
      id: "default",
      securityProtocol: "SASL_SSL",
      saslMechanism: "plain",
      sslEnabled: true,
    });
    const status = await h.get("/api/clusters/default/status");
    const all = JSON.stringify([list.body, status.body, (await h.get("/api/health")).body]);

    expect(all).not.toContain("p4ssw0rd-very-secret");
    expect(status.body.data.state).toBe("connected");
  });
});

describe("authentication boundary", () => {
  const token = "a-sufficiently-long-token";

  it("requires the bearer token except for /api/health", async () => {
    h = await startDaemon({ NEXUS_API_TOKEN: token });
    expect((await h.get("/api/health")).status).toBe(200);
    const denied = await h.get("/api/topics");

    expect(denied.status).toBe(401);
    expect(denied.body.error.code).toBe("UNAUTHORIZED");
    expect((await h.get("/api/topics", { authorization: "Bearer wrong-token-value-x" })).status).toBe(401);
    expect((await h.get("/api/topics", { authorization: `Bearer ${token}` })).status).toBe(200);
  });
});

describe("web UI hosting", () => {
  it("serves the built UI with SPA fallback while keeping /api and 404s intact", async () => {
    const { mkdtempSync, writeFileSync, mkdirSync } = await import("node:fs");
    const { tmpdir } = await import("node:os");
    const { join } = await import("node:path");
    const dir = mkdtempSync(join(tmpdir(), "nexus-web-"));

    writeFileSync(join(dir, "index.html"), "<!doctype html><title>Kafka Nexus</title>");
    mkdirSync(join(dir, "assets"));
    writeFileSync(join(dir, "assets", "app.js"), "console.log(1)");
    h = await startDaemon({ NEXUS_WEB_DIR: dir });
    const html = await fetch(`${h.base}/topics/orders`, { headers: { accept: "text/html" } });

    expect(html.status).toBe(200);
    expect(await html.text()).toContain("Kafka Nexus");
    expect(html.headers.get("x-frame-options")).toBe("DENY");
    const js = await fetch(`${h.base}/assets/app.js`);

    expect(js.status).toBe(200);
    expect(js.headers.get("content-type")).toMatch(/javascript/);
    // API-style clients (Accept: */*) never receive the app shell in place of an API answer or a 404
    const star = await fetch(`${h.base}/topics/orders`, { headers: { accept: "*/*" } });

    expect(star.status).toBe(404);
    expect(((await star.json()) as { error: { code: string } }).error.code).toBe("NOT_FOUND");
    const metrics = await fetch(`${h.base}/metrics`, { headers: { accept: "*/*" } });

    expect(metrics.headers.get("content-type")).toMatch(/text\/plain/);
    expect((await h.get("/api/health")).body.data.status).toBe("ok"); // API untouched
    expect((await h.get("/api/nope")).body.error.code).toBe("NOT_FOUND"); // API 404s stay JSON, not index.html
  });

  it("serves the UI from an install path with a dot-directory (npm -g under ~/.nvm, ~/.local)", async () => {
    const { mkdtempSync, writeFileSync, mkdirSync } = await import("node:fs");
    const { tmpdir } = await import("node:os");
    const { join } = await import("node:path");
    // Express's sendFile refuses any dot segment in an absolute path unless the file is resolved against a root.
    const dir = join(mkdtempSync(join(tmpdir(), "nexus-web-")), ".nvm", "kafka-nexus", "web");

    mkdirSync(join(dir, "assets"), { recursive: true });
    writeFileSync(join(dir, "index.html"), "<!doctype html><title>Kafka Nexus</title>");
    writeFileSync(join(dir, "assets", "app.js"), "console.log(1)");
    h = await startDaemon({ NEXUS_WEB_DIR: dir });
    const html = await fetch(`${h.base}/`, { headers: { accept: "text/html" } });

    expect(html.status).toBe(200);
    expect(await html.text()).toContain("Kafka Nexus");
    expect((await fetch(`${h.base}/assets/app.js`)).status).toBe(200);
  });

  it("fails fast when NEXUS_WEB_DIR has no index.html", async () => {
    await expect(startDaemon({ NEXUS_WEB_DIR: "/definitely/not/here" })).rejects.toThrow(/index\.html/);
  });
});
