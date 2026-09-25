import { createHash } from "node:crypto";
import { mkdtempSync, readFileSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { MetricsCollector } from "../src/metrics/collector.service";
import { AuditService } from "../src/audit/audit.service";
import { TailJanitor } from "../src/kafka/tail-janitor.service";
import { collect, emitAck, startDaemon, waitFor, type TestHarness } from "./helpers";

let h: TestHarness;

afterEach(() => h?.close());

const hash = (t: string) => `sha256:${createHash("sha256").update(t).digest("hex")}`;

const TOKENS = {
  viewer: "viewer-token-aaaaaaaaaaaa",
  operator: "operator-token-bbbbbbbbbb",
  admin: "admin-token-cccccccccccc",
};

const USERS = JSON.stringify([
  { name: "vera", role: "viewer", tokenHash: hash(TOKENS.viewer) },
  { name: "omar", role: "operator", tokenHash: hash(TOKENS.operator) },
  { name: "alice", role: "admin", tokenHash: hash(TOKENS.admin) },
]);

const as = (role: keyof typeof TOKENS) => ({ authorization: `Bearer ${TOKENS[role]}` });

type Res = { status: number; body: any };

const del = (path: string, body: unknown, headers: Record<string, string> = {}): Promise<Res> =>
  fetch(`${h.base}${path}`, {
    method: "DELETE",
    headers: { "content-type": "application/json", ...headers },
    body: JSON.stringify(body),
  }).then(async (r) => ({ status: r.status, body: (await r.json()) as any }));

const post = (path: string, body: unknown, headers: Record<string, string> = {}): Promise<Res> =>
  fetch(`${h.base}${path}`, {
    method: "POST",
    headers: { "content-type": "application/json", ...headers },
    body: JSON.stringify(body),
  }).then(async (r) => ({ status: r.status, body: (await r.json()) as any }));

describe("roles (viewer / operator / admin)", () => {
  it("enforces the role matrix and identifies the caller", async () => {
    h = await startDaemon({ NEXUS_USERS: USERS }, (c) =>
      c.addTopic("orders", { configs: { "max.message.bytes": "2000000" } }),
    );
    expect((await h.get("/api/topics")).status).toBe(401);
    expect((await h.get("/api/topics", { authorization: "Bearer nope-nope-nope-nope-nope" })).status).toBe(
      401,
    );

    for (const role of ["viewer", "operator", "admin"] as const)
      expect((await h.get("/api/topics", as(role))).status).toBe(200);

    expect((await h.get("/api/me", as("operator"))).body.data).toMatchObject({
      name: "omar",
      role: "operator",
      authRequired: true,
      readOnly: false,
    });

    const cfg = { configs: { "segment.ms": "600000" } };
    const viewerPatch = await h.patch("/api/topics/orders/configs", cfg, as("viewer"));

    expect(viewerPatch.status).toBe(403);
    expect(viewerPatch.body.error).toMatchObject({
      code: "FORBIDDEN",
      details: { required: "operator", actual: "viewer" },
    });
    expect((await h.patch("/api/topics/orders/configs", cfg, as("operator"))).status).toBe(200);

    expect((await post("/api/topics/orders/messages", { value: "x" }, as("viewer"))).status).toBe(403);
    expect((await post("/api/topics/orders/messages", { value: "x" }, as("operator"))).status).toBe(201);

    expect((await post("/api/topics", { name: "new-topic" }, as("operator"))).status).toBe(403);
    expect((await del("/api/topics/orders", { confirmName: "orders" }, as("operator"))).status).toBe(403);
    expect((await h.get("/api/acls", as("operator"))).status).toBe(403);
    expect((await h.get("/api/audit", as("operator"))).status).toBe(403);
    expect((await post("/api/topics", { name: "new-topic" }, as("admin"))).status).toBe(201);
    expect((await h.get("/api/acls", as("admin"))).status).toBe(200);
  });

  it("the legacy shared token is an admin; open mode is anonymous admin", async () => {
    h = await startDaemon({ NEXUS_API_TOKEN: "shared-token-1234567890" });
    expect(
      (await h.get("/api/me", { authorization: "Bearer shared-token-1234567890" })).body.data,
    ).toMatchObject({ name: "shared-token", role: "admin" });
    await h.close();
    h = await startDaemon({});
    expect((await h.get("/api/me")).body.data).toMatchObject({
      name: "anonymous",
      role: "admin",
      authRequired: false,
    });
  });

  it("rejects sockets without a valid token and lets every role stream", async () => {
    h = await startDaemon({ NEXUS_USERS: USERS }, (c) => c.addTopic("t"));
    await expect(h.connect()).rejects.toThrow(/UNAUTHORIZED/);
    const s = await h.connect({ token: TOKENS.viewer });

    expect((await emitAck(s, "topic.subscribe", { topic: "t" })).ok).toBe(true);
  });
});

describe("read-only mode", () => {
  it("refuses every mutation, even for admins, but serves reads", async () => {
    h = await startDaemon({ NEXUS_READ_ONLY: "true" }, (c) => c.addTopic("orders"));
    expect((await h.get("/api/topics")).status).toBe(200);
    expect((await h.get("/api/me")).body.data.readOnly).toBe(true);

    for (const r of [
      await h.patch("/api/topics/orders/configs", { configs: { "segment.ms": "600000" } }),
      await post("/api/topics/orders/messages", { value: "x" }),
      await post("/api/topics", { name: "x" }),
      await del("/api/topics/orders", { confirmName: "orders" }),
    ]) {
      expect(r.status).toBe(403);
      expect(r.body.error.code).toBe("READ_ONLY");
    }

    expect(h.cluster.topics.has("orders")).toBe(true);
    expect(h.cluster.produced).toHaveLength(0);
  });
});

describe("audit log", () => {
  it("records ok / error / denied outcomes without message contents, in memory and on disk", async () => {
    const file = join(mkdtempSync(join(tmpdir(), "nexus-audit-")), "audit.jsonl");

    h = await startDaemon({ NEXUS_USERS: USERS, NEXUS_AUDIT_LOG_FILE: file }, (c) => c.addTopic("orders"));
    await post("/api/topics/orders/messages", { key: "k", value: "TOP-SECRET-PAYLOAD" }, as("operator"));
    await post("/api/topics/ghost/messages", { value: "x" }, as("operator")); // error
    await post("/api/topics/orders/messages", { value: "x" }, as("viewer")); // denied
    await h.patch("/api/topics/orders/configs", { configs: { "retention.ms": "100000" } }, as("operator")); // needs confirmation → error
    await h.app.get(AuditService).flush();

    const list = (await h.get("/api/audit", as("admin"))).body.data as Array<Record<string, any>>;
    const byOutcome = (o: string) => list.filter((e) => e.outcome === o).map((e) => e.action);

    expect(byOutcome("ok")).toContain("message.produce");
    expect(byOutcome("error")).toEqual(expect.arrayContaining(["message.produce", "topic.config.update"]));
    expect(byOutcome("denied")).toHaveLength(1);
    const produce = list.find((e) => e.action === "message.produce" && e.outcome === "ok")!;

    expect(produce).toMatchObject({
      actor: "omar",
      role: "operator",
      cluster: "default",
      target: "orders",
      details: { hasKey: true, tombstone: false },
    });
    const cfg = list.find((e) => e.action === "topic.config.update")!;

    expect(cfg.details).toMatchObject({
      set: ["retention.ms"],
      code: "DESTRUCTIVE_CHANGE_REQUIRES_CONFIRMATION",
    });

    const onDisk = readFileSync(file, "utf8");

    expect(onDisk.trim().split("\n").length).toBe(list.length);
    expect(onDisk + JSON.stringify(list)).not.toContain("TOP-SECRET-PAYLOAD");
    expect(statSync(file).mode & 0o077).toBe(0); // owner-only permissions
  });
});

describe("topic lifecycle over REST", () => {
  it("creates, rejects duplicates, adds partitions and deletes with confirmation", async () => {
    h = await startDaemon({});

    const created = await post("/api/topics", {
      name: "events",
      partitions: 2,
      configs: { "retention.ms": "86400000" },
    });

    expect(created.status).toBe(201);
    expect(created.body.data).toMatchObject({ name: "events", partitionCount: 2 });
    expect((await post("/api/topics", { name: "events" })).body.error.code).toBe("TOPIC_ALREADY_EXISTS");
    expect((await post("/api/topics", { name: "bad name" })).status).toBe(400);
    expect((await post("/api/topics", { name: "big", replicationFactor: 3 })).body.error.code).toBe(
      "INVALID_CONFIGURATION",
    );

    expect((await post("/api/topics/events/partitions", { totalCount: 5 })).body.data.partitionCount).toBe(5);
    expect((await post("/api/topics/events/partitions", { totalCount: 4 })).status).toBe(400);

    const noConfirm = await del("/api/topics/events", { confirmName: "nope" });

    expect(noConfirm.status).toBe(409);
    expect(noConfirm.body.error.code).toBe("DESTRUCTIVE_CHANGE_REQUIRES_CONFIRMATION");
    expect(h.cluster.topics.has("events")).toBe(true);
    expect((await del("/api/topics/events", { confirmName: "events" })).body.data).toEqual({
      deleted: "events",
    });
    expect(h.cluster.topics.has("events")).toBe(false);
    expect((await del("/api/topics/__consumer_offsets", { confirmName: "__consumer_offsets" })).status).toBe(
      400,
    );
  });

  it("resets an override via PATCH { reset }", async () => {
    h = await startDaemon({}, (c) =>
      c.addTopic("t", { configs: { "segment.ms": "600000", "max.message.bytes": "2000000" } }),
    );
    const r = await h.patch("/api/topics/t/configs", { reset: ["segment.ms"] });

    expect(r.body.data.changes).toEqual([{ key: "segment.ms", from: "600000", to: null }]);
    expect(r.body.data.configs.overrides).toEqual({ "max.message.bytes": "2000000" });
  });

  it("reassigns partitions and lists in-progress reassignments", async () => {
    h = await startDaemon({}, (c) => {
      c.brokers = [1, 2, 3].map((n) => ({ nodeId: n, host: `b${n}`, port: 9092 }));
      c.addTopic("t", { partitions: 2 });
      c.reassigning = [
        { topic: "t", partitionIndex: 0, replicas: [1, 2], addingReplicas: [2], removingReplicas: [] },
      ];
    });

    const ok = await post("/api/topics/t/reassignments", {
      partitions: [{ partition: 1, replicas: [2, 3] }],
    });

    expect(ok.status).toBe(202);
    expect((await h.get("/api/topics/t")).body.data.partitions[1].replicas).toEqual([2, 3]);
    expect(
      (await post("/api/topics/t/reassignments", { partitions: [{ partition: 1, replicas: [9] }] })).status,
    ).toBe(400);
    expect((await h.get("/api/topics/t/reassignments")).body.data).toHaveLength(1);
    expect((await h.get("/api/reassignments")).body.data).toHaveLength(1);
  });
});

describe("producing over REST", () => {
  it("produces text, base64 and tombstones; validates; and streams to WebSocket clients", async () => {
    h = await startDaemon({}, (c) => c.addTopic("orders", { partitions: 2 }));
    const s = await h.connect();
    const got = collect(s, "topic.message");

    await emitAck(s, "topic.subscribe", { topic: "orders" });
    await waitFor(() => h.cluster.consumers.size === 1);
    await new Promise((r) => setTimeout(r, 30));

    const r = await post("/api/topics/orders/messages", {
      key: "k1",
      value: '{"id":1}',
      headers: { trace: "abc" },
      partition: 1,
    });

    expect(r.status).toBe(201);
    expect(r.body.data).toMatchObject({ topic: "orders", partition: 1, offset: "0" });
    await waitFor(() => got.length === 1);
    expect(got[0].message).toMatchObject({
      partition: 1,
      key: { data: "k1" },
      valueFormat: "json",
      headers: [{ key: "trace", value: { data: "abc" } }],
    });

    await post("/api/topics/orders/messages", {
      value: Buffer.from([0xff, 0xfe, 3]).toString("base64"),
      encoding: "base64",
      partition: 0,
    });
    await post("/api/topics/orders/messages", { key: "gone", value: null, partition: 0 });
    await waitFor(() => got.length === 3);
    expect(got[1].message.valueFormat).toBe("binary");
    expect(got[2].message).toMatchObject({ value: null, valueFormat: "empty" });

    expect((await post("/api/topics/orders/messages", {})).status).toBe(400);
    expect((await post("/api/topics/orders/messages", { value: "x", encoding: "hex" })).status).toBe(400);
    expect((await post("/api/topics/ghost/messages", { value: "x" })).status).toBe(404);
    expect((await post("/api/topics/bad%20name/messages", { value: "x" })).body.error.code).toBe(
      "INVALID_TOPIC",
    );
  });
});

describe("ACLs over REST", () => {
  const acl = {
    resourceType: "topic",
    resourceName: "orders",
    principal: "User:alice",
    operation: "read",
    permission: "allow",
  };

  it("creates, lists with filters, deletes; NOT_SUPPORTED without an authorizer", async () => {
    h = await startDaemon({});
    expect((await post("/api/acls", acl)).status).toBe(201);
    expect((await post("/api/acls", { ...acl, principal: "bob" })).status).toBe(400);
    expect((await h.get("/api/acls")).body.data).toEqual([{ ...acl, patternType: "literal", host: "*" }]);
    expect((await h.get("/api/acls?principal=User:nobody")).body.data).toEqual([]);
    expect((await del("/api/acls", acl)).body.data).toEqual({ deleted: 1 });
    h.cluster.aclsEnabled = false;
    const r = await h.get("/api/acls");

    expect(r.status).toBe(501);
    expect(r.body.error.code).toBe("NOT_SUPPORTED");
  });
});

describe("history and Prometheus metrics", () => {
  it("samples lag and throughput into bounded history", async () => {
    h = await startDaemon({ NEXUS_METRICS_INTERVAL_MS: "0", NEXUS_METRICS_RETENTION_POINTS: "10" }, (c) => {
      c.addTopic("orders");
      c.addGroup("billing", { members: [] });
      c.commit("billing", "orders", 0, 0);
    });
    const collector = h.app.get(MetricsCollector);

    expect((await h.get("/api/metrics/lag?group=billing")).body.data.points).toEqual([]);
    await collector.collectOnce();

    for (let i = 0; i < 20; i++) h.cluster.produce("orders", 0, { value: "x" });

    await new Promise((r) => setTimeout(r, 15));
    await collector.collectOnce();
    const lag = (await h.get("/api/metrics/lag?group=billing")).body.data;

    expect(lag.points.map((p: { value: number }) => p.value)).toEqual([0, 20]);
    const thr = (await h.get("/api/metrics/throughput?topic=orders")).body.data;

    expect(thr.points).toHaveLength(1);
    expect(thr.points[0].value).toBeGreaterThan(0);

    for (let i = 0; i < 30; i++) await collector.collectOnce();

    expect((await h.get("/api/metrics/lag?group=billing")).body.data.points.length).toBeLessThanOrEqual(10);
    expect((await h.get("/api/metrics/lag?group=bad group")).status).toBe(400);
    expect((await h.get("/api/metrics/lag?group=x&cluster=nope")).status).toBe(404);
  });

  it("does not track kafka-nexus tail groups", async () => {
    h = await startDaemon({ NEXUS_METRICS_INTERVAL_MS: "0" }, (c) => {
      c.addTopic("t");
      c.addGroup("kafka-nexus-tail-abc");
      c.addGroup("real");
      c.commit("real", "t", 0, 0);
    });
    await h.app.get(MetricsCollector).collectOnce();
    const snap = h.app.get(MetricsCollector).snapshot("default")!;

    expect(Object.keys(snap.groupLag)).toEqual(["real"]);
  });

  it("serves Prometheus text exposition at /metrics behind the same auth", async () => {
    h = await startDaemon({ NEXUS_USERS: USERS, NEXUS_METRICS_INTERVAL_MS: "0" }, (c) => {
      c.addTopic("orders");
      c.addGroup("billing");
      c.commit("billing", "orders", 0, 0);
      c.produce("orders", 0, { value: "x" });
    });
    expect((await fetch(`${h.base}/metrics`)).status).toBe(401);
    await h.app.get(MetricsCollector).collectOnce();
    const res = await fetch(`${h.base}/metrics`, { headers: as("viewer") });

    expect(res.status).toBe(200);
    expect(res.headers.get("content-type")).toMatch(/text\/plain/);
    const text = await res.text();

    expect(text).toContain("# TYPE kafka_nexus_up gauge");
    expect(text).toContain('kafka_nexus_cluster_up{cluster="default"} 1');
    expect(text).toContain('kafka_nexus_cluster_brokers{cluster="default"} 1');
    expect(text).toContain('kafka_nexus_consumer_group_lag{cluster="default",group="billing"} 1');
    expect(text).toContain('kafka_nexus_tail_streams_active{cluster="default"} 0');
    expect(text).not.toMatch(/password|secret|token/i);
    // history endpoints still live under /api
    expect((await h.get("/api/metrics/lag?group=billing", as("viewer"))).status).toBe(200);
  });
});

describe("tail group janitor", () => {
  it("removes orphaned tail groups left by a crashed daemon but never live streams or foreign groups", async () => {
    h = await startDaemon({ NEXUS_TAIL_SWEEP_INTERVAL_MS: "0" }, (c) => {
      c.addTopic("t");

      const empty = {
        state: "Empty",
        protocolType: "consumer",
        protocol: "",
        members: [],
        committed: new Map(),
      };

      c.groups.set("kafka-nexus-tail-crashed-daemon", { ...empty });
      c.groups.set("orders-consumer", { ...empty });
    });
    const s = await h.connect();

    await emitAck(s, "topic.subscribe", { topic: "t" });
    await waitFor(() => h.cluster.consumers.size === 1);
    const liveGroup = [...h.cluster.consumers][0]!.groupId;

    h.cluster.groups.set(liveGroup, {
      state: "Empty",
      protocolType: "consumer",
      protocol: "",
      members: [],
      committed: new Map(),
    });

    expect(await h.app.get(TailJanitor).sweepOnce()).toBe(1);
    expect([...h.cluster.groups.keys()].sort()).toEqual([liveGroup, "orders-consumer"].sort());
  });

  it("skips unreachable clusters without throwing", async () => {
    h = await startDaemon({ NEXUS_TAIL_SWEEP_INTERVAL_MS: "0" }, (c) => c.addTopic("t"));
    h.cluster.down = true;
    await expect(h.app.get(TailJanitor).sweepOnce()).resolves.toBe(0);
  });
});
