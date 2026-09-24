#!/usr/bin/env node
/**
 * EXTERNAL INFRASTRUCTURE VALIDATION: exercises a running Kafka Nexus daemon against a REAL Kafka broker.
 * (Unit tests use an in-memory fake; this is the check that the real-broker semantics hold.)
 *
 *   docker compose -f docker-compose.dev.yml up -d
 *   pnpm build && (cd apps/daemon-server && node dist/main.js) &
 *   node .claude/tools/verify-daemon.mjs
 *
 * Env: NEXUS_URL (default http://127.0.0.1:4000), NEXUS_API_TOKEN, KAFKA_BROKERS (default localhost:9092).
 * Creates and deletes a throwaway topic named nexus-verify-<random>.
 */
import { createRequire } from "node:module";
import { randomBytes } from "node:crypto";

const require = createRequire(new URL("../../apps/daemon-server/package.json", import.meta.url));
const coreRequire = createRequire(new URL("../../packages/core/package.json", import.meta.url));
const { Kafka, logLevel } = coreRequire("kafkajs");
const { io } = require("socket.io-client");

const URL_ = process.env.NEXUS_URL ?? "http://127.0.0.1:4000";
const TOKEN = process.env.NEXUS_API_TOKEN;
const BROKERS = (process.env.KAFKA_BROKERS ?? "localhost:9092").split(",");
const topic = `nexus-verify-${randomBytes(3).toString("hex")}`;
const group = `nexus-verify-group-${randomBytes(3).toString("hex")}`;

const kafka = new Kafka({ clientId: "nexus-verify", brokers: BROKERS, logLevel: logLevel.NOTHING });
const admin = kafka.admin();
const results = [];
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const assert = (cond, msg) => {
  if (!cond) throw new Error(msg);
};
async function check(name, fn) {
  try {
    const detail = await fn();
    results.push({ name, ok: true });
    console.log(`  ✔ ${name}${detail ? ` — ${detail}` : ""}`);
  } catch (err) {
    results.push({ name, ok: false });
    console.log(`  ✘ ${name} — ${err.message}`);
  }
}
async function api(method, path, body) {
  const res = await fetch(`${URL_}/api${path}`, {
    method,
    headers: { "content-type": "application/json", ...(TOKEN ? { authorization: `Bearer ${TOKEN}` } : {}) },
    body: body ? JSON.stringify(body) : undefined,
  });
  return { status: res.status, body: await res.json() };
}
async function waitFor(fn, ms = 15000, what = "condition") {
  const start = Date.now();
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() - start > ms) throw new Error(`timed out waiting for ${what}`);
    await sleep(250);
  }
}

console.log(`Kafka Nexus daemon: ${URL_}   Kafka: ${BROKERS.join(",")}   topic: ${topic}`);
await admin.connect();
await admin.createTopics({
  waitForLeaders: true,
  topics: [
    {
      topic,
      numPartitions: 2,
      replicationFactor: 1,
      configEntries: [
        { name: "retention.ms", value: "86400000" },
        { name: "max.message.bytes", value: "2000000" },
      ],
    },
  ],
});
const producer = kafka.producer();
await producer.connect();
await producer.send({
  topic,
  messages: [0, 1, 2, 3].map((i) => ({
    key: `k${i}`,
    value: JSON.stringify({ i }),
    partition: i % 2,
    headers: { h: "v" },
  })),
});

try {
  await check("GET /health reports ok", async () => {
    const r = await api("GET", "/health");
    assert(r.body.data.status === "ok", `status=${r.body.data.status}`);
    return `${r.body.data.clusters.length} cluster(s)`;
  });

  await check("GET /clusters exposes no credentials", async () => {
    const r = await api("GET", "/clusters");
    assert(
      !/password|secret|key/i.test(JSON.stringify(r.body).replace(/clientId|bootstrap/gi, "")),
      "credential-like field present",
    );
  });

  await check("GET /topics lists the topic with leader/replicas/ISR", async () => {
    const r = await api("GET", "/topics");
    const t = r.body.data.find((x) => x.name === topic);
    assert(t, "topic missing");
    assert(
      t.partitionCount === 2 && t.partitions.every((p) => p.leader >= 0 && p.isr.length >= 1),
      "bad partition metadata",
    );
    return `${r.body.data.length} topics`;
  });

  await check("GET /topics/:name has real offsets", async () => {
    const r = await api("GET", `/topics/${topic}`);
    const total = r.body.data.partitions.reduce((n, p) => n + Number(p.messageCount), 0);
    assert(total === 4, `expected 4 records, saw ${total}`);
  });

  await check("GET configs returns overrides", async () => {
    const r = await api("GET", `/topics/${topic}/configs`);
    assert(r.body.data.overrides["retention.ms"] === "86400000", JSON.stringify(r.body.data.overrides));
  });

  await check("PATCH retention.ms preserves unrelated overrides (AlterConfigs replace trap)", async () => {
    const r = await api("PATCH", `/topics/${topic}/configs`, { configs: { "retention.ms": "172800000" } });
    assert(r.status === 200 && r.body.data.applied, `status ${r.status} ${JSON.stringify(r.body)}`);
    const o = r.body.data.configs.overrides;
    assert(o["retention.ms"] === "172800000", "retention not updated");
    assert(o["max.message.bytes"] === "2000000", "max.message.bytes override was wiped");
  });

  await check("PATCH refuses destructive change without confirmation, dry-run works", async () => {
    const denied = await api("PATCH", `/topics/${topic}/configs`, { configs: { "retention.ms": "60000" } });
    assert(denied.status === 409, `expected 409 got ${denied.status}`);
    const dry = await api("PATCH", `/topics/${topic}/configs`, {
      configs: { "retention.ms": "999999999" },
      dryRun: true,
    });
    assert(dry.status === 200 && dry.body.data.applied === false, JSON.stringify(dry.body));
    const cur = await api("GET", `/topics/${topic}/configs`);
    assert(cur.body.data.overrides["retention.ms"] === "172800000", "dry-run changed the topic");
  });

  await check("PATCH validates input and unknown topics", async () => {
    assert(
      (await api("PATCH", `/topics/${topic}/configs`, { configs: { "retention.ms": "abc" } })).status === 400,
      "bad value accepted",
    );
    assert((await api("GET", "/topics/does-not-exist-xyz/configs")).status === 404, "unknown topic not 404");
  });

  await check("Consumer group appears with correct lag", async () => {
    const consumer = kafka.consumer({ groupId: group });
    await consumer.connect();
    await consumer.subscribe({ topic, fromBeginning: true });
    let seen = 0;
    await consumer.run({
      autoCommit: false,
      eachMessage: async ({ topic: t, partition, message }) => {
        seen++;
        if (seen <= 2)
          await consumer.commitOffsets([{ topic: t, partition, offset: String(Number(message.offset) + 1) }]);
      },
    });
    await waitFor(() => seen >= 4, 20000, "consumer to read 4 records");
    await consumer.stop();
    await consumer.disconnect();
    const g = await waitFor(
      async () => {
        const r = await api("GET", `/consumer-groups/${group}`);
        return r.status === 200 && r.body.data.lag.partitions.length > 0 ? r.body.data : null;
      },
      10000,
      "group lag",
    );
    // Ground truth from the broker itself: log end offsets vs the group's committed offsets.
    const ends = await admin.fetchTopicOffsets(topic);
    const committed = new Map(
      (await admin.fetchOffsets({ groupId: group, topics: [topic] }))[0]?.partitions.map((p) => [
        p.partition,
        Number(p.offset),
      ]) ?? [],
    );
    const expected = ends.reduce(
      (n, e) =>
        n +
        Math.max(
          0,
          Number(e.high) - (committed.get(e.partition) >= 0 ? committed.get(e.partition) : Number(e.low)),
        ),
      0,
    );
    assert(g.lag.partitions.length === 2, `expected both partitions, saw ${g.lag.partitions.length}`);
    console.log(
      "      committed(from broker):",
      JSON.stringify([...committed]),
      "daemon:",
      JSON.stringify(g.lag.partitions.map((p) => [p.partition, p.committedOffset, p.logEndOffset, p.lag])),
    );
    assert(g.lag.totalLag === expected, `lag ${g.lag.totalLag} != broker-derived ${expected}`);
    return `total lag ${g.lag.totalLag} across ${g.lag.partitions.length} partitions`;
  });

  await check(
    "WebSocket: tail streams messages (last-N) and cleans up its consumer group on disconnect",
    async () => {
      const socket = io(`${URL_}/ws`, { transports: ["websocket"], auth: { token: TOKEN } });
      await new Promise((res, rej) => {
        socket.once("connect", res);
        socket.once("connect_error", rej);
      });
      const got = [];
      socket.on("topic.message", (e) => got.push(e.message));
      const ack = await new Promise((r) =>
        socket.emit("topic.subscribe", { topic, start: { type: "last", count: 5 } }, r),
      );
      assert(ack.ok, JSON.stringify(ack));
      await waitFor(() => got.length >= 4, 20000, "4 replayed messages");
      await producer.send({ topic, messages: [{ key: "live", value: "fresh" }] });
      await waitFor(() => got.some((m) => m.key?.data === "live"), 20000, "live message");
      assert(got[0].valueFormat && got[0].offset !== undefined, "payload shape");
      const tailGroups = async () =>
        (await admin.listGroups()).groups.filter((g) => g.groupId.startsWith("kafka-nexus-tail-"));
      assert((await tailGroups()).length >= 1, "no ephemeral tail group observed while streaming");
      socket.close();
      await waitFor(async () => (await tailGroups()).length === 0, 20000, "ephemeral tail group deletion");
      return `${got.length} messages`;
    },
  );
} finally {
  await producer.disconnect().catch(() => {});
  await admin.deleteGroups([group]).catch(() => {});
  await admin.deleteTopics({ topics: [topic] }).catch(() => {});
  await admin.disconnect().catch(() => {});
}

const failed = results.filter((r) => !r.ok);
console.log(`\n${results.length - failed.length}/${results.length} checks passed against a real broker`);
process.exit(failed.length ? 1 : 0);
