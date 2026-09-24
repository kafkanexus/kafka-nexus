#!/usr/bin/env node
/**
 * EXTERNAL INFRASTRUCTURE VALIDATION: exercises a running Kafka Nexus daemon against a REAL Kafka cluster.
 * (Unit tests use an in-memory fake broker; this proves real-broker semantics.)
 *
 *   docker compose -f docker-compose.dev.yml up -d
 *   pnpm build && (cd apps/daemon-server && node dist/main.js) &
 *   node .claude/tools/verify-daemon.mjs
 *
 * Daemon:   NEXUS_URL (default http://127.0.0.1:4000), NEXUS_API_TOKEN (admin token if auth is on)
 * Broker access for this script's own client (topic setup, ground truth):
 *   KAFKA_BROKERS (default localhost:9092), VERIFY_SECURITY (PLAINTEXT|SSL|SASL_PLAINTEXT|SASL_SSL),
 *   VERIFY_SASL_MECHANISM, VERIFY_SASL_USERNAME, VERIFY_SASL_PASSWORD, VERIFY_CA_FILE
 * Optional scenarios:
 *   VERIFY_RF=3          create topics with replication factor 3 and assert full ISR
 *   VERIFY_ACL=1         exercise the ACL endpoints (broker needs an authorizer)
 *   VERIFY_REGISTRY=url  register Avro/Protobuf/JSON schemas and assert decoded tails
 *   VERIFY_EXPECT_AUTHZ_FAILURE_USER / _PASSWORD  a SASL user WITHOUT permissions: asserts the daemon reports it
 *
 * Creates and deletes throwaway topics named nexus-verify-<random>.
 */
import { createRequire } from "node:module";
import { randomBytes } from "node:crypto";
import { readFileSync } from "node:fs";

const require = createRequire(new URL("../../apps/daemon-server/package.json", import.meta.url));
const coreRequire = createRequire(new URL("../../packages/core/package.json", import.meta.url));
const { Kafka, logLevel } = coreRequire("kafkajs");
const { io } = require("socket.io-client");

const URL_ = process.env.NEXUS_URL ?? "http://127.0.0.1:4000";
const TOKEN = process.env.NEXUS_API_TOKEN;
const BROKERS = (process.env.KAFKA_BROKERS ?? "localhost:9092").split(",");
const RF = Number(process.env.VERIFY_RF ?? 1);
const REGISTRY = process.env.VERIFY_REGISTRY;
const sfx = randomBytes(3).toString("hex");
const topic = `nexus-verify-${sfx}`;
const group = `nexus-verify-group-${sfx}`;

const security = process.env.VERIFY_SECURITY ?? "PLAINTEXT";
const kafka = new Kafka({
  clientId: "nexus-verify",
  brokers: BROKERS,
  logLevel: logLevel.NOTHING,
  ssl: security.endsWith("SSL")
    ? process.env.VERIFY_CA_FILE
      ? { ca: [readFileSync(process.env.VERIFY_CA_FILE, "utf8")] }
      : true
    : undefined,
  sasl: security.startsWith("SASL")
    ? {
        mechanism: process.env.VERIFY_SASL_MECHANISM ?? "scram-sha-512",
        username: process.env.VERIFY_SASL_USERNAME,
        password: process.env.VERIFY_SASL_PASSWORD,
      }
    : undefined,
});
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
  return { status: res.status, body: await res.json().catch(() => null) };
}
async function waitFor(fn, ms = 20000, what = "condition") {
  const start = Date.now();
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() - start > ms) throw new Error(`timed out waiting for ${what}`);
    await sleep(250);
  }
}
async function tail(params, { count, timeout = 25000, setup } = {}) {
  const socket = io(`${URL_}/ws`, { transports: ["websocket"], auth: { token: TOKEN } });
  await new Promise((res, rej) => {
    socket.once("connect", res);
    socket.once("connect_error", rej);
  });
  const got = [];
  socket.on("topic.message", (e) => got.push(e.message));
  const errors = [];
  socket.on("nexus.error", (e) => errors.push(e.error));
  const ack = await new Promise((r) => socket.emit("topic.subscribe", params, r));
  assert(ack.ok, `subscribe failed: ${JSON.stringify(ack)}`);
  if (setup) await setup();
  try {
    await waitFor(() => got.length >= count || errors.length, timeout, `${count} messages`);
    if (errors.length && got.length < count) throw new Error(`stream error: ${JSON.stringify(errors[0])}`);
  } finally {
    socket.close();
  }
  return got;
}

/**
 * Creates topics and waits until every partition has a leader. KafkaJS's own `waitForLeaders` throws
 * UNKNOWN_TOPIC_OR_PARTITION on multi-broker clusters when another broker hasn't heard of the topic yet
 * (eventual metadata propagation), so poll ourselves and tolerate that.
 */
async function createTopicsReady(topics) {
  await admin.createTopics({ waitForLeaders: false, topics });
  for (const { topic: name, numPartitions } of topics) {
    await waitFor(
      async () => {
        try {
          const [meta] = (await admin.fetchTopicMetadata({ topics: [name] })).topics;
          return (
            meta &&
            meta.partitions.length >= numPartitions &&
            meta.partitions.every((p) => p.leader >= 0 && p.isr.length >= 1)
          );
        } catch {
          return false; // not visible on the broker we asked yet
        }
      },
      60000,
      `topic ${name} to have leaders`,
    );
  }
}

console.log(
  `Kafka Nexus daemon: ${URL_}   Kafka: ${BROKERS.join(",")} (${security})   RF=${RF}   topic: ${topic}`,
);
await admin.connect();
await createTopicsReady([
  {
    topic,
    numPartitions: 2,
    replicationFactor: RF,
    configEntries: [
      { name: "retention.ms", value: "86400000" },
      { name: "max.message.bytes", value: "2000000" },
    ],
  },
]);
// Idempotent: a retried send on a multi-broker cluster must not duplicate records and skew the offset checks.
const producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1 });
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
const extraTopics = [];

try {
  await check("GET /health reports ok", async () => {
    const r = await api("GET", "/health");
    assert(
      r.body.data.status === "ok",
      `status=${r.body.data.status} ${JSON.stringify(r.body.data.clusters)}`,
    );
    return `${r.body.data.clusters.length} cluster(s)`;
  });

  await check("GET /me + /clusters expose no credentials", async () => {
    const me = await api("GET", "/me");
    assert(me.status === 200 && me.body.data.role, "no role");
    const r = await api("GET", "/clusters");
    assert(
      !/password|secret|clientSecret|secretAccessKey/i.test(JSON.stringify(r.body)),
      "credential-like field present",
    );
    return `role=${me.body.data.role}`;
  });

  await check("GET /clusters/:id/status reports every broker", async () => {
    const id = (await api("GET", "/clusters")).body.data[0].id;
    const s = (await api("GET", `/clusters/${id}/status`)).body.data;
    assert(s.state === "connected" || s.state === "degraded", `state=${s.state} ${JSON.stringify(s.error)}`);
    const real = (await admin.describeCluster()).brokers.length;
    assert(s.brokers.length === real, `daemon sees ${s.brokers.length} brokers, cluster has ${real}`);
    return `${s.brokers.length} broker(s), controller ${s.controllerId}`;
  });

  await check("GET /topics lists the topic with leader/replicas/ISR", async () => {
    const r = await api("GET", "/topics");
    const t = r.body.data.find((x) => x.name === topic);
    assert(t, "topic missing");
    assert(
      t.partitionCount === 2 && t.partitions.every((p) => p.leader >= 0 && p.replicas.length === RF),
      "bad partition metadata",
    );
    if (RF > 1)
      assert(
        t.partitions.every((p) => p.isr.length === RF) && t.underReplicatedPartitions === 0,
        `ISR not full: ${JSON.stringify(t.partitions.map((p) => p.isr))}`,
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

  await check(
    "PATCH refuses destructive change without confirmation; dry-run works; reset restores the default",
    async () => {
      const denied = await api("PATCH", `/topics/${topic}/configs`, { configs: { "retention.ms": "60000" } });
      assert(denied.status === 409, `expected 409 got ${denied.status}`);
      const dry = await api("PATCH", `/topics/${topic}/configs`, {
        configs: { "retention.ms": "999999999" },
        dryRun: true,
      });
      assert(dry.status === 200 && dry.body.data.applied === false, JSON.stringify(dry.body));
      // Config reads can lag on multi-broker clusters: poll until the earlier real change is visible, and make
      // sure the dry-run value never shows up.
      let seen = "";
      await waitFor(
        async () => {
          seen = (await api("GET", `/topics/${topic}/configs`)).body.data.overrides["retention.ms"];
          assert(seen !== "999999999", "dry-run changed the topic");
          return seen === "172800000";
        },
        20000,
        `retention.ms to read 172800000 (last saw ${seen})`,
      );
      const reset = await api("PATCH", `/topics/${topic}/configs`, { reset: ["max.message.bytes"] });
      assert(
        reset.status === 200 && !("max.message.bytes" in reset.body.data.configs.overrides),
        JSON.stringify(reset.body),
      );
      assert(
        reset.body.data.configs.overrides["retention.ms"] === "172800000",
        "reset clobbered another override",
      );
    },
  );

  await check("PATCH validates input and unknown topics", async () => {
    assert(
      (await api("PATCH", `/topics/${topic}/configs`, { configs: { "retention.ms": "abc" } })).status === 400,
      "bad value accepted",
    );
    assert((await api("GET", "/topics/does-not-exist-xyz/configs")).status === 404, "unknown topic not 404");
  });

  await check("Consumer group appears with correct lag (incl. uncommitted partitions)", async () => {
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
    await waitFor(() => seen >= 4, 30000, "consumer to read 4 records");
    await consumer.stop();
    await consumer.disconnect();
    const g = await waitFor(
      async () => {
        const r = await api("GET", `/consumer-groups/${group}`);
        return r.status === 200 && r.body.data.lag.partitions.length > 0 ? r.body.data : null;
      },
      15000,
      "group lag",
    );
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
    assert(g.lag.totalLag === expected, `lag ${g.lag.totalLag} != broker-derived ${expected}`);
    return `total lag ${g.lag.totalLag}`;
  });

  await check(
    "WebSocket tail: last-N replay + live message; ephemeral consumer group is cleaned up",
    async () => {
      const tailGroups = async () =>
        new Set(
          (await admin.listGroups()).groups
            .map((g) => g.groupId)
            .filter((id) => id.startsWith("kafka-nexus-tail-")),
        );
      const preexisting = await tailGroups(); // leftovers from other runs are not this check's business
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
      await waitFor(() => got.length >= 4, 30000, "4 replayed messages");
      await producer.send({ topic, messages: [{ key: "live", value: "fresh" }] });
      await waitFor(() => got.some((m) => m.key?.data === "live"), 30000, "live message");
      const mine = [...(await tailGroups())].filter((id) => !preexisting.has(id));
      assert(mine.length >= 1, "no new ephemeral tail group observed while streaming");
      socket.close();
      await waitFor(
        async () => {
          const now = await tailGroups();
          return mine.every((id) => !now.has(id));
        },
        30000,
        "this stream's ephemeral tail group to be deleted",
      );
      return `${got.length} messages`;
    },
  );

  await check(
    "Produce over REST: text + tombstone + headers land with the right partition/offset",
    async () => {
      const t = `${topic}-p`;
      extraTopics.push(t);
      const created = await api("POST", "/topics", { name: t, partitions: 2, replicationFactor: RF });
      assert(created.status === 201, `create: ${created.status} ${JSON.stringify(created.body)}`);
      const r = await api("POST", `/topics/${t}/messages`, {
        key: "k",
        value: '{"hello":"world"}',
        headers: { trace: "abc" },
        partition: 1,
      });
      assert(
        r.status === 201 && r.body.data.partition === 1 && r.body.data.offset === "0",
        JSON.stringify(r.body),
      );
      await api("POST", `/topics/${t}/messages`, { key: "gone", value: null, partition: 1 });
      const got = await tail({ topic: t, partition: 1, start: { type: "earliest" } }, { count: 2 });
      assert(
        got[0].value.data === '{"hello":"world"}' && got[0].headers[0].key === "trace",
        JSON.stringify(got[0]),
      );
      assert(got[1].value === null && got[1].key.data === "gone", "tombstone lost");
    },
  );

  await check(
    "Topic lifecycle: partitions increase, duplicate create, delete needs confirmation",
    async () => {
      const t = `${topic}-p`;
      assert(
        (await api("POST", "/topics", { name: t })).body.error.code === "TOPIC_ALREADY_EXISTS",
        "duplicate not rejected",
      );
      const inc = await api("POST", `/topics/${t}/partitions`, { totalCount: 4 });
      assert(inc.status === 201 && inc.body.data.partitionCount === 4, JSON.stringify(inc.body));
      assert(
        (await api("DELETE", `/topics/${t}`, { confirmName: "nope" })).status === 409,
        "delete without confirmation allowed",
      );
      const del = await api("DELETE", `/topics/${t}`, { confirmName: t });
      assert(del.status === 200, JSON.stringify(del.body));
      await waitFor(async () => !(await admin.listTopics()).includes(t), 20000, "topic deletion");
      extraTopics.pop();
    },
  );

  await check("The shared admin client survives a deleted topic (offset-poisoning regression)", async () => {
    assert((await api("GET", `/topics/${topic}`)).status === 200, "topic read after a deletion failed");
    assert((await api("GET", "/topics/ghost-topic-xyz")).status === 404, "unknown topic not 404");
    assert((await api("GET", `/topics/${topic}`)).status === 200, "topic read after a 404 failed");
  });

  await check("Audit log records the mutations above (admin)", async () => {
    const me = (await api("GET", "/me")).body.data;
    if (me.role !== "admin") return "skipped (not admin)";
    const a = await api("GET", "/audit?limit=200");
    const actions = new Set(a.body.data.map((e) => e.action));
    for (const need of ["topic.create", "message.produce", "topic.delete", "topic.config.update"])
      assert(actions.has(need), `missing ${need}`);
    assert(!JSON.stringify(a.body).includes("hello"), "message contents leaked into the audit log");
  });

  await check("Prometheus /metrics reports the cluster", async () => {
    const res = await fetch(`${URL_}/metrics`, {
      headers: TOKEN ? { authorization: `Bearer ${TOKEN}` } : {},
    });
    const text = await res.text();
    assert(
      res.status === 200 && /kafka_nexus_cluster_up\{cluster="[^"]+"\} 1/.test(text),
      text.slice(0, 200),
    );
  });

  if (RF > 1) {
    await check(
      `Replication: RF=${RF} topic has full ISR, partition reassignment moves replicas`,
      async () => {
        const t = `${topic}-r`;
        extraTopics.push(t);
        const created = await api("POST", "/topics", { name: t, partitions: 1, replicationFactor: RF });
        assert(created.status === 201, JSON.stringify(created.body));
        const brokers = (await admin.describeCluster()).brokers.map((b) => b.nodeId).sort();
        const before = (await api("GET", `/topics/${t}`)).body.data.partitions[0];
        const target = brokers
          .filter((b) => !before.replicas.includes(b))
          .concat(before.replicas)
          .slice(0, RF)
          .reverse();
        const r = await api("POST", `/topics/${t}/reassignments`, {
          partitions: [{ partition: 0, replicas: target }],
        });
        assert(r.status === 202, JSON.stringify(r.body));
        const after = await waitFor(
          async () => {
            const p = (await api("GET", `/topics/${t}`)).body.data.partitions[0];
            return JSON.stringify(p.replicas) === JSON.stringify(target) && p.isr.length === RF ? p : null;
          },
          60000,
          "reassignment to complete",
        );
        return `replicas ${before.replicas} → ${after.replicas}`;
      },
    );
  }

  if (RF > 1 && process.env.VERIFY_STOP_CONTAINER) {
    await check(
      `Broker outage: stopping ${process.env.VERIFY_STOP_CONTAINER} shows under-replicated partitions, restarting heals them`,
      async () => {
        const { execSync } = await import("node:child_process");
        const t = `${topic}-outage`;
        extraTopics.push(t);
        assert(
          (await api("POST", "/topics", { name: t, partitions: 3, replicationFactor: RF })).status === 201,
          "create failed",
        );
        await waitFor(
          async () => (await api("GET", `/topics/${t}`)).body.data.underReplicatedPartitions === 0,
          30000,
          "full ISR",
        );
        execSync(`docker stop ${process.env.VERIFY_STOP_CONTAINER}`, { stdio: "ignore" });
        try {
          const urp = await waitFor(
            async () => {
              const r = await api("GET", `/topics/${t}`);
              return r.status === 200 && r.body.data.underReplicatedPartitions > 0
                ? r.body.data.underReplicatedPartitions
                : null;
            },
            90000,
            "under-replicated partitions to appear",
          );
          const before = (await admin.describeCluster()).brokers.length;
          const status = await waitFor(
            async () => {
              const id = (await api("GET", "/clusters")).body.data[0].id;
              const s = (await api("GET", `/clusters/${id}/status`)).body.data;
              return s.brokers.length < RF ? s : null;
            },
            90000,
            "the daemon to report a missing broker",
          );
          console.log(
            `      outage seen: ${urp} under-replicated partition(s), daemon reports ${status.brokers.length}/${before + 0 || RF} brokers, state=${status.state}`,
          );
        } finally {
          execSync(`docker start ${process.env.VERIFY_STOP_CONTAINER}`, { stdio: "ignore" });
        }
        await waitFor(
          async () => (await api("GET", `/topics/${t}`)).body.data.underReplicatedPartitions === 0,
          120000,
          "ISR to heal after the broker returned",
        );
      },
    );
  }

  if (process.env.VERIFY_ACL === "1") {
    await check("ACLs: create → list → delete against the real authorizer", async () => {
      const acl = {
        resourceType: "topic",
        resourceName: `${topic}-acl`,
        principal: "User:nexus-verify",
        operation: "read",
        permission: "allow",
      };
      const c = await api("POST", "/acls", acl);
      assert(c.status === 201, JSON.stringify(c.body));
      const l = await api("GET", `/acls?resourceName=${acl.resourceName}`);
      assert(
        l.body.data.some(
          (a) => a.principal === acl.principal && a.operation === "read" && a.permission === "allow",
        ),
        JSON.stringify(l.body),
      );
      const d = await api("DELETE", "/acls", acl);
      assert(d.body.data.deleted === 1, JSON.stringify(d.body));
      assert(
        (await api("GET", `/acls?resourceName=${acl.resourceName}`)).body.data.length === 0,
        "ACL still present",
      );
    });
  }

  if (REGISTRY) {
    await check("Schema Registry: Avro, Protobuf and JSON Schema values are decoded in tails", async () => {
      const avro = coreRequire("avsc");
      const protobuf = coreRequire("protobufjs");
      const reg = async (subject, body) => {
        const r = await fetch(`${REGISTRY}/subjects/${subject}/versions`, {
          method: "POST",
          headers: { "content-type": "application/vnd.schemaregistry.v1+json" },
          body: JSON.stringify(body),
        });
        if (!r.ok) throw new Error(`register ${subject}: ${r.status} ${await r.text()}`);
        return (await r.json()).id;
      };
      const frame = (id, ...parts) => {
        const h = Buffer.alloc(5);
        h.writeUInt32BE(id, 1);
        return Buffer.concat([h, ...parts]);
      };
      const avroSchema = {
        type: "record",
        name: "User",
        fields: [
          { name: "name", type: "string" },
          { name: "age", type: "int" },
        ],
      };
      const avroId = await reg(`${topic}-avro-value`, { schema: JSON.stringify(avroSchema) });
      const proto = 'syntax = "proto3"; package shop; message Order { string id = 1; int64 total = 2; }';
      const protoId = await reg(`${topic}-proto-value`, { schemaType: "PROTOBUF", schema: proto });
      const jsonSchema = JSON.stringify({ type: "object", properties: { ok: { type: "boolean" } } });
      const jsonId = await reg(`${topic}-json-value`, { schemaType: "JSON", schema: jsonSchema });
      const Order = protobuf.parse(proto).root.lookupType("shop.Order");
      const t = `${topic}-schemas`;
      extraTopics.push(t);
      await createTopicsReady([{ topic: t, numPartitions: 1, replicationFactor: RF }]);
      const got = await tail(
        { topic: t, start: { type: "earliest" } },
        {
          count: 3,
          setup: async () => {
            await producer.send({
              topic: t,
              messages: [
                { value: frame(avroId, avro.Type.forSchema(avroSchema).toBuffer({ name: "Ada", age: 36 })) },
                {
                  value: frame(
                    protoId,
                    Buffer.from([0]),
                    Buffer.from(Order.encode(Order.create({ id: "o-1", total: 1234567890123 })).finish()),
                  ),
                },
                { value: frame(jsonId, Buffer.from('{"ok":true}')) },
              ],
            });
          },
        },
      );
      const by = Object.fromEntries(got.map((m) => [m.decoded?.format, m.decoded]));
      assert(by.avro && JSON.parse(by.avro.json).name === "Ada", JSON.stringify(by.avro));
      assert(
        by.protobuf && JSON.parse(by.protobuf.json).total === "1234567890123",
        JSON.stringify(by.protobuf),
      );
      assert(by.json && JSON.parse(by.json.json).ok === true, JSON.stringify(by.json));
      const subjects = await api("GET", "/schema-registry/subjects");
      assert(
        subjects.body.data.subjects.some((s) => s.startsWith(topic)),
        "subjects endpoint does not list the new subjects",
      );
      return "avro + protobuf + json decoded";
    });
  }

  if (process.env.VERIFY_EXPECT_AUTHZ_FAILURE_USER) {
    await check(
      "Authorization failure is reported as AUTHORIZATION_FAILED (not a generic error)",
      async () => {
        const r = await api("GET", "/topics?cluster=noauthz");
        assert(r.status === 403 && r.body.error.code === "AUTHORIZATION_FAILED", JSON.stringify(r.body));
      },
    );
  }
} finally {
  await producer.disconnect().catch(() => {});
  await admin.deleteGroups([group]).catch(() => {});
  await admin
    .deleteTopics({ topics: [topic, ...extraTopics, `${topic}-schemas`, `${topic}-r`, `${topic}-p`] })
    .catch(() => {});
  await admin.disconnect().catch(() => {});
}

const failed = results.filter((r) => !r.ok);
console.log(`\n${results.length - failed.length}/${results.length} checks passed against a real cluster`);
process.exit(failed.length ? 1 : 0);
