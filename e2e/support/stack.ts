import { spawn, type ChildProcess } from "node:child_process";
import { existsSync } from "node:fs";
import { join } from "node:path";
import { KafkaClientManager } from "@kafka-nexus/core";
import type { ClusterConfigInput } from "@kafka-nexus/shared-dto";

export const REPO = join(import.meta.dirname, "../..");

export const BROKERS = (process.env.KAFKA_BROKERS ?? "localhost:9092").split(",");
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export interface Daemon {
  url: string;
  port: number;
  stop(): Promise<void>;
  log(): string;
}

/** Starts the BUILT daemon (apps/daemon-server/dist) serving the BUILT dashboard (apps/web-ui/dist). */
export async function startDaemon(port: number, env: Record<string, string> = {}): Promise<Daemon> {
  const main = join(REPO, "apps/daemon-server/dist/main.js");
  const web = join(REPO, "apps/web-ui/dist");

  if (!existsSync(main) || !existsSync(join(web, "index.html")))
    throw new Error("Build the repo first: pnpm build");

  const child: ChildProcess = spawn("node", [main], {
    env: {
      ...process.env,
      NEXUS_PORT: String(port),
      NEXUS_HOST: "127.0.0.1",
      NEXUS_WEB_DIR: web,
      NEXUS_METRICS_INTERVAL_MS: "0",
      NEXUS_TAIL_SWEEP_INTERVAL_MS: "0",
      KAFKA_BROKERS: BROKERS.join(","),
      ...env,
    },
    stdio: ["ignore", "pipe", "pipe"],
  });

  let log = "";

  child.stdout?.on("data", (d) => (log += d));
  child.stderr?.on("data", (d) => (log += d));
  const url = `http://127.0.0.1:${port}`;

  for (let i = 0; i < 80; i++) {
    if (child.exitCode !== null) throw new Error(`daemon exited early:\n${log.slice(-1500)}`);

    try {
      if ((await fetch(`${url}/api/health`)).ok) break;
    } catch {
      /* still starting */
    }

    await sleep(250);
  }

  return {
    url,
    port,
    log: () => log,
    async stop() {
      if (child.exitCode === null) {
        child.kill("SIGTERM");

        for (let i = 0; i < 40 && child.exitCode === null; i++) await sleep(100);

        if (child.exitCode === null) child.kill("SIGKILL");
      }
    },
  };
}

/** A Kafka client for test setup (data seeding and ground-truth checks), built on the same core the daemon uses. */
export function testKafka(cluster: Partial<ClusterConfigInput> = {}) {
  const manager = new KafkaClientManager();

  manager.registerCluster({ id: "e2e", bootstrapServers: BROKERS, clientId: "nexus-e2e", ...cluster });
  const kafka = manager.getKafka("e2e");

  return { manager, kafka, admin: manager.admin("e2e") };
}

export const uniq = (prefix: string) => `${prefix}-${Math.random().toString(36).slice(2, 8)}`;

/** Creates a topic through Kafka directly, produces JSON records, and (optionally) makes a committed consumer group. */
export async function seedTopic(
  name: string,
  opts: { partitions?: number; messages?: number; group?: string; commit?: number } = {},
) {
  const { kafka } = testKafka();
  const admin = kafka.admin();

  await admin.connect();
  await admin.createTopics({
    waitForLeaders: false,
    topics: [
      {
        topic: name,
        numPartitions: opts.partitions ?? 3,
        configEntries: [{ name: "retention.ms", value: "86400000" }],
      },
    ],
  });

  // KafkaJS's waitForLeaders can throw UNKNOWN_TOPIC_OR_PARTITION on multi-broker clusters (metadata still
  // propagating): poll for leaders ourselves.
  for (let i = 0; i < 100; i++) {
    try {
      const [meta] = (await admin.fetchTopicMetadata({ topics: [name] })).topics;

      if (
        meta &&
        meta.partitions.length >= (opts.partitions ?? 3) &&
        meta.partitions.every((p) => p.leader >= 0)
      )
        break;
    } catch {
      /* not visible yet */
    }

    await sleep(300);
  }

  // Idempotent: a multi-partition send that is retried while a leader is still being elected must not duplicate
  // the partitions that already succeeded (it would skew every count the tests assert on).
  const producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1 });

  await producer.connect();
  const n = opts.messages ?? 6;

  if (n > 0)
    await producer.send({
      topic: name,
      messages: Array.from({ length: n }, (_, i) => ({
        key: `order-${i}`,
        value: JSON.stringify({ id: i, status: "created" }),
        partition: i % (opts.partitions ?? 3),
      })),
    });

  if (opts.group) {
    const consumer = kafka.consumer({ groupId: opts.group });

    await consumer.connect();
    await consumer.subscribe({ topic: name, fromBeginning: true });
    let seen = 0;

    await consumer.run({
      autoCommit: false,
      eachMessage: async ({ topic, partition, message }) => {
        seen++;

        if (seen <= (opts.commit ?? 3))
          await consumer.commitOffsets([{ topic, partition, offset: String(Number(message.offset) + 1) }]);
      },
    });

    for (let i = 0; i < 100 && seen < n; i++) await sleep(200);

    await consumer.stop();
    await consumer.disconnect();
  }

  return {
    producer,
    async cleanup() {
      await producer.disconnect().catch(() => undefined);

      if (opts.group) await admin.deleteGroups([opts.group]).catch(() => undefined);

      await admin.deleteTopics({ topics: [name] }).catch(() => undefined);
      await admin.disconnect().catch(() => undefined);
    },
  };
}

export async function tailGroups(): Promise<string[]> {
  const { kafka } = testKafka();
  const admin = kafka.admin();

  await admin.connect();

  try {
    return (await admin.listGroups()).groups
      .map((g) => g.groupId)
      .filter((g) => g.startsWith("kafka-nexus-tail-"));
  } finally {
    await admin.disconnect();
  }
}
