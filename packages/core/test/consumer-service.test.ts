import { describe, expect, it } from "vitest";
import type { FakeConsumer } from "../src/testing/index.js";
import { setup } from "./helpers.js";

const tick = (ms = 15) => new Promise((r) => setTimeout(r, ms));
const lastConsumer = (c: ReturnType<typeof setup>["cluster"]) => [...c.consumers][0] as FakeConsumer;

describe("ConsumerService.tailMessages", () => {
  it("streams new records and stops after `limit`, cleaning up", async () => {
    const { cluster, consumers } = setup();

    cluster.addTopic("t");
    const stream = consumers.tailMessages("t", undefined, 3);

    await tick();

    for (let i = 0; i < 5; i++)
      cluster.produce("t", 0, { key: `k${i}`, value: JSON.stringify({ i }), headers: { h: "v" } });

    const got = [];

    for await (const m of stream) got.push(m);

    expect(got.map((m) => m.offset)).toEqual(["0", "1", "2"]);
    expect(got[0]).toMatchObject({ clusterId: "c1", topic: "t", partition: 0, valueFormat: "json" });
    expect(got[0]!.key).toMatchObject({ encoding: "utf8", data: "k0" });
    expect(got[0]!.headers[0]).toMatchObject({ key: "h", value: { data: "v" } });
    expect(stream.endReason).toBe("limit_reached");
    await tick();
    expect(consumers.activeStreams).toBe(0);
    expect(cluster.consumers.size).toBe(0);
  });

  it("uses an ephemeral group with autoCommit disabled and deletes it afterwards", async () => {
    const { cluster, consumers } = setup();

    cluster.addTopic("t");
    const stream = consumers.tailMessages("t");

    await tick();
    const c = lastConsumer(cluster);

    expect(c.groupId).toMatch(/^kafka-nexus-tail-/);
    expect(c.runOptions?.autoCommit).toBe(false);
    cluster.groups.set(c.groupId, {
      state: "Stable",
      protocolType: "consumer",
      protocol: "x",
      members: [],
      committed: new Map(),
    });
    await stream.close();
    expect(cluster.groups.has(c.groupId)).toBe(false);
  });

  it("retries deleting the ephemeral group while the coordinator still sees the member (GROUP_NOT_EMPTY)", async () => {
    const { cluster, consumers, manager } = setup();

    cluster.addTopic("t");
    const stream = consumers.tailMessages("t");

    await tick();
    const groupId = lastConsumer(cluster).groupId;

    cluster.groups.set(groupId, {
      state: "Stable",
      protocolType: "consumer",
      protocol: "x",
      members: [],
      committed: new Map(),
    });
    cluster.groupDeleteFailures = 3;
    await stream.close(); // returns promptly; deletion continues in the background
    await manager.disconnectAll(); // ...and shutdown waits for it
    expect(cluster.groups.has(groupId)).toBe(false);
    expect(cluster.groupDeleteFailures).toBe(0);
  });

  it("sweeps orphaned tail groups from dead processes without touching live streams or foreign groups", async () => {
    const { cluster, consumers } = setup();

    cluster.addTopic("t");
    const live = consumers.tailMessages("t");

    await tick();
    const liveGroup = lastConsumer(cluster).groupId;

    const grp = (members: number) => ({
      state: members ? "Stable" : "Empty",
      protocolType: "consumer",
      protocol: "x",
      members: Array.from({ length: members }, (_, i) => ({
        memberId: `m${i}`,
        clientId: "c",
        clientHost: "/h",
        assignment: {},
      })),
      committed: new Map(),
    });

    cluster.groups.set(liveGroup, grp(0) as never); // ours and open: must survive even though it looks empty
    cluster.groups.set("kafka-nexus-tail-orphan-1", grp(0) as never);
    cluster.groups.set("kafka-nexus-tail-other-daemon", grp(2) as never); // has members: another daemon is tailing
    cluster.groups.set("billing", grp(0) as never); // not ours by name
    expect(await consumers.sweepOrphanedGroups()).toBe(1);
    expect([...cluster.groups.keys()].sort()).toEqual(
      [liveGroup, "billing", "kafka-nexus-tail-other-daemon"].sort(),
    );
    await live.close();
  });

  it("start=last seeks to high - N per partition, clamped at the log start", async () => {
    const { cluster, consumers } = setup();

    cluster.addTopic("t", { partitions: 2 });

    for (let i = 0; i < 10; i++) cluster.produce("t", 0, { value: `a${i}` });

    cluster.produce("t", 1, { value: "only" });
    const stream = consumers.tailMessages("t", undefined, 4, { start: { type: "last", count: 3 } });
    const got = [];

    for await (const m of stream) got.push(`${m.partition}:${m.offset}`);

    expect(got.sort()).toEqual(["0:7", "0:8", "0:9", "1:0"]);
  });

  it("start=earliest replays from the beginning", async () => {
    const { cluster, consumers } = setup();

    cluster.addTopic("t");

    for (let i = 0; i < 3; i++) cluster.produce("t", 0, { value: `v${i}` });

    const got = [];

    for await (const m of consumers.tailMessages("t", 0, 3, { start: { type: "earliest" } }))
      got.push(m.value?.data);

    expect(got).toEqual(["v0", "v1", "v2"]);
  });

  it("restricts to one partition (pauses the others, filters defensively)", async () => {
    const { cluster, consumers } = setup();

    cluster.addTopic("t", { partitions: 3 });
    const stream = consumers.tailMessages("t", 1, 2);

    await tick();
    expect([...lastConsumer(cluster).pausedPartitions].sort()).toEqual(["t:0", "t:2"]);
    cluster.produce("t", 0, { value: "no" });
    cluster.produce("t", 1, { value: "yes1" });
    cluster.produce("t", 2, { value: "no" });
    cluster.produce("t", 1, { value: "yes2" });
    const got = [];

    for await (const m of stream) got.push(m.value?.data);

    expect(got).toEqual(["yes1", "yes2"]);
  });

  it("applies backpressure: pauses when the buffer fills, resumes as it drains, stays bounded", async () => {
    const { cluster, consumers } = setup();

    cluster.addTopic("t");
    const stream = consumers.tailMessages("t", undefined, undefined, { maxBuffered: 10 });

    await tick();

    for (let i = 0; i < 100; i++) cluster.produce("t", 0, { value: String(i) });

    await tick(30);
    const c = lastConsumer(cluster);

    expect(c.pausedPartitions.size).toBeGreaterThan(0);
    // the fake pauses precisely, so the buffer never exceeded the soft bound by more than a record
    const first = await stream.next();

    expect(first.value!.offset).toBe("0");
    let n = 1;

    while (n < 100) {
      const r = await stream.next();

      expect(r.value!.offset).toBe(String(n));
      n++;
    }

    expect(stream.dropped).toBe(0);
    expect(c.pausedPartitions.size).toBe(0);
    await stream.close();
  });

  it("abort signal closes the stream and ends iteration", async () => {
    const { cluster, consumers } = setup();

    cluster.addTopic("t");
    const ac = new AbortController();
    const stream = consumers.tailMessages("t", undefined, undefined, { signal: ac.signal });
    const pending = stream.next();

    await tick();
    ac.abort();
    expect((await pending).done).toBe(true);
    await tick();
    expect(consumers.activeStreams).toBe(0);
    expect(cluster.consumers.size).toBe(0);
  });

  it("breaking out of for-await releases the consumer", async () => {
    const { cluster, consumers } = setup();

    cluster.addTopic("t");
    const stream = consumers.tailMessages("t");

    await tick();
    cluster.produce("t", 0, { value: "x" });

    for await (const _m of stream) break;

    await tick();
    expect(consumers.activeStreams).toBe(0);
  });

  it("surfaces missing topics, bad partitions and consumer crashes as structured errors", async () => {
    const { cluster, consumers } = setup();

    await expect(consumers.tailMessages("nope").next()).rejects.toMatchObject({ code: "TOPIC_NOT_FOUND" });
    cluster.addTopic("t");
    await expect(consumers.tailMessages("t", 9).next()).rejects.toMatchObject({ code: "VALIDATION_ERROR" });
    expect(() => consumers.tailMessages("bad topic")).toThrowError(
      expect.objectContaining({ code: "INVALID_TOPIC" }),
    );
    expect(() => consumers.tailMessages("t", 0, 0)).toThrowError(
      expect.objectContaining({ code: "VALIDATION_ERROR" }),
    );

    const stream = consumers.tailMessages("t");

    await tick();
    lastConsumer(cluster).crash(new Error("boom"));
    await expect(stream.next()).rejects.toMatchObject({ code: "CONSUMER_DISCONNECTED", retriable: true });
    await tick();
    expect(consumers.activeStreams).toBe(0);
  });

  it("maps broker outage while starting to BROKER_UNAVAILABLE", async () => {
    const { cluster, consumers } = setup();

    cluster.addTopic("t");
    cluster.down = true;
    await expect(consumers.tailMessages("t").next()).rejects.toMatchObject({ code: "BROKER_UNAVAILABLE" });
    expect(consumers.activeStreams).toBe(0);
  });

  it("degrades malformed/binary payloads instead of failing, and truncates large ones", async () => {
    const { cluster, consumers } = setup();

    cluster.addTopic("t");
    const stream = consumers.tailMessages("t", undefined, 3, { maxPayloadBytes: 8 });

    await tick();
    cluster.produce("t", 0, { value: Buffer.from([0xff, 0xfe, 0x00, 0x01]) });
    cluster.produce("t", 0, { value: "0123456789abcdef" });
    cluster.produce("t", 0, { value: Buffer.from([0, 0, 0, 0, 42, 1, 2]) }); // confluent framing, schema id 42

    const [bin, big, framed] = [await stream.next(), await stream.next(), await stream.next()].map(
      (r) => r.value!,
    );

    expect(bin).toMatchObject({ valueFormat: "binary", value: { encoding: "base64" } });
    expect(big!.value).toMatchObject({ truncated: true, sizeBytes: 16, data: "01234567" });
    expect(framed!.schemaId).toBe(42);
  });
});
