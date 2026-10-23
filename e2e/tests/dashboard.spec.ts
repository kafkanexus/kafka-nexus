import { expect, test, type Page } from "@playwright/test";
import { seedTopic, startDaemon, tailGroups, testKafka, uniq, type Daemon } from "../support/stack.ts";

let daemon: Daemon;
const topic = uniq("e2e-orders");
const group = uniq("e2e-billing");
let seeded: Awaited<ReturnType<typeof seedTopic>>;
const errors: string[] = [];

test.beforeAll(async () => {
  daemon = await startDaemon(4501);
  seeded = await seedTopic(topic, { partitions: 3, messages: 6, group, commit: 3 });
});
test.afterAll(async () => {
  await seeded?.cleanup();
  await daemon?.stop();
});
test.beforeEach(({ page }) => {
  page.on("pageerror", (e) => errors.push(e.message));
});

const open = async (page: Page, path = "/") => {
  await page.emulateMedia({ colorScheme: "light" });
  await page.goto(`${daemon.url}${path}`);
};

test("overview shows the cluster, its brokers and a live connection", async ({ page }) => {
  await open(page);
  await expect(page.getByRole("heading", { name: "default" })).toBeVisible();
  await expect(page.getByRole("table", { name: "Brokers" })).toBeVisible();
  await expect(page.getByText("controller")).toBeVisible();
  await expect(page.getByText("Live").first()).toBeVisible();
});

test("topics: list, filter, and open a topic with real partition offsets", async ({ page }) => {
  await open(page, "/topics");
  await expect(page.getByRole("row", { name: new RegExp(topic) })).toBeVisible();
  await page.getByLabel("Filter topics by name").fill("zzz-nothing");
  await expect(page.getByText("No topics", { exact: true })).toBeVisible();
  await page.getByLabel("Filter topics by name").fill(topic.slice(0, 12));
  await page.getByRole("row", { name: new RegExp(topic) }).click();
  await expect(page.getByRole("table", { name: "Partitions" })).toBeVisible();
  await expect(page.getByText(/3 partitions · RF 1 · 6 records/)).toBeVisible();
});

test("configuration: apply, confirm a destructive change, and reset an override (verified on the broker)", async ({
  page,
}) => {
  await open(page, `/topics/${topic}?tab=config`);
  await expect(page.getByText("topic override")).toBeVisible();
  await page.getByLabel("New value").fill("172800000");
  await page.getByRole("button", { name: "Apply", exact: true }).click();
  await expect(page.getByText(/Applied: retention.ms 86400000 → 172800000/)).toBeVisible();

  await page.getByLabel("New value").fill("3600000");
  await page.getByRole("button", { name: "Apply", exact: true }).click();
  await expect(page.getByRole("alertdialog")).toBeVisible();
  await page.getByRole("button", { name: "Apply anyway" }).click();
  await expect(page.getByText(/Applied: retention.ms 172800000 → 3600000/)).toBeVisible();
  const { admin } = testKafka();

  expect((await admin.getTopicConfigs(topic)).overrides["retention.ms"]).toBe("3600000");

  await page.getByRole("button", { name: "Reset retention.ms to the broker default" }).click();
  await page.getByRole("button", { name: "Apply anyway" }).click();
  await expect(page.getByText(/retention.ms reset to default/)).toBeVisible();
  await expect
    .poll(async () => (await admin.getTopicConfigs(topic)).overrides["retention.ms"])
    .toBeUndefined();
});

test("messages: last-N replay, a live message, JSON detail, and the tail consumer group is removed on Stop", async ({
  page,
}) => {
  await open(page, `/topics/${topic}?tab=messages`);
  await page.getByRole("button", { name: "Start tailing" }).click();
  const list = page.getByRole("listbox", { name: "Kafka messages" });

  await expect(page.getByText(/6 buffered/)).toBeVisible();
  await seeded.producer.send({ topic, messages: [{ key: "live-1", value: JSON.stringify({ live: true }) }] });
  await expect(list.getByText("live-1")).toBeVisible();
  await list.getByText("live-1").click();
  await expect(page.getByRole("region", { name: "Message detail" })).toContainText('"live": true');
  expect((await tailGroups()).length).toBeGreaterThan(0);
  await page.getByRole("button", { name: "Stop" }).click();
  await expect.poll(async () => (await tailGroups()).length, { timeout: 30_000 }).toBe(0);
});

test("produce through the UI, then see it arrive in a live tail", async ({ page }) => {
  await open(page, `/topics/${topic}?tab=messages`);
  await page.getByRole("button", { name: "Start tailing" }).click();
  await expect(page.getByText("Streaming")).toBeVisible();
  const pageProduce = await page.context().newPage();

  await pageProduce.goto(`${daemon.url}/topics/${topic}?tab=produce`);
  await expect(pageProduce.getByLabel(/^Key/)).toBeEnabled();
  await pageProduce.getByLabel(/^Key/).fill("from-ui");
  await pageProduce.getByLabel(/^Value/).fill('{"sent":"by the dashboard"}');
  await pageProduce.getByRole("button", { name: "Send message" }).click();
  await expect(pageProduce.getByText(/Produced to/)).toBeVisible();
  await expect(page.getByRole("listbox", { name: "Kafka messages" }).getByText("from-ui")).toBeVisible();
  await pageProduce.close();
});

test("consumer groups: lag per partition matches the broker", async ({ page }) => {
  await open(page, "/consumer-groups");
  await page.getByRole("row", { name: new RegExp(group) }).click();
  const table = page.getByRole("table", { name: "Partition lag" });

  await expect(table).toBeVisible();
  const { kafka } = testKafka();
  const admin = kafka.admin();

  await admin.connect();
  const ends = await admin.fetchTopicOffsets(topic);

  const committed = new Map(
    (await admin.fetchOffsets({ groupId: group, topics: [topic] }))[0]?.partitions.map((p) => [
      p.partition,
      Number(p.offset),
    ]) ?? [],
  );

  await admin.disconnect();

  const expected = ends.reduce(
    (n, e) =>
      n +
      Math.max(
        0,
        Number(e.high) -
          ((committed.get(e.partition) ?? -1) >= 0 ? committed.get(e.partition)! : Number(e.low)),
      ),
    0,
  );

  await expect(page.getByText("Total lag").locator("..")).toContainText(String(expected));
});

test("creating and deleting a topic from the UI (admin), with typed confirmation", async ({ page }) => {
  const name = uniq("e2e-created");

  await open(page, "/topics");
  await page.getByRole("button", { name: "New topic" }).click();
  await page.getByLabel(/Topic name/).fill(name);
  await page
    .getByRole("form", { name: "Create topic" })
    .getByRole("button", { name: "Create topic" })
    .click();
  await expect(page.getByRole("tab", { name: "Partitions" })).toBeVisible();
  await expect(page.getByRole("heading", { name })).toBeVisible();
  await page.getByRole("tab", { name: "Settings" }).click();
  const del = page.getByRole("button", { name: "Delete topic" });

  await expect(del).toBeDisabled();
  await page.getByLabel("Type the topic name to confirm").fill(name);
  await del.click();
  await expect(page.getByRole("table", { name: "Topics" })).toBeVisible();
  await expect
    .poll(async () => (await testKafka().admin.listTopics()).some((t) => t.name === name))
    .toBe(false);
});

test("ACL page explains a broker without an authorizer", async ({ page }) => {
  await open(page, "/acls");
  await expect(page.getByText("ACLs are not enabled on this cluster")).toBeVisible();
});

test("theme toggle and keyboard shortcuts", async ({ page }) => {
  await open(page);
  const dark = () => page.evaluate(() => document.documentElement.classList.contains("dark"));
  const before = await dark();

  await page.getByRole("button", { name: /Switch to (light|dark) theme/ }).click();
  expect(await dark()).toBe(!before);
  await page.locator("body").click({ position: { x: 700, y: 400 } });
  await page.keyboard.press("/");
  await expect(page.getByLabel("Filter topics")).toBeFocused();
  await page.locator("body").click({ position: { x: 700, y: 400 } });
  await page.keyboard.press("g");
  await page.keyboard.press("t");
  await expect(page).toHaveURL(/\/topics$/);
});

test("daemon outage shows the stale banner and status; recovery clears it", async ({ page }) => {
  const own = await startDaemon(4509);

  try {
    await page.goto(`${own.url}/topics`);
    await expect(page.getByText("Live").first()).toBeVisible();
    // "Status stale" only labels cluster status that has already loaded. On a slow machine the first status
    // response can still be in flight when the daemon stops, leaving nothing to mark stale, so wait for it.
    await expect(page.getByText("Connected", { exact: true }).first()).toBeVisible();
    await own.stop();
    await expect(page.getByText(/Realtime updates are paused/)).toBeVisible({ timeout: 20_000 });
    await expect(page.getByText("Status stale")).toBeVisible();
    const back = await startDaemon(4509);

    try {
      await expect(page.getByText(/Realtime updates are paused/)).toBeHidden({ timeout: 40_000 });
    } finally {
      await back.stop();
    }
  } finally {
    await own.stop();
  }
});

test.afterAll(() => {
  expect(errors, "uncaught page errors").toEqual([]);
});
