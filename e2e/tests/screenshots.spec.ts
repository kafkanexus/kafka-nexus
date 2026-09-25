import { mkdirSync } from "node:fs";
import { join } from "node:path";
import { expect, test, type Page } from "@playwright/test";
import { REPO, seedTopic, startDaemon, uniq, type Daemon } from "../support/stack.ts";

/** Regenerates docs/images/*.png from the real UI. Run with: pnpm e2e:screens */
test.skip(!process.env.SCREENSHOTS, "set SCREENSHOTS=1 to regenerate documentation images");

const OUT = join(REPO, "docs/images");
const TOKEN = "docs-screenshots-token-0123456789";
let daemon: Daemon;
let locked: Daemon;
const topic = uniq("orders");
const group = uniq("billing");
let seeded: Awaited<ReturnType<typeof seedTopic>>;

test.beforeAll(async () => {
  mkdirSync(OUT, { recursive: true });
  daemon = await startDaemon(4505, { NEXUS_METRICS_INTERVAL_MS: "1000" });
  locked = await startDaemon(4506, { NEXUS_API_TOKEN: TOKEN });
  seeded = await seedTopic(topic, { partitions: 3, messages: 24, group, commit: 10 });
});
test.afterAll(async () => {
  await seeded?.cleanup();
  await daemon?.stop();
  await locked?.stop();
});

const api = (path: string, method = "GET", body?: unknown) =>
  fetch(`${daemon.url}/api${path}`, {
    method,
    headers: { "content-type": "application/json" },
    body: body ? JSON.stringify(body) : undefined,
  });

async function theme(page: Page, scheme: "dark" | "light") {
  await page.emulateMedia({ colorScheme: scheme });
  await page.addInitScript((s) => localStorage.setItem("kafka-nexus.theme", s), scheme);
}

for (const scheme of ["dark", "light"] as const) {
  test(`dashboard screenshots (${scheme})`, async ({ page }) => {
    test.setTimeout(180_000);
    await theme(page, scheme);
    const shot = (name: string) => page.screenshot({ path: join(OUT, `${name}-${scheme}.png`) });

    // Give the history charts something to draw: steady traffic for ~8 seconds while the collector samples.
    for (let i = 0; i < 8; i++) {
      await seeded.producer.send({
        topic,
        messages: Array.from({ length: 5 + i * 4 }, (_, n) => ({
          key: `k${n}`,
          value: JSON.stringify({ tick: i, n }),
          partition: n % 3,
        })),
      });
      await page.waitForTimeout(1000);
    }

    await page.goto(daemon.url);
    await expect(page.getByRole("table", { name: "Brokers" })).toBeVisible();
    await page.waitForTimeout(500);
    await shot("overview");

    await page.goto(`${daemon.url}/topics`);
    await expect(page.getByRole("row", { name: new RegExp(topic) })).toBeVisible();
    await shot("topics");

    await page.goto(`${daemon.url}/topics/${topic}`);
    await expect(page.getByRole("table", { name: "Partitions" })).toBeVisible();
    await expect(page.getByRole("img", { name: /records\/s/ })).toBeVisible({ timeout: 20_000 });
    await shot("partitions");

    await page.goto(`${daemon.url}/topics/${topic}?tab=config`);
    await expect(page.getByRole("table", { name: "Topic configuration" })).toBeVisible();
    await shot("configuration");

    await page.goto(`${daemon.url}/topics/${topic}?tab=messages`);
    await page.getByRole("button", { name: "Start tailing" }).click();
    await expect(page.getByText(/buffered/)).toBeVisible();
    await page.waitForTimeout(800);
    await page.getByRole("listbox", { name: "Kafka messages" }).getByRole("option").first().click();
    await shot("messages");

    await page.goto(`${daemon.url}/topics/${topic}?tab=produce`);
    await expect(page.getByRole("form", { name: "Produce a message" })).toBeVisible();
    await expect(page.getByLabel(/^Key/)).toBeEnabled();
    await page.getByLabel(/^Key/).fill("order-1042");
    await page.getByLabel(/^Value/).fill('{\n  "id": 1042,\n  "status": "shipped",\n  "items": 3\n}');
    await page.getByLabel(/Headers/).fill("trace-id: 7f3c9a\nsource: docs");
    await shot("produce");

    await page.goto(`${daemon.url}/topics/${topic}?tab=settings`);
    await expect(page.getByRole("button", { name: "Add partitions" })).toBeVisible();
    await shot("settings");

    await page.goto(`${daemon.url}/consumer-groups`);
    await page.getByRole("row", { name: new RegExp(group) }).click();
    await expect(page.getByRole("table", { name: "Partition lag" })).toBeVisible();
    await expect(page.getByRole("img", { name: /Total lag/ })).toBeVisible({ timeout: 20_000 });
    await shot("consumer-groups");

    await api(`/topics/${topic}/messages`, "POST", { key: "audit-demo", value: "hello" });
    await api(`/topics/${topic}/configs`, "PATCH", { configs: { "segment.ms": "600000" } });
    await api(`/topics/${topic}/configs`, "PATCH", { reset: ["segment.ms"] });
    await page.goto(`${daemon.url}/audit`);
    await expect(page.getByRole("table", { name: "Audit log" })).toBeVisible();
    await shot("audit");

    await page.goto(locked.url);
    await expect(page.getByText("API token required")).toBeVisible();
    await shot("token-prompt");
  });
}

test("ACL page on a secured cluster", async ({ page }) => {
  test.skip(!process.env.SECURE_KAFKA, "needs docker/secure (SECURE_KAFKA=1)");
  const ca = join(REPO, "docker/secure/certs/ca.pem");

  const secured = await startDaemon(4507, {
    KAFKA_BROKERS: "localhost:9093",
    KAFKA_SECURITY_PROTOCOL: "SASL_SSL",
    KAFKA_SASL_MECHANISM: "scram-sha-512",
    KAFKA_SASL_USERNAME: "admin",
    KAFKA_SASL_PASSWORD: "admin-secret",
    KAFKA_SSL_CA_FILE: ca,
  });

  const acls: object[] = [
    {
      resourceType: "topic",
      resourceName: "orders",
      principal: "User:checkout-service",
      operation: "write",
      permission: "allow",
    },
    {
      resourceType: "topic",
      resourceName: "orders",
      principal: "User:analytics",
      operation: "read",
      permission: "allow",
    },
    {
      resourceType: "group",
      resourceName: "analytics-",
      patternType: "prefixed",
      principal: "User:analytics",
      operation: "read",
      permission: "allow",
    },
    {
      resourceType: "topic",
      resourceName: "payments",
      principal: "User:intern",
      operation: "all",
      permission: "deny",
    },
  ];

  const send = (method: "POST" | "DELETE", a: object) =>
    fetch(`${secured.url}/api/acls`, {
      method,
      headers: { "content-type": "application/json" },
      body: JSON.stringify(a),
    });

  try {
    for (const a of acls) await send("POST", a);

    for (const scheme of ["dark", "light"] as const) {
      await theme(page, scheme);
      await page.goto(`${secured.url}/acls`);
      await expect(page.getByRole("table", { name: "ACLs" })).toContainText("checkout-service");
      await page.screenshot({ path: join(OUT, `acls-${scheme}.png`) });
    }

    for (const a of acls) await send("DELETE", a); // leave the broker as we found it
  } finally {
    await secured.stop();
  }
});
