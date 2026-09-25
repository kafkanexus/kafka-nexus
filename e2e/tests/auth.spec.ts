import { createHash } from "node:crypto";
import { expect, test, type Page } from "@playwright/test";
import { seedTopic, startDaemon, uniq, type Daemon } from "../support/stack.ts";

const hash = (t: string) => `sha256:${createHash("sha256").update(t).digest("hex")}`;

const TOKENS = {
  viewer: "e2e-viewer-token-aaaaaaaaaa",
  operator: "e2e-operator-token-bbbbbbbb",
  admin: "e2e-admin-token-cccccccccc",
};

const USERS = JSON.stringify([
  { name: "vera", role: "viewer", tokenHash: hash(TOKENS.viewer) },
  { name: "omar", role: "operator", tokenHash: hash(TOKENS.operator) },
  { name: "alice", role: "admin", tokenHash: hash(TOKENS.admin) },
]);

let daemon: Daemon;
let readOnly: Daemon;
const topic = uniq("e2e-auth");
let seeded: Awaited<ReturnType<typeof seedTopic>>;

test.beforeAll(async () => {
  daemon = await startDaemon(4502, { NEXUS_USERS: USERS });
  readOnly = await startDaemon(4503, { NEXUS_READ_ONLY: "true" });
  seeded = await seedTopic(topic, { partitions: 1, messages: 2 });
});
test.afterAll(async () => {
  await seeded?.cleanup();
  await daemon?.stop();
  await readOnly?.stop();
});

async function signIn(page: Page, role: keyof typeof TOKENS, path = "/") {
  await page.goto(`${daemon.url}${path}`);
  await expect(page.getByText("API token required")).toBeVisible();
  await page.getByLabel("NEXUS_API_TOKEN").fill(TOKENS[role]);
  await page.getByRole("button", { name: "Unlock" }).click();
}

test("without a token the dashboard asks for one, and works right after it is entered (realtime included)", async ({
  page,
}) => {
  await signIn(page, "viewer");
  await expect(page.getByRole("heading", { name: "default" })).toBeVisible();
  await expect(page.getByText("Live").first()).toBeVisible();
  await expect(page.getByText("vera · viewer")).toBeVisible();
});

test("a wrong token is rejected", async ({ page }) => {
  await page.goto(daemon.url);
  await page.getByLabel("NEXUS_API_TOKEN").fill("not-a-real-token-at-all");
  await page.getByRole("button", { name: "Unlock" }).click();
  await expect(page.getByText("API token required")).toBeVisible();
});

test("viewers cannot change anything; admin-only areas are hidden", async ({ page }) => {
  await signIn(page, "viewer", `/topics/${topic}?tab=config`);
  await expect(page.getByRole("table", { name: "Topic configuration" })).toBeVisible();
  await expect(page.getByLabel("New value")).toBeDisabled();
  await expect(page.getByRole("note")).toContainText(/operator or admin/);
  await expect(page.getByRole("tab", { name: "Settings" })).toHaveCount(0);
  await expect(page.getByRole("link", { name: "ACLs" })).toHaveCount(0);
});

test("operators can change configuration but not use admin tools", async ({ page }) => {
  await signIn(page, "operator", `/topics/${topic}?tab=config`);
  await expect(page.getByLabel("New value")).toBeEnabled();
  await expect(page.getByRole("tab", { name: "Settings" })).toHaveCount(0);
});

test("admins see ACLs and the audit log, which records what they did", async ({ page }) => {
  await signIn(page, "admin", `/topics/${topic}?tab=produce`);
  await expect(page.getByLabel(/^Key/)).toBeEnabled();
  await page.getByLabel(/^Value/).fill("audited payload — must never be logged");
  await page.getByRole("button", { name: "Send message" }).click();
  await expect(page.getByText(/Produced to/)).toBeVisible();
  await page.getByRole("link", { name: "Audit log" }).click();
  const table = page.getByRole("table", { name: "Audit log" });

  await expect(table.getByText("message.produce")).toBeVisible();
  await expect(table).not.toContainText("audited payload");
});

test("read-only mode disables every mutation for everyone and says so", async ({ page }) => {
  await page.goto(`${readOnly.url}/topics/${topic}?tab=config`);
  await expect(page.getByText("Read-only")).toBeVisible();
  await expect(page.getByLabel("New value")).toBeDisabled();
  await page.goto(`${readOnly.url}/topics`);
  await expect(page.getByRole("button", { name: "New topic" })).toHaveCount(0);
});
