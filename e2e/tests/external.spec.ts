import { expect, test } from "@playwright/test";

/**
 * Smoke test for an ALREADY RUNNING daemon (e.g. the Docker image or a server install):
 *   E2E_URL=http://localhost:4000 E2E_TOKEN=... pnpm e2e --grep external
 * Skipped unless E2E_URL is set.
 */
const url = process.env.E2E_URL;
const token = process.env.E2E_TOKEN;

test.skip(!url, "set E2E_URL (and E2E_TOKEN if the daemon requires one) to run");

test("external daemon: dashboard loads, signs in, shows live data", async ({ page }) => {
  const errors: string[] = [];

  page.on("pageerror", (e) => errors.push(e.message));
  await page.goto(url!);

  if (token) {
    await expect(page.getByText("API token required")).toBeVisible();
    await page.getByLabel("NEXUS_API_TOKEN").fill(token);
    await page.getByRole("button", { name: "Unlock" }).click();
  }

  await expect(page.getByRole("heading", { name: "default" })).toBeVisible();
  await expect(page.getByText("Live").first()).toBeVisible();
  await page.getByRole("link", { name: "Topics" }).first().click();
  // A fresh cluster has no user topics: the empty state is a correct rendering too.
  await expect(
    page.getByRole("table", { name: "Topics" }).or(page.getByText("No topics", { exact: true })),
  ).toBeVisible();
  expect(errors).toEqual([]);
});
