import { createServer, type Server } from "node:http";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { expect, test } from "@playwright/test";
import { type HostToWebview } from "@kafka-nexus/shared-dto";
import { WebviewBridge } from "../../apps/vscode-extension/src/webview-bridge.ts";
import { renderWebviewHtml } from "../../apps/vscode-extension/src/webview-html.ts";
import { REPO, seedTopic, startDaemon, tailGroups, uniq, type Daemon } from "../support/stack.ts";

/**
 * The VS Code dashboard, for real: the extension's ACTUAL webview bundle and HTML (with its strict CSP) run in
 * Chromium; every request goes through the extension's ACTUAL host bridge to a real daemon and real Kafka.
 * Only the `vscode` module itself (panel creation) is simulated by a tiny page shim.
 */
const TOKEN = "e2e-webview-token-0123456789";
let daemon: Daemon;
let server: Server;
let origin: string;
const topic = uniq("e2e-webview");
let seeded: Awaited<ReturnType<typeof seedTopic>>;
const NONCE = "e2e-nonce-123";

test.beforeAll(async () => {
  daemon = await startDaemon(4504, { NEXUS_API_TOKEN: TOKEN });
  seeded = await seedTopic(topic, { partitions: 2, messages: 4 });
  const dist = join(REPO, "apps/vscode-extension/dist/webview");

  server = createServer((req, res) => {
    if (req.url === "/") {
      // Exactly what the extension produces, plus a nonce'd shim standing in for VS Code's acquireVsCodeApi().
      const html = renderWebviewHtml({
        nonce: NONCE,
        cspSource: origin,
        scriptUri: `${origin}/webview.js`,
        styleUri: `${origin}/webview.css`,
      }).replace(
        "<script nonce",
        `<script nonce="${NONCE}">window.acquireVsCodeApi=()=>({postMessage:(m)=>window.__toHost(m)});</script>\n<script nonce`,
      );

      res.setHeader("content-type", "text/html").end(html);
    } else if (req.url === "/webview.js" || req.url === "/webview.css") {
      res
        .setHeader("content-type", req.url.endsWith(".js") ? "text/javascript" : "text/css")
        .end(readFileSync(join(dist, req.url)));
    } else res.writeHead(404).end();
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  origin = `http://127.0.0.1:${(server.address() as { port: number }).port}`;
});
test.afterAll(async () => {
  server?.close();
  await seeded?.cleanup();
  await daemon?.stop();
});

test("the real dashboard renders inside the webview sandbox and streams live data through the bridge", async ({
  page,
}) => {
  const violations: string[] = [];

  page.on("console", (m) => {
    if (/Content Security Policy|violates/i.test(m.text())) violations.push(m.text());
  });
  page.on("pageerror", (e) => violations.push(e.message));
  page.on("request", (r) => {
    // The webview has no network of its own: everything must go through postMessage, never fetch/XHR to the daemon.
    if (r.url().startsWith(daemon.url)) violations.push(`webview contacted the daemon directly: ${r.url()}`);
  });

  const bridge = new WebviewBridge({
    baseUrl: daemon.url,
    getToken: () => TOKEN,
    post: (m: HostToWebview) => void page.evaluate((msg) => window.postMessage(msg, "*"), m),
    runCommand: async () => undefined,
  });

  await page.exposeFunction("__toHost", (m: unknown) => bridge.handleMessage(m));

  await page.addInitScript(() =>
    document.addEventListener("DOMContentLoaded", () => document.body.classList.add("vscode-dark")),
  );
  await page.goto(origin);
  await expect(page.getByRole("heading", { name: "default" })).toBeVisible();
  await expect(page.getByText("Live").first()).toBeVisible();

  if (process.env.SCREENSHOTS)
    await page.screenshot({ path: join(REPO, "docs/images/vscode-overview-dark.png") });

  await page.getByRole("link", { name: "Topics" }).first().click();
  await page.getByRole("row", { name: new RegExp(topic) }).click();
  await expect(page.getByRole("table", { name: "Partitions" })).toBeVisible();

  await page.getByRole("tab", { name: "Messages" }).click();
  await page.getByRole("button", { name: "Start tailing" }).click();
  const list = page.getByRole("listbox", { name: "Kafka messages" });

  await expect(page.getByText(/4 buffered/)).toBeVisible();
  await seeded.producer.send({ topic, messages: [{ key: "live-in-vscode", value: '{"hello":"webview"}' }] });
  await expect(list.getByText("live-in-vscode")).toBeVisible();

  if (process.env.SCREENSHOTS) {
    await list.getByText("live-in-vscode").click();
    await page.screenshot({ path: join(REPO, "docs/images/vscode-messages-dark.png") });
  }

  expect((await tailGroups()).length).toBeGreaterThan(0);

  // Closing the panel disposes the bridge, which must stop the server-side consumer.
  bridge.dispose();
  await expect.poll(async () => (await tailGroups()).length, { timeout: 30_000 }).toBe(0);
  expect(violations).toEqual([]);
});

test("the webview is never handed the API token", async ({ page }) => {
  const sent: string[] = [];

  const bridge = new WebviewBridge({
    baseUrl: daemon.url,
    getToken: () => TOKEN,
    post: (m: HostToWebview) => {
      sent.push(JSON.stringify(m));
      void page.evaluate((msg) => window.postMessage(msg, "*"), m);
    },
    runCommand: async () => undefined,
  });

  await page.exposeFunction("__toHost", (m: unknown) => bridge.handleMessage(m));
  await page.goto(origin);
  await expect(page.getByRole("heading", { name: "default" })).toBeVisible();
  const html = await page.content();

  expect(html).not.toContain(TOKEN);
  expect(sent.join("")).not.toContain(TOKEN);
  bridge.dispose();
});

test("the webview follows VS Code's theme (independent of the OS colour scheme)", async ({ page }) => {
  await page.emulateMedia({ colorScheme: "light" }); // OS says light...

  const bridge = new WebviewBridge({
    baseUrl: daemon.url,
    getToken: () => TOKEN,
    post: (m: HostToWebview) => void page.evaluate((msg) => window.postMessage(msg, "*"), m),
    runCommand: async () => undefined,
  });

  await page.exposeFunction("__toHost", (m: unknown) => bridge.handleMessage(m));
  await page.addInitScript(() =>
    document.addEventListener("DOMContentLoaded", () => document.body.classList.add("vscode-dark")),
  );
  await page.goto(origin);
  await expect(page.getByRole("heading", { name: "default" })).toBeVisible();
  const isDark = () => page.evaluate(() => document.documentElement.classList.contains("dark"));

  expect(await isDark()).toBe(true); // ...but the editor is dark, so the webview is dark
  await page.evaluate(() => document.body.classList.replace("vscode-dark", "vscode-light"));
  await expect.poll(isDark).toBe(false); // live switch when the user changes the editor theme
  await page.evaluate(() => document.body.classList.replace("vscode-light", "vscode-dark"));
  await expect.poll(isDark).toBe(true);
  bridge.dispose();
});
