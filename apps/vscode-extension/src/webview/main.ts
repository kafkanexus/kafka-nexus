import type { KafkaMessagePayload, TopicMetadata } from "@kafka-nexus/shared-dto";
import type { HostToWebview, WebviewRequest, WebviewToHost } from "../protocol";
import { appendBounded, previewData } from "./view-model";

declare function acquireVsCodeApi(): { postMessage(m: WebviewToHost): void };

const vscode = acquireVsCodeApi();
const $ = <T extends HTMLElement>(id: string) => document.getElementById(id) as T;

const MAX_MESSAGES = 500;
let nextId = 1;
const pending = new Map<number, { resolve: (v: unknown) => void; reject: (e: Error) => void }>();
let topics: TopicMetadata[] = [];
let selected: string | undefined;
let messages: KafkaMessagePayload[] = [];
let evicted = 0;
let tailId: string | undefined;

function request<T>(req: WebviewRequest): Promise<T> {
  const id = nextId++;
  return new Promise<T>((resolve, reject) => {
    pending.set(id, { resolve: resolve as (v: unknown) => void, reject });
    vscode.postMessage({ type: "request", id, request: req });
  });
}

function showError(text: string | undefined) {
  const el = $("error");
  el.hidden = !text;
  el.textContent = text ?? "";
}

function renderTopics() {
  const filter = $<HTMLInputElement>("filter").value.toLowerCase();
  const list = $("topics");
  list.replaceChildren();
  for (const t of topics
    .filter((t) => !t.isInternal && t.name.toLowerCase().includes(filter))
    .slice(0, 300)) {
    const li = document.createElement("li");
    const b = document.createElement("button");
    b.textContent = t.name; // textContent only: topic names are untrusted data
    b.title = `${t.partitionCount} partitions, RF ${t.replicationFactor}`;
    if (t.name === selected) b.setAttribute("aria-current", "true");
    b.addEventListener("click", () => selectTopic(t.name));
    li.append(b);
    list.append(li);
  }
}

function stopTail() {
  if (tailId) vscode.postMessage({ type: "tail.stop", id: tailId });
  tailId = undefined;
}

function selectTopic(name: string) {
  stopTail();
  selected = name;
  messages = [];
  evicted = 0;
  tailId = `tail-${nextId++}`;
  vscode.postMessage({
    type: "tail.start",
    id: tailId,
    params: { topic: name, start: { type: "last", count: 50 } },
  });
  renderTopics();
  renderDetail("Waiting for messages…");
}

function renderDetail(status?: string) {
  const detail = $("detail");
  detail.replaceChildren();
  detail.className = "";
  const h = document.createElement("h2");
  h.textContent = selected ?? "";
  const meta = document.createElement("div");
  meta.className = "muted";
  meta.textContent = `${messages.length} shown${evicted ? ` · ${evicted} older dropped` : ""}${status ? ` · ${status}` : ""}`;
  const box = document.createElement("div");
  box.className = "messages";
  for (const m of messages) {
    const row = document.createElement("div");
    row.className = "msg";
    for (const text of [
      new Date(m.timestampMs).toISOString().slice(11, 23),
      `p${m.partition}`,
      `@${m.offset}`,
      previewData(m.key),
      previewData(m.value),
    ]) {
      const s = document.createElement("span");
      s.textContent = text;
      row.append(s);
    }
    box.append(row);
  }
  detail.append(h, meta, box);
  box.scrollTop = box.scrollHeight;
}

let renderQueued = false;
function scheduleDetailRender() {
  if (renderQueued) return;
  renderQueued = true;
  setTimeout(() => {
    renderQueued = false;
    renderDetail("streaming");
  }, 150);
}

window.addEventListener("message", (event: MessageEvent<HostToWebview>) => {
  const msg = event.data;
  switch (msg.type) {
    case "response": {
      const p = pending.get(msg.id);
      pending.delete(msg.id);
      if (!p) return;
      if (msg.ok) p.resolve(msg.data);
      else p.reject(new Error(`${msg.error.code}: ${msg.error.message}`));
      return;
    }
    case "connection":
      $("conn").querySelector(".dot")!.className = `dot ${msg.state}`;
      $("conn-text").textContent =
        msg.message ??
        {
          connected: "Live",
          connecting: "Connecting",
          reconnecting: "Reconnecting",
          disconnected: "Offline",
        }[msg.state];
      if (msg.state === "connected") void loadTopics();
      return;
    case "tail.message":
      if (msg.id !== tailId) return;
      ({ items: messages, evicted } = appendBounded(messages, msg.message, MAX_MESSAGES, evicted));
      scheduleDetailRender();
      return;
    case "tail.ended":
      if (msg.id === tailId) renderDetail(`ended (${msg.reason})`);
      return;
    case "tail.error":
      if (msg.id === tailId) {
        showError(`${msg.error.code}: ${msg.error.message}`);
        renderDetail("error");
      }
      return;
  }
});

async function loadTopics() {
  try {
    topics = await request<TopicMetadata[]>({ method: "topics" });
    showError(undefined);
    renderTopics();
  } catch (e) {
    showError((e as Error).message);
  }
}

$<HTMLInputElement>("filter").addEventListener("input", renderTopics);
window.addEventListener("unload", stopTail);
vscode.postMessage({ type: "ready" });
