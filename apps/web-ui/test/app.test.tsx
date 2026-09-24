import { QueryClient } from "@tanstack/react-query";
import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter } from "react-router-dom";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { App } from "../src/App";
import { ApiError, type ApiClient } from "../src/lib/api";
import { Providers } from "../src/providers";
import { RealtimeClient } from "../src/realtime/realtime-client";
import { FakeSocket, sampleMessage } from "./fake-socket";

const cluster = {
  id: "default",
  name: "Local",
  bootstrapServers: ["localhost:9092"],
  clientId: "kafka-nexus",
  securityProtocol: "PLAINTEXT",
  sslEnabled: false,
};
const part = (id: number, over = {}) => ({
  partitionId: id,
  leader: 1,
  replicas: [1],
  isr: [1],
  offlineReplicas: [],
  underReplicated: false,
  earliestOffset: "0",
  latestOffset: "10",
  messageCount: "10",
  ...over,
});
const topic = (name: string, over = {}) => ({
  name,
  isInternal: false,
  partitionCount: 2,
  replicationFactor: 1,
  underReplicatedPartitions: 0,
  offlinePartitions: 0,
  partitions: [part(0), part(1)],
  ...over,
});
const status = {
  clusterId: "default",
  kafkaClusterId: "abc",
  state: "connected",
  brokers: [{ nodeId: 1, host: "b1", port: 9092 }],
  controllerId: 1,
  latencyMs: 12,
  checkedAt: new Date().toISOString(),
  schemaRegistry: "not_configured",
};
const configs = {
  topic: "orders",
  overrides: { "retention.ms": "86400000" },
  entries: [
    {
      name: "retention.ms",
      value: "86400000",
      source: "DYNAMIC_TOPIC_CONFIG",
      isOverride: true,
      readOnly: false,
      sensitive: false,
    },
    {
      name: "cleanup.policy",
      value: "delete",
      source: "DEFAULT_CONFIG",
      isOverride: false,
      readOnly: false,
      sensitive: false,
    },
  ],
};

function harness(overrides: Partial<Record<keyof ApiClient, unknown>> = {}, route = "/") {
  const api = {
    clusters: vi.fn(async () => [cluster]),
    clusterStatus: vi.fn(async () => status),
    topics: vi.fn(async () => [
      topic("orders"),
      topic("payments", { underReplicatedPartitions: 1 }),
      topic("__consumer_offsets", { isInternal: true }),
    ]),
    topic: vi.fn(async (n: string) => topic(n)),
    topicConfigs: vi.fn(async () => configs),
    updateTopicConfigs: vi.fn(),
    consumerGroups: vi.fn(async () => [{ groupId: "billing", protocolType: "consumer", state: "Stable" }]),
    consumerGroup: vi.fn(async () => ({
      groupId: "billing",
      state: "Stable",
      protocolType: "consumer",
      protocol: "range",
      members: [
        {
          memberId: "m",
          clientId: "svc",
          clientHost: "/1.1.1.1",
          assignments: [{ topic: "orders", partitions: [0] }],
        },
      ],
      lag: {
        groupId: "billing",
        totalLag: 42,
        topics: [{ topic: "orders", lag: 42 }],
        partitions: [{ topic: "orders", partition: 0, committedOffset: "8", logEndOffset: "50", lag: 42 }],
        checkedAt: "now",
      },
    })),
    ...overrides,
  };
  const socket = new FakeSocket();
  const realtime = new RealtimeClient({ url: "http://x", socketFactory: () => socket });
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: 0 } } });
  localStorage.clear();
  render(
    <Providers queryClient={queryClient} api={api as unknown as ApiClient} realtime={realtime}>
      <MemoryRouter initialEntries={[route]}>
        <App />
      </MemoryRouter>
    </Providers>,
  );
  act(() => socket.serverConnects());
  return { api, socket, realtime };
}

beforeEach(() => vi.useRealTimers());

describe("application shell", () => {
  it("renders cluster overview with brokers and connection status", async () => {
    harness();
    expect(await screen.findByRole("heading", { name: "Local" })).toBeInTheDocument();
    expect(await screen.findByRole("table", { name: "Brokers" })).toBeInTheDocument();
    expect(screen.getByText("controller")).toBeInTheDocument();
    expect(screen.getAllByText("Live").length).toBeGreaterThan(0);
    expect(await screen.findByText("Partitions", { selector: "div" })).toBeInTheDocument();
  });

  it("warns that data may be stale when the realtime connection drops", async () => {
    const { socket } = harness();
    await screen.findByRole("heading", { name: "Local" });
    act(() => socket.serverDrops());
    expect(await screen.findByText(/Realtime updates are paused/)).toBeInTheDocument();
    expect(screen.getAllByText("Reconnecting").length).toBeGreaterThan(0);
    act(() => socket.serverConnects());
    await waitFor(() => expect(screen.queryByText(/Realtime updates are paused/)).not.toBeInTheDocument());
  });

  it("does not present cached cluster state as current while the daemon is unreachable", async () => {
    const { socket } = harness();
    await screen.findByRole("heading", { name: "Local" });
    expect((await screen.findAllByText("Connected")).length).toBeGreaterThan(0);
    act(() => socket.serverDrops());
    expect(await screen.findByText("Status stale")).toBeInTheDocument();
    act(() => socket.serverConnects());
    await waitFor(() => expect(screen.queryByText("Status stale")).not.toBeInTheDocument());
  });

  it("asks for the API token (not 'no clusters') when the daemon answers 401", async () => {
    harness({
      clusters: vi
        .fn()
        .mockRejectedValue(new ApiError({ code: "UNAUTHORIZED", message: "no", retriable: false }, 401)),
    });
    expect(await screen.findByText("API token required")).toBeInTheDocument();
    expect(screen.queryByText("No clusters configured")).not.toBeInTheDocument();
  });

  it("shows the empty state when no clusters are configured", async () => {
    harness({ clusters: vi.fn(async () => []) });
    expect(await screen.findByText("No clusters configured")).toBeInTheDocument();
  });
});

describe("topics page", () => {
  it("shows a loading state, then topics (internal hidden by default) and filters", async () => {
    harness({}, "/topics");
    expect(await screen.findByRole("table", { name: "Topics" })).toBeInTheDocument();
    expect(screen.getAllByText("orders").length).toBeGreaterThan(0);
    expect(screen.queryByText("__consumer_offsets")).not.toBeInTheDocument();
    expect(screen.getByText("1 under-replicated")).toBeInTheDocument();
    await userEvent.click(screen.getByLabelText("Show internal"));
    expect(await screen.findByText("__consumer_offsets")).toBeInTheDocument();
    await userEvent.type(screen.getByLabelText("Filter topics by name"), "pay");
    const table = screen.getByRole("table", { name: "Topics" });
    expect(within(table).queryByText("orders")).not.toBeInTheDocument();
    expect(within(table).getByText("payments")).toBeInTheDocument();
  });

  it("renders a structured error with retry", async () => {
    const topics = vi
      .fn()
      .mockRejectedValueOnce(
        new ApiError({ code: "BROKER_UNAVAILABLE", message: "broker down", retriable: true }, 503),
      )
      .mockResolvedValue([topic("orders")]);
    harness({ topics }, "/topics");
    expect(await screen.findByRole("alert")).toHaveTextContent("broker down");
    expect(screen.getByText("BROKER_UNAVAILABLE")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(await screen.findByRole("table", { name: "Topics" })).toBeInTheDocument();
  });

  it("shows an empty state when there are no topics", async () => {
    harness({ topics: vi.fn(async () => []) }, "/topics");
    expect(await screen.findByText("No topics")).toBeInTheDocument();
  });

  it("prompts for the API token on 401", async () => {
    harness(
      {
        topics: vi
          .fn()
          .mockRejectedValue(new ApiError({ code: "UNAUTHORIZED", message: "no", retriable: false }, 401)),
      },
      "/topics",
    );
    expect(await screen.findByText("API token required")).toBeInTheDocument();
  });
});

describe("topic detail", () => {
  it("shows partitions", async () => {
    harness({}, "/topics/orders");
    expect(await screen.findByRole("table", { name: "Partitions" })).toBeInTheDocument();
    expect(screen.getByText(/2 partitions · RF 1/)).toBeInTheDocument();
  });

  it("edits configuration and requires explicit confirmation for destructive changes", async () => {
    const updateTopicConfigs = vi
      .fn()
      .mockRejectedValueOnce(
        new ApiError(
          {
            code: "DESTRUCTIVE_CHANGE_REQUIRES_CONFIRMATION",
            message: "These changes can delete data",
            retriable: false,
          },
          409,
        ),
      )
      .mockResolvedValueOnce({
        topic: "orders",
        applied: true,
        dryRun: false,
        changes: [{ key: "retention.ms", from: "86400000", to: "1000" }],
      });
    harness({ updateTopicConfigs }, "/topics/orders?tab=config");
    const user = userEvent.setup();
    await screen.findByRole("table", { name: "Topic configuration" });
    expect(screen.getByText("topic override")).toBeInTheDocument();
    // overrides are listed before defaults so they are visible without scrolling
    expect(within(screen.getAllByRole("row")[1]!).getByText("retention.ms")).toBeInTheDocument();
    await user.type(screen.getByLabelText("New value"), "1000");
    await user.click(screen.getByRole("button", { name: "Apply" }));
    const dialog = await screen.findByRole("alertdialog");
    expect(dialog).toHaveTextContent("can delete data");
    expect(updateTopicConfigs).toHaveBeenLastCalledWith(
      "orders",
      { configs: { "retention.ms": "1000" }, dryRun: false, allowDestructive: false },
      "default",
    );
    await user.click(within(dialog).getByRole("button", { name: "Apply anyway" }));
    await waitFor(() =>
      expect(updateTopicConfigs).toHaveBeenLastCalledWith(
        "orders",
        { configs: { "retention.ms": "1000" }, dryRun: false, allowDestructive: true },
        "default",
      ),
    );
    expect(await screen.findByText(/Applied: retention.ms 86400000 → 1000/)).toBeInTheDocument();
  });

  it("dry-run validation reports without applying", async () => {
    const updateTopicConfigs = vi.fn(async () => ({
      topic: "orders",
      applied: false,
      dryRun: true,
      changes: [{ key: "retention.ms", from: "86400000", to: "172800000" }],
    }));
    harness({ updateTopicConfigs }, "/topics/orders?tab=config");
    const user = userEvent.setup();
    await screen.findByRole("table", { name: "Topic configuration" });
    await user.type(screen.getByLabelText("New value"), "172800000");
    await user.click(screen.getByRole("button", { name: "Validate" }));
    expect(await screen.findByText(/Valid \(dry run, nothing applied\)/)).toBeInTheDocument();
  });

  it("tails messages into a bounded viewer and releases the stream on stop", async () => {
    const { socket } = harness({}, "/topics/orders?tab=messages");
    const user = userEvent.setup();
    expect(await screen.findByText("Not tailing")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Start tailing" }));
    await waitFor(() => expect(socket.emitted.some((e) => e.event === "topic.subscribe")).toBe(true));
    const sub = socket.emitted.find((e) => e.event === "topic.subscribe")!;
    expect(sub.payload).toMatchObject({
      cluster: "default",
      topic: "orders",
      start: { type: "last", count: 100 },
    });
    act(() => {
      for (let i = 0; i < 3; i++)
        socket.trigger("topic.message", { subscriptionId: "srv-1", message: sampleMessage(i) });
    });
    expect(await screen.findByText(/3 buffered/)).toBeInTheDocument();
    await user.click(
      within(screen.getByRole("listbox", { name: "Kafka messages" })).getAllByRole("option")[0]!,
    );
    expect(screen.getByRole("region", { name: "Message detail" })).toHaveTextContent('"n": 0');
    await user.click(screen.getByRole("button", { name: "Stop" }));
    await waitFor(() => expect(socket.emitted.some((e) => e.event === "topic.unsubscribe")).toBe(true));
  });

  it("shows stream errors from the daemon", async () => {
    const { socket } = harness({}, "/topics/orders?tab=messages");
    await screen.findByText("Not tailing");
    await userEvent.click(screen.getByRole("button", { name: "Start tailing" }));
    await waitFor(() => expect(socket.emitted.some((e) => e.event === "topic.subscribe")).toBe(true));
    act(() =>
      socket.trigger("nexus.error", {
        subscriptionId: "srv-1",
        error: { code: "AUTHORIZATION_FAILED", message: "not allowed to read", retriable: false },
      }),
    );
    expect(await screen.findByText("not allowed to read")).toBeInTheDocument();
  });
});

describe("consumer groups", () => {
  it("lists groups and shows lag for the selected group (live snapshot overrides REST)", async () => {
    const { socket } = harness({}, "/consumer-groups");
    const user = userEvent.setup();
    await user.click(await screen.findByRole("row", { name: /billing/ }));
    expect(await screen.findByRole("table", { name: "Partition lag" })).toBeInTheDocument();
    expect(screen.getAllByText("42").length).toBeGreaterThan(0);
    await waitFor(() => expect(socket.emitted.some((e) => e.event === "consumer.lag.subscribe")).toBe(true));
    act(() =>
      socket.trigger("consumer.lag", {
        subscriptionId: "srv-1",
        clusterId: "default",
        lag: {
          groupId: "billing",
          totalLag: 5,
          topics: [],
          partitions: [{ topic: "orders", partition: 0, committedOffset: "45", logEndOffset: "50", lag: 5 }],
          checkedAt: "now",
        },
      }),
    );
    await waitFor(() =>
      expect(within(screen.getByRole("table", { name: "Partition lag" })).getByText("5")).toBeInTheDocument(),
    );
  });
});
