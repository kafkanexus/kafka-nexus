import { QueryClient } from "@tanstack/react-query";
import { act, render } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { vi } from "vitest";
import { App } from "../src/App";
import type { ApiClient } from "../src/lib/api";
import { Providers } from "../src/providers";
import { RealtimeClient } from "../src/realtime/realtime-client";
import { FakeSocket } from "./fake-socket";

export const cluster = {
  id: "default",
  name: "Local",
  bootstrapServers: ["localhost:9092"],
  clientId: "kafka-nexus",
  securityProtocol: "PLAINTEXT",
  sslEnabled: false,
};

export const part = (id: number, over = {}) => ({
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

export const topic = (name: string, over = {}) => ({
  name,
  isInternal: false,
  partitionCount: 2,
  replicationFactor: 1,
  underReplicatedPartitions: 0,
  offlinePartitions: 0,
  partitions: [part(0), part(1)],
  ...over,
});

export const status = {
  clusterId: "default",
  kafkaClusterId: "abc",
  state: "connected",
  brokers: [{ nodeId: 1, host: "b1", port: 9092 }],
  controllerId: 1,
  latencyMs: 12,
  checkedAt: new Date().toISOString(),
  schemaRegistry: "not_configured",
};

export const configs = {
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

export function harness(overrides: Partial<Record<keyof ApiClient, unknown>> = {}, route = "/") {
  const api = {
    me: vi.fn(async () => ({ name: "anonymous", role: "admin", authRequired: false, readOnly: false })),
    lagHistory: vi.fn(async () => ({ groupId: "g", intervalMs: 15000, points: [] })),
    throughputHistory: vi.fn(async () => ({ topic: "t", intervalMs: 15000, points: [] })),
    reassignments: vi.fn(async () => []),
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
