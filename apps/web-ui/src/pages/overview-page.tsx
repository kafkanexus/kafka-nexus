import { Server, ShieldCheck } from "lucide-react";
import type { ReactNode } from "react";
import {
  ClusterStateIndicator,
  DataTable,
  EmptyState,
  StatusBadge,
  formatCount,
  type Column,
} from "@kafka-nexus/ui-components";
import type { Broker, ClusterStatus } from "@kafka-nexus/shared-dto";
import { SchemaRegistryStatus } from "@kafka-nexus/shared-dto";
import { QueryBoundary } from "../components/query-boundary";
import { useCluster } from "../lib/cluster-context";
import { useClusterStatus, useTopics } from "../lib/queries";
import { useClusterStatusStream } from "../realtime/realtime-provider";

function Stat({ label, value, tone }: { label: string; value: ReactNode; tone?: "warn" | "bad" }) {
  return (
    <div className="rounded border border-border bg-card px-3 py-2">
      <div className="text-xs uppercase tracking-wide text-muted-foreground">{label}</div>
      <div
        className={
          tone === "bad"
            ? "text-lg font-semibold text-destructive"
            : tone === "warn"
              ? "text-lg font-semibold text-warning"
              : "text-lg font-semibold"
        }
      >
        {value}
      </div>
    </div>
  );
}

export function OverviewPage() {
  const { clusterId, clusters } = useCluster();
  const rest = useClusterStatus(clusterId);
  const live = useClusterStatusStream(clusterId);
  const topics = useTopics(clusterId);
  const cluster = clusters.find((c) => c.id === clusterId);

  // Prefer whichever snapshot is newer: the pushed one, or the last REST poll.
  const status: ClusterStatus | undefined =
    live.status && (!rest.data || live.status.checkedAt >= rest.data.checkedAt) ? live.status : rest.data;

  const brokerColumns: Column<Broker>[] = [
    {
      id: "id",
      header: "Broker",
      align: "right",
      sortValue: (b) => b.nodeId,
      cell: (b) => (
        <span className="inline-flex items-center gap-2">
          {b.nodeId}
          {status?.controllerId === b.nodeId && <StatusBadge tone="info">controller</StatusBadge>}
        </span>
      ),
    },
    {
      id: "host",
      header: "Host",
      sortValue: (b) => b.host,
      cell: (b) => <span className="font-mono">{b.host}</span>,
    },
    { id: "port", header: "Port", align: "right", cell: (b) => b.port },
  ];

  const list = topics.data ?? [];
  const partitions = list.reduce((n, t) => n + t.partitionCount, 0);
  const underReplicated = list.reduce((n, t) => n + t.underReplicatedPartitions, 0);
  const offline = list.reduce((n, t) => n + t.offlinePartitions, 0);

  if (!clusterId)
    return (
      <EmptyState
        title="No clusters configured"
        description="Set KAFKA_BROKERS or NEXUS_CLUSTERS on the daemon."
      />
    );

  return (
    <div className="flex flex-col gap-4 p-4">
      <div>
        <h1 className="text-base font-semibold">{cluster?.name ?? clusterId}</h1>
        <p className="font-mono text-xs text-muted-foreground">
          {cluster?.bootstrapServers.join(", ")} · {cluster?.securityProtocol}
        </p>
      </div>

      <QueryBoundary
        query={{
          data: status,
          error: status ? null : rest.error,
          isLoading: !status && rest.isLoading,
          refetch: rest.refetch,
        }}
        label="Checking cluster…"
      >
        {(s) => (
          <>
            <div className="grid grid-cols-2 gap-2 md:grid-cols-4 xl:grid-cols-6">
              <Stat label="State" value={<ClusterStateIndicator state={s.state} className="text-base" />} />
              <Stat label="Brokers" value={s.brokers.length} />
              <Stat label="Latency" value={s.latencyMs === null ? "—" : `${s.latencyMs} ms`} />
              <Stat label="Topics" value={topics.data ? formatCount(list.length) : "…"} />
              <Stat label="Partitions" value={topics.data ? formatCount(partitions) : "…"} />
              <Stat
                label="Under-replicated"
                value={topics.data ? underReplicated : "…"}
                tone={underReplicated > 0 ? "warn" : undefined}
              />
              {offline > 0 && <Stat label="Offline partitions" value={offline} tone="bad" />}
            </div>

            {s.error && (
              <div
                role="alert"
                className="rounded border border-destructive/40 bg-destructive/10 px-3 py-2 text-sm"
              >
                <strong className="font-medium">{s.error.code}</strong>: {s.error.message}
              </div>
            )}

            <section aria-labelledby="brokers-h" className="rounded border border-border bg-card">
              <h2
                id="brokers-h"
                className="flex items-center gap-2 border-b border-border px-3 py-2 text-sm font-medium"
              >
                <Server aria-hidden className="h-4 w-4" /> Brokers
                {s.kafkaClusterId && (
                  <span className="ml-auto font-mono text-xs font-normal text-muted-foreground">
                    cluster id {s.kafkaClusterId}
                  </span>
                )}
              </h2>
              <DataTable
                caption="Brokers"
                columns={brokerColumns}
                rows={s.brokers}
                getRowId={(b) => String(b.nodeId)}
                empty={<EmptyState title="No brokers reachable" />}
              />
            </section>

            <p className="flex items-center gap-2 text-xs text-muted-foreground">
              <ShieldCheck aria-hidden className="h-3.5 w-3.5" />
              Schema Registry:{" "}
              {s.schemaRegistry === SchemaRegistryStatus.ok ? (
                <StatusBadge tone="success">ok</StatusBadge>
              ) : s.schemaRegistry === SchemaRegistryStatus.unavailable ? (
                <StatusBadge tone="danger">unavailable</StatusBadge>
              ) : (
                <StatusBadge>not configured</StatusBadge>
              )}
            </p>
          </>
        )}
      </QueryBoundary>
    </div>
  );
}
