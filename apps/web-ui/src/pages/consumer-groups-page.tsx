import { useState } from "react";
import {
  DataTable,
  EmptyState,
  LagIndicator,
  LoadingState,
  Sparkline,
  StatusBadge,
  formatCount,
  type Column,
} from "@kafka-nexus/ui-components";
import type { ConsumerGroupLag, ConsumerGroupSummary, PartitionLag } from "@kafka-nexus/shared-dto";
import { ConsumerGroupState } from "@kafka-nexus/shared-dto";
import { QueryBoundary } from "../components/query-boundary";
import { useCluster } from "../lib/cluster-context";
import { useConsumerGroup, useConsumerGroups, useLagHistory } from "../lib/queries";
import { useConsumerLagStream } from "../realtime/realtime-provider";

const lagColumns: Column<PartitionLag>[] = [
  {
    id: "topic",
    header: "Topic",
    sortValue: (p) => p.topic,
    cell: (p) => <span className="font-mono">{p.topic}</span>,
  },
  {
    id: "partition",
    header: "Partition",
    align: "right",
    sortValue: (p) => p.partition,
    cell: (p) => p.partition,
  },
  {
    id: "committed",
    header: "Committed",
    align: "right",
    cell: (p) => <span className="font-mono">{p.committedOffset ?? "—"}</span>,
  },
  {
    id: "end",
    header: "Log end",
    align: "right",
    cell: (p) => <span className="font-mono">{p.logEndOffset}</span>,
  },
  {
    id: "lag",
    header: "Lag",
    align: "right",
    sortValue: (p) => p.lag,
    cell: (p) => <LagIndicator lag={p.lag} />,
  },
];

function GroupDetail({ groupId }: { groupId: string }) {
  const { clusterId } = useCluster();
  const details = useConsumerGroup(clusterId, groupId);
  const live = useConsumerLagStream(clusterId, groupId);
  const history = useLagHistory(clusterId, groupId);

  return (
    <QueryBoundary query={details} label="Loading group…">
      {(g) => {
        const lag: ConsumerGroupLag | undefined = live.lag ?? g.lag;

        return (
          <div className="flex flex-col gap-4 p-4">
            <div className="flex flex-wrap items-center gap-3">
              <h2 className="font-mono text-base font-semibold">{g.groupId}</h2>
              <StatusBadge
                tone={
                  g.state === ConsumerGroupState.Stable
                    ? "success"
                    : g.state === ConsumerGroupState.Empty
                      ? "neutral"
                      : "warning"
                }
              >
                {g.state}
              </StatusBadge>
              <span className="text-xs text-muted-foreground">
                {g.protocolType} · {g.protocol || "no protocol"} · {g.members.length} members
              </span>
              {history.data && history.data.points.length >= 2 && (
                <Sparkline
                  className="ml-auto"
                  label="Total lag (recent)"
                  points={history.data.points}
                  format={(v) => formatCount(v)}
                />
              )}
              {lag && (
                <span className="ml-auto flex items-center gap-2 text-sm">
                  Total lag <LagIndicator lag={lag.totalLag} />
                </span>
              )}
            </div>
            {live.error && (
              <p role="status" className="text-xs text-warning">
                Live lag unavailable: {live.error.message}
              </p>
            )}
            <section className="rounded border border-border bg-card">
              <h3 className="border-b border-border px-3 py-2 text-sm font-medium">Partition lag</h3>
              <DataTable
                caption="Partition lag"
                columns={lagColumns}
                rows={lag?.partitions ?? []}
                getRowId={(p) => `${p.topic}:${p.partition}`}
                initialSort={{ columnId: "lag", direction: "desc" }}
                empty={
                  <EmptyState
                    title="No committed offsets"
                    description="This group has not committed offsets for any partition yet."
                  />
                }
              />
            </section>
            <section className="rounded border border-border bg-card">
              <h3 className="border-b border-border px-3 py-2 text-sm font-medium">Members</h3>
              <DataTable
                caption="Group members"
                columns={[
                  {
                    id: "client",
                    header: "Client",
                    cell: (m) => <span className="font-mono">{m.clientId}</span>,
                  },
                  {
                    id: "host",
                    header: "Host",
                    cell: (m) => <span className="font-mono">{m.clientHost}</span>,
                  },
                  {
                    id: "assign",
                    header: "Assigned partitions",
                    cell: (m) => (
                      <span className="font-mono text-xs">
                        {m.assignments.map((a) => `${a.topic}[${a.partitions.join(",")}]`).join(" ") || "—"}
                      </span>
                    ),
                  },
                ]}
                rows={g.members}
                getRowId={(m) => m.memberId}
                empty={<EmptyState title="No active members" />}
              />
            </section>
          </div>
        );
      }}
    </QueryBoundary>
  );
}

export function ConsumerGroupsPage() {
  const { clusterId } = useCluster();
  const groups = useConsumerGroups(clusterId);
  const [selected, setSelected] = useState<string | null>(null);

  const columns: Column<ConsumerGroupSummary>[] = [
    {
      id: "id",
      header: "Group",
      sortValue: (g) => g.groupId,
      cell: (g) => <span className="font-mono">{g.groupId}</span>,
    },
    {
      id: "state",
      header: "State",
      sortValue: (g) => g.state ?? "",
      cell: (g) => (
        <StatusBadge tone={g.state === ConsumerGroupState.Stable ? "success" : "neutral"}>
          {g.state ?? "unknown"}
        </StatusBadge>
      ),
    },
  ];

  return (
    <div className="grid min-h-0 flex-1 grid-cols-1 lg:grid-cols-[minmax(18rem,24rem)_minmax(0,1fr)]">
      <div className="flex min-h-0 flex-col border-b border-border lg:border-b-0 lg:border-r">
        <h1 className="border-b border-border px-4 py-2 text-base font-semibold">Consumer groups</h1>
        <QueryBoundary query={groups} label="Loading groups…">
          {(rows) => (
            <DataTable
              caption="Consumer groups"
              columns={columns}
              rows={rows.filter((g) => !g.groupId.startsWith("kafka-nexus-tail-"))}
              getRowId={(g) => g.groupId}
              selectedRowId={selected}
              onRowActivate={(g) => setSelected(g.groupId)}
              initialSort={{ columnId: "id", direction: "asc" }}
              empty={
                <EmptyState
                  title="No consumer groups"
                  description="Groups appear once a consumer has joined."
                />
              }
            />
          )}
        </QueryBoundary>
      </div>
      <div className="min-h-0 overflow-auto">
        {selected ? (
          <GroupDetail key={selected} groupId={selected} />
        ) : groups.isLoading ? (
          <LoadingState />
        ) : (
          <EmptyState title="Select a consumer group" />
        )}
      </div>
    </div>
  );
}
