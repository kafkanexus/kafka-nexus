import type { PartitionDetails, TopicMetadata } from "@kafka-nexus/shared-dto";
import { formatCount } from "../lib";
import { DataTable, type Column } from "./data-table";
import { EmptyState } from "./states";
import { StatusBadge } from "./primitives";

export interface TopicTableProps {
  topics: TopicMetadata[];
  selected?: string | null;
  onSelect?: (topic: TopicMetadata) => void;
}

export function TopicTable({ topics, selected, onSelect }: TopicTableProps) {
  const columns: Column<TopicMetadata>[] = [
    {
      id: "name",
      header: "Topic",
      sortValue: (t) => t.name,
      cell: (t) => (
        <span className="inline-flex items-center gap-2 font-mono">
          {t.name}
          {t.isInternal && <StatusBadge>internal</StatusBadge>}
        </span>
      ),
    },
    {
      id: "partitions",
      header: "Partitions",
      align: "right",
      sortValue: (t) => t.partitionCount,
      cell: (t) => t.partitionCount,
    },
    {
      id: "rf",
      header: "RF",
      align: "right",
      sortValue: (t) => t.replicationFactor,
      cell: (t) => t.replicationFactor,
    },
    {
      id: "health",
      header: "Health",
      sortValue: (t) => t.offlinePartitions * 1000 + t.underReplicatedPartitions,
      cell: (t) =>
        t.offlinePartitions > 0 ? (
          <StatusBadge tone="danger">{t.offlinePartitions} offline</StatusBadge>
        ) : t.underReplicatedPartitions > 0 ? (
          <StatusBadge tone="warning">{t.underReplicatedPartitions} under-replicated</StatusBadge>
        ) : (
          <StatusBadge tone="success">healthy</StatusBadge>
        ),
    },
  ];

  return (
    <DataTable
      caption="Topics"
      columns={columns}
      rows={topics}
      getRowId={(t) => t.name}
      onRowActivate={onSelect}
      selectedRowId={selected}
      initialSort={{ columnId: "name", direction: "asc" }}
      empty={
        <EmptyState
          title="No topics"
          description="This cluster has no topics, or none match the current filter."
        />
      }
    />
  );
}

export function PartitionTable({ partitions }: { partitions: PartitionDetails[] }) {
  const columns: Column<PartitionDetails>[] = [
    {
      id: "id",
      header: "Partition",
      align: "right",
      sortValue: (p) => p.partitionId,
      cell: (p) => p.partitionId,
    },
    {
      id: "leader",
      header: "Leader",
      align: "right",
      sortValue: (p) => p.leader,
      cell: (p) => (p.leader < 0 ? <StatusBadge tone="danger">none</StatusBadge> : p.leader),
    },
    {
      id: "replicas",
      header: "Replicas",
      cell: (p) => <span className="font-mono">[{p.replicas.join(", ")}]</span>,
    },
    {
      id: "isr",
      header: "ISR",
      cell: (p) => (
        <span className="inline-flex items-center gap-2 font-mono">
          [{p.isr.join(", ")}]
          {p.underReplicated && (
            <StatusBadge tone="warning">
              out of sync: {p.replicas.filter((r) => !p.isr.includes(r)).join(", ")}
            </StatusBadge>
          )}
        </span>
      ),
    },
    {
      id: "earliest",
      header: "Earliest",
      align: "right",
      cell: (p) => <span className="font-mono">{p.earliestOffset ?? "—"}</span>,
    },
    {
      id: "latest",
      header: "Latest",
      align: "right",
      cell: (p) => <span className="font-mono">{p.latestOffset ?? "—"}</span>,
    },
    {
      id: "count",
      header: "Records",
      align: "right",
      sortValue: (p) => Number(p.messageCount ?? 0),
      cell: (p) => (p.messageCount ? formatCount(p.messageCount) : "—"),
    },
  ];

  return (
    <DataTable
      caption="Partitions"
      columns={columns}
      rows={partitions}
      getRowId={(p) => String(p.partitionId)}
      initialSort={{ columnId: "id", direction: "asc" }}
      empty={<EmptyState title="No partitions" />}
    />
  );
}
