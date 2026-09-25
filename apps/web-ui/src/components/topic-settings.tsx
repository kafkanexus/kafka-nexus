import type { QueryClient } from "@tanstack/react-query";
import { useState, type FormEvent } from "react";
import { useNavigate } from "react-router-dom";
import { Button, DataTable, Input, type Column } from "@kafka-nexus/ui-components";
import type { PartitionReassignment, TopicMetadata } from "@kafka-nexus/shared-dto";
import { useCluster } from "../lib/cluster-context";
import { useAbilities, useReassignments, useTopicMutation } from "../lib/queries";
import { ErrorNote, Field, ReadOnlyNotice } from "./field";

export function parseReplicas(text: string): number[] | undefined {
  const parts = text
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);

  if (parts.length === 0 || parts.some((p) => !/^\d+$/.test(p))) return undefined;

  return parts.map(Number);
}

/** Admin-only structural changes: partitions, replica placement, and deletion. */
export function TopicSettings({ topic }: { topic: TopicMetadata }) {
  const { clusterId } = useCluster();
  const { canAdmin, readOnly } = useAbilities();
  const navigate = useNavigate();
  const name = topic.name;
  const invalidateTopic = (qc: QueryClient) => void qc.invalidateQueries({ queryKey: ["topic"] });

  const [total, setTotal] = useState(String(topic.partitionCount + 1));

  const addPartitions = useTopicMutation(
    clusterId,
    (api, n: number) => api.increasePartitions(name, n, clusterId),
    invalidateTopic,
  );

  const [partition, setPartition] = useState("0");
  const [replicas, setReplicas] = useState("");
  const [replicaError, setReplicaError] = useState<string>();

  const reassign = useTopicMutation(
    clusterId,
    (api, v: { partition: number; replicas: number[] }) => api.reassignPartitions(name, [v], clusterId),
    (qc) => void qc.invalidateQueries({ queryKey: ["reassignments"] }),
  );

  const moves = useReassignments(clusterId, name);

  const [confirmName, setConfirmName] = useState("");

  const remove = useTopicMutation(
    clusterId,
    (api, confirm: string) => api.deleteTopic(name, confirm, clusterId),
    (qc) => void qc.invalidateQueries({ queryKey: ["topics"] }),
  );

  const onReassign = (e: FormEvent) => {
    e.preventDefault();
    const parsed = parseReplicas(replicas);

    if (!parsed) return setReplicaError("Enter broker ids separated by commas, e.g. 1,2,3");

    setReplicaError(undefined);
    reassign.mutate({ partition: Number(partition), replicas: parsed });
  };

  const moveColumns: Column<PartitionReassignment>[] = [
    { id: "p", header: "Partition", align: "right", cell: (m) => m.partition },
    {
      id: "r",
      header: "Replicas",
      cell: (m) => <span className="font-mono">[{m.replicas.join(", ")}]</span>,
    },
    {
      id: "a",
      header: "Adding",
      cell: (m) => <span className="font-mono">[{m.addingReplicas.join(", ")}]</span>,
    },
    {
      id: "d",
      header: "Removing",
      cell: (m) => <span className="font-mono">[{m.removingReplicas.join(", ")}]</span>,
    },
  ];

  return (
    <div className="flex max-w-3xl flex-col gap-5 p-4">
      {!canAdmin && (
        <ReadOnlyNotice
          reason={
            readOnly
              ? "The daemon is in read-only mode: structural changes are disabled."
              : "These actions require the admin role."
          }
        />
      )}

      <section aria-labelledby="add-partitions" className="rounded border border-border bg-card p-4">
        <h2 id="add-partitions" className="mb-2 text-sm font-medium">
          Add partitions
        </h2>
        <p className="mb-3 text-xs text-muted-foreground">
          Kafka can only increase the partition count. New partitions change how keys map to partitions, which
          can break ordering guarantees for keyed data.
        </p>
        <form
          onSubmit={(e) => {
            e.preventDefault();
            addPartitions.mutate(Number(total));
          }}
          className="flex items-end gap-2"
        >
          <Field label={`New total (currently ${topic.partitionCount})`}>
            <Input
              type="number"
              min={topic.partitionCount + 1}
              value={total}
              onChange={(e) => setTotal(e.target.value)}
              className="w-32"
              disabled={!canAdmin}
            />
          </Field>
          <Button
            type="submit"
            disabled={!canAdmin || addPartitions.isPending || Number(total) <= topic.partitionCount}
          >
            Add partitions
          </Button>
        </form>
        <div className="mt-2">
          <ErrorNote error={addPartitions.error} />
        </div>
        {addPartitions.isSuccess && (
          <p role="status" className="mt-2 text-sm text-success">
            Topic now has {addPartitions.data.partitionCount} partitions.
          </p>
        )}
      </section>

      <section aria-labelledby="reassign" className="rounded border border-border bg-card p-4">
        <h2 id="reassign" className="mb-2 text-sm font-medium">
          Move a partition to other brokers
        </h2>
        <p className="mb-3 text-xs text-muted-foreground">
          Sets the replica list (the first broker becomes the preferred leader). Data is copied in the
          background and can generate significant network traffic.
        </p>
        <form onSubmit={onReassign} className="flex flex-wrap items-end gap-2">
          <Field label="Partition">
            <select
              value={partition}
              onChange={(e) => setPartition(e.target.value)}
              disabled={!canAdmin}
              className="h-8 rounded border border-input bg-card px-2 text-sm"
            >
              {topic.partitions.map((p) => (
                <option key={p.partitionId} value={p.partitionId}>
                  {p.partitionId}
                </option>
              ))}
            </select>
          </Field>
          <Field label="Replica broker ids" hint="e.g. 2,3,1">
            <Input
              value={replicas}
              onChange={(e) => setReplicas(e.target.value)}
              className="w-40 font-mono"
              disabled={!canAdmin}
            />
          </Field>
          <Button type="submit" disabled={!canAdmin || reassign.isPending || !replicas}>
            Start reassignment
          </Button>
        </form>
        <div className="mt-2 flex flex-col gap-2">
          {replicaError && <ErrorNote error={{ message: replicaError }} />}
          <ErrorNote error={reassign.error} />
          {reassign.isSuccess && (
            <p role="status" className="text-sm text-success">
              Reassignment accepted.
            </p>
          )}
        </div>
        {moves.data && moves.data.length > 0 && (
          <div className="mt-3">
            <h3 className="mb-1 text-xs font-medium uppercase tracking-wide text-muted-foreground">
              In progress
            </h3>
            <DataTable
              caption="Reassignments in progress"
              columns={moveColumns}
              rows={moves.data}
              getRowId={(m) => String(m.partition)}
            />
          </div>
        )}
      </section>

      <section aria-labelledby="danger" className="rounded border border-destructive/50 bg-destructive/5 p-4">
        <h2 id="danger" className="mb-2 text-sm font-medium text-destructive">
          Delete topic
        </h2>
        <p className="mb-3 text-xs text-muted-foreground">
          Permanently deletes <span className="font-mono">{name}</span> and all of its data. This cannot be
          undone.
        </p>
        <form
          onSubmit={(e) => {
            e.preventDefault();
            remove.mutate(confirmName, { onSuccess: () => navigate("/topics") });
          }}
          className="flex items-end gap-2"
        >
          <Field label="Type the topic name to confirm">
            <Input
              value={confirmName}
              onChange={(e) => setConfirmName(e.target.value)}
              className="w-72 font-mono"
              autoComplete="off"
              spellCheck={false}
              disabled={!canAdmin}
            />
          </Field>
          <Button
            type="submit"
            variant="destructive"
            disabled={!canAdmin || confirmName !== name || remove.isPending}
          >
            Delete topic
          </Button>
        </form>
        <div className="mt-2">
          <ErrorNote error={remove.error} />
        </div>
      </section>
    </div>
  );
}
