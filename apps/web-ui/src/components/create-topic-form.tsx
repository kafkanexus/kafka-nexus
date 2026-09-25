import { useState, type FormEvent } from "react";
import { useNavigate } from "react-router-dom";
import { Button, Input } from "@kafka-nexus/ui-components";
import { TopicNameSchema } from "@kafka-nexus/shared-dto";
import { useCluster } from "../lib/cluster-context";
import { useTopicMutation } from "../lib/queries";
import { ErrorNote, Field } from "./field";

export function CreateTopicForm({ onDone }: { onDone: () => void }) {
  const { clusterId } = useCluster();
  const navigate = useNavigate();
  const [name, setName] = useState("");
  const [partitions, setPartitions] = useState("3");
  const [rf, setRf] = useState("1");
  const [retentionMs, setRetentionMs] = useState("");

  const mutation = useTopicMutation(clusterId, (api, body: Parameters<typeof api.createTopic>[0]) =>
    api.createTopic(body, clusterId),
  );

  const nameOk = TopicNameSchema.safeParse(name).success;

  const submit = (e: FormEvent) => {
    e.preventDefault();
    mutation.mutate(
      {
        name,
        partitions: Number(partitions),
        replicationFactor: Number(rf),
        configs: retentionMs ? { "retention.ms": retentionMs } : {},
      },
      {
        onSuccess: (t) => {
          onDone();
          navigate(`/topics/${encodeURIComponent(t.name)}`);
        },
      },
    );
  };

  return (
    <form
      onSubmit={submit}
      aria-label="Create topic"
      className="flex flex-col gap-3 border-b border-border bg-card px-4 py-3"
    >
      <div className="flex flex-wrap items-end gap-3">
        <Field
          label="Topic name"
          hint={
            name && !nameOk ? (
              <span className="text-destructive">Letters, digits, . _ - only (max 249)</span>
            ) : undefined
          }
        >
          <Input
            value={name}
            onChange={(e) => setName(e.target.value)}
            className="w-64 font-mono"
            spellCheck={false}
            autoFocus
          />
        </Field>
        <Field label="Partitions">
          <Input
            type="number"
            min={1}
            value={partitions}
            onChange={(e) => setPartitions(e.target.value)}
            className="w-24"
          />
        </Field>
        <Field label="Replication factor">
          <Input type="number" min={1} value={rf} onChange={(e) => setRf(e.target.value)} className="w-24" />
        </Field>
        <Field label="retention.ms (optional)">
          <Input
            value={retentionMs}
            onChange={(e) => setRetentionMs(e.target.value)}
            className="w-40 font-mono"
            placeholder="broker default"
          />
        </Field>
        <Button type="submit" variant="primary" disabled={!nameOk || mutation.isPending}>
          {mutation.isPending ? "Creating…" : "Create topic"}
        </Button>
        <Button type="button" variant="ghost" onClick={onDone}>
          Cancel
        </Button>
      </div>
      <ErrorNote error={mutation.error} />
    </form>
  );
}
