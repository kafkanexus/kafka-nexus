import { useState, type FormEvent } from "react";
import { Button, DataTable, Input, StatusBadge, type Column } from "@kafka-nexus/ui-components";
import type { TopicConfigEntry, TopicConfigs, TopicConfigUpdateResult } from "@kafka-nexus/shared-dto";
import { ApiError } from "../lib/api";
import { useCluster } from "../lib/cluster-context";
import { useUpdateTopicConfigs } from "../lib/queries";

/** Sensible starting points; any valid Kafka topic config key can be typed into the free-form field. */
const SUGGESTED_KEYS = [
  "retention.ms",
  "cleanup.policy",
  "retention.bytes",
  "max.message.bytes",
  "segment.ms",
  "min.insync.replicas",
];

export function TopicConfigEditor({ topic, configs }: { topic: string; configs: TopicConfigs }) {
  const { clusterId } = useCluster();
  const mutation = useUpdateTopicConfigs(clusterId, topic);
  const [key, setKey] = useState("retention.ms");
  const [value, setValue] = useState("");
  const [result, setResult] = useState<TopicConfigUpdateResult>();
  const [needsConfirm, setNeedsConfirm] = useState(false);

  const submit = (opts: { dryRun?: boolean; allowDestructive?: boolean }) => {
    setResult(undefined);
    mutation.mutate(
      {
        configs: { [key]: value },
        dryRun: opts.dryRun ?? false,
        allowDestructive: opts.allowDestructive ?? false,
      },
      {
        onSuccess: (r) => {
          setResult(r);
          setNeedsConfirm(false);
          if (r.applied) setValue("");
        },
        onError: (e) =>
          setNeedsConfirm(
            e instanceof ApiError && e.body.code === "DESTRUCTIVE_CHANGE_REQUIRES_CONFIRMATION",
          ),
      },
    );
  };

  const columns: Column<TopicConfigEntry>[] = [
    {
      id: "name",
      header: "Key",
      sortValue: (e) => e.name,
      cell: (e) => <span className="font-mono">{e.name}</span>,
    },
    {
      id: "value",
      header: "Value",
      cell: (e) => <span className="break-all font-mono">{e.sensitive ? "(hidden)" : (e.value ?? "—")}</span>,
    },
    {
      id: "source",
      header: "Source",
      // Overrides first (the settings someone actually chose), then everything else by name.
      sortValue: (e) => `${e.isOverride ? 0 : 1}-${e.name}`,
      cell: (e) =>
        e.isOverride ? (
          <StatusBadge tone="info">topic override</StatusBadge>
        ) : (
          <span className="text-xs text-muted-foreground">{e.source.replaceAll("_", " ").toLowerCase()}</span>
        ),
    },
    { id: "ro", header: "", cell: (e) => (e.readOnly ? <StatusBadge>read-only</StatusBadge> : null) },
  ];

  const onFormSubmit = (e: FormEvent) => {
    e.preventDefault();
    submit({});
  };
  const err = mutation.error instanceof ApiError ? mutation.error : undefined;

  return (
    <div className="flex flex-col gap-4 p-4">
      <form
        onSubmit={onFormSubmit}
        aria-label="Update topic configuration"
        className="flex flex-wrap items-end gap-2 rounded border border-border bg-card p-3"
      >
        <label className="flex flex-col gap-1 text-xs text-muted-foreground">
          Config key
          <Input
            list="config-keys"
            value={key}
            onChange={(e) => setKey(e.target.value)}
            className="w-56 font-mono"
            spellCheck={false}
          />
          <datalist id="config-keys">
            {SUGGESTED_KEYS.map((k) => (
              <option key={k} value={k} />
            ))}
          </datalist>
        </label>
        <label className="flex flex-col gap-1 text-xs text-muted-foreground">
          New value
          <Input
            value={value}
            onChange={(e) => setValue(e.target.value)}
            className="w-56 font-mono"
            spellCheck={false}
          />
        </label>
        <Button
          type="button"
          onClick={() => submit({ dryRun: true })}
          disabled={!key || !value || mutation.isPending}
        >
          Validate
        </Button>
        <Button type="submit" variant="primary" disabled={!key || !value || mutation.isPending}>
          Apply
        </Button>
        <p className="w-full text-xs text-muted-foreground">
          Only the key you set changes; other overrides are preserved. Changes that can delete data (shorter
          retention, cleanup policy) ask for confirmation.
        </p>
      </form>

      {needsConfirm && err && (
        <div
          role="alertdialog"
          aria-label="Confirm destructive change"
          className="flex flex-wrap items-center gap-3 rounded border border-warning/50 bg-warning/10 p-3 text-sm"
        >
          <span className="flex-1">{err.body.message}</span>
          <Button variant="destructive" onClick={() => submit({ allowDestructive: true })}>
            Apply anyway
          </Button>
          <Button variant="ghost" onClick={() => setNeedsConfirm(false)}>
            Cancel
          </Button>
        </div>
      )}
      {err && !needsConfirm && (
        <div role="alert" className="rounded border border-destructive/40 bg-destructive/10 p-3 text-sm">
          <strong className="font-medium">{err.body.code}</strong>: {err.body.message}
        </div>
      )}
      {result && (
        <div role="status" className="rounded border border-success/40 bg-success/10 p-3 text-sm">
          {result.changes.length === 0
            ? "No change: the value already matches."
            : result.dryRun
              ? `Valid (dry run, nothing applied): ${result.changes.map((c) => `${c.key} ${c.from ?? "default"} → ${c.to}`).join(", ")}`
              : `Applied: ${result.changes.map((c) => `${c.key} ${c.from ?? "default"} → ${c.to}`).join(", ")}`}
        </div>
      )}

      <section className="rounded border border-border bg-card">
        <h2 className="border-b border-border px-3 py-2 text-sm font-medium">Effective configuration</h2>
        <DataTable
          caption="Topic configuration"
          columns={columns}
          rows={configs.entries}
          getRowId={(e) => e.name}
          initialSort={{ columnId: "source", direction: "asc" }}
        />
      </section>
    </div>
  );
}
