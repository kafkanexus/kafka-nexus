import { useState, type FormEvent } from "react";
import { Button, Input } from "@kafka-nexus/ui-components";
import type { ProduceResult } from "@kafka-nexus/shared-dto";
import { useCluster } from "../lib/cluster-context";
import { useAbilities, useTopicMutation } from "../lib/queries";
import { ErrorNote, Field, ReadOnlyNotice } from "./field";

/** "name: value" per line → headers object. Blank lines ignored; invalid lines reported. */
export function parseHeaders(text: string): { headers: Record<string, string>; error?: string } {
  const headers: Record<string, string> = {};

  for (const [i, raw] of text.split("\n").entries()) {
    const line = raw.trim();

    if (!line) continue;

    const idx = line.indexOf(":");

    if (idx < 1) return { headers, error: `Header line ${i + 1} must look like "name: value"` };

    headers[line.slice(0, idx).trim()] = line.slice(idx + 1).trim();
  }

  return { headers };
}

const looksLikeJson = (v: string) => /^\s*[{[]/.test(v);

const validJson = (v: string) => {
  try {
    JSON.parse(v);

    return true;
  } catch {
    return false;
  }
};

export function ProducePanel({ topic, partitions }: { topic: string; partitions: number[] }) {
  const { clusterId } = useCluster();
  const { canOperate, readOnly } = useAbilities();
  const [key, setKey] = useState("");
  const [value, setValue] = useState("");
  const [headersText, setHeadersText] = useState("");
  const [partition, setPartition] = useState<string>("auto");
  const [encoding, setEncoding] = useState<"utf8" | "base64">("utf8");
  const [tombstone, setTombstone] = useState(false);
  const [result, setResult] = useState<ProduceResult>();
  const [formError, setFormError] = useState<string>();

  const mutation = useTopicMutation(
    clusterId,
    (api, body: Parameters<typeof api.produce>[1]) => api.produce(topic, body, clusterId),
    (qc) => void qc.invalidateQueries({ queryKey: ["topic"] }),
  );

  const submit = (e: FormEvent) => {
    e.preventDefault();
    setResult(undefined);
    const h = parseHeaders(headersText);

    if (h.error) return setFormError(h.error);

    setFormError(undefined);
    mutation.mutate(
      {
        key: key === "" ? null : key,
        value: tombstone ? null : value,
        encoding,
        headers: h.headers,
        partition: partition === "auto" ? undefined : Number(partition),
      },
      { onSuccess: setResult },
    );
  };

  const jsonWarning = encoding === "utf8" && !tombstone && looksLikeJson(value) && !validJson(value);

  return (
    <div className="flex flex-col gap-4 p-4">
      {!canOperate && (
        <ReadOnlyNotice
          reason={
            readOnly
              ? "The daemon is in read-only mode: producing is disabled."
              : "Producing requires the operator or admin role."
          }
        />
      )}
      <form
        onSubmit={submit}
        aria-label="Produce a message"
        className="flex max-w-3xl flex-col gap-3 rounded border border-border bg-card p-4"
      >
        <div className="grid grid-cols-1 gap-3 sm:grid-cols-3">
          <Field label="Key (optional)">
            <Input
              value={key}
              onChange={(e) => setKey(e.target.value)}
              className="font-mono"
              spellCheck={false}
              disabled={!canOperate}
            />
          </Field>
          <Field label="Partition">
            <select
              value={partition}
              onChange={(e) => setPartition(e.target.value)}
              disabled={!canOperate}
              className="h-8 rounded border border-input bg-card px-2 text-sm"
            >
              <option value="auto">Automatic (by key)</option>
              {partitions.map((p) => (
                <option key={p} value={p}>
                  {p}
                </option>
              ))}
            </select>
          </Field>
          <Field label="Encoding">
            <select
              value={encoding}
              onChange={(e) => setEncoding(e.target.value as "utf8" | "base64")}
              disabled={!canOperate}
              className="h-8 rounded border border-input bg-card px-2 text-sm"
            >
              <option value="utf8">Text (UTF-8)</option>
              <option value="base64">Binary (base64)</option>
            </select>
          </Field>
        </div>
        <Field
          label="Value"
          hint={
            jsonWarning ? (
              <span className="text-warning">
                This looks like JSON but is not valid JSON. It will be sent as-is.
              </span>
            ) : undefined
          }
        >
          <textarea
            value={tombstone ? "" : value}
            onChange={(e) => setValue(e.target.value)}
            disabled={!canOperate || tombstone}
            rows={8}
            spellCheck={false}
            className="rounded border border-input bg-transparent p-2 font-mono text-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:opacity-50"
            placeholder={tombstone ? "(null: tombstone)" : '{"id": 1}'}
          />
        </Field>
        <Field label="Headers (one “name: value” per line)">
          <textarea
            value={headersText}
            onChange={(e) => setHeadersText(e.target.value)}
            disabled={!canOperate}
            rows={3}
            spellCheck={false}
            className="rounded border border-input bg-transparent p-2 font-mono text-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
          />
        </Field>
        <label className="flex items-center gap-2 text-xs text-muted-foreground">
          <input
            type="checkbox"
            checked={tombstone}
            onChange={(e) => setTombstone(e.target.checked)}
            disabled={!canOperate}
          />
          Send a tombstone (null value, deletes the key on compacted topics)
        </label>
        <div className="flex items-center gap-3">
          <Button
            type="submit"
            variant="primary"
            disabled={!canOperate || mutation.isPending || (!tombstone && value === "")}
          >
            {mutation.isPending ? "Sending…" : "Send message"}
          </Button>
          <span className="text-xs text-muted-foreground">
            Sent with acks=all. Recorded in the audit log (contents are not).
          </span>
        </div>
      </form>
      {formError && <ErrorNote error={{ message: formError }} />}
      <ErrorNote error={mutation.error} />
      {result && (
        <div role="status" className="rounded border border-success/40 bg-success/10 p-3 text-sm">
          Produced to <span className="font-mono">{result.topic}</span> partition {result.partition} at offset{" "}
          <span className="font-mono">{result.offset}</span> ({result.sizeBytes} bytes).
        </div>
      )}
    </div>
  );
}
