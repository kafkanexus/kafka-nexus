import { useVirtualizer } from "@tanstack/react-virtual";
import { ArrowDownToLine, Copy } from "lucide-react";
import { useEffect, useMemo, useRef, useState } from "react";
import type { KafkaMessagePayload, MessageData } from "@kafka-nexus/shared-dto";
import { cn, formatBytes, formatClock } from "../lib";
import { EmptyState } from "./states";
import { Button, StatusBadge } from "./primitives";

const ROW_HEIGHT = 28;

export const messageKey = (m: KafkaMessagePayload) => `${m.topic}:${m.partition}:${m.offset}`;

/** Human-readable rendering of a message value/key according to the detected format. */
export function formatMessageData(
  data: MessageData | null,
  format: KafkaMessagePayload["valueFormat"] = "text",
): string {
  if (!data) return "∅ (null)";

  if (data.sizeBytes === 0) return "(empty)";

  if (data.encoding === "base64") return data.data;

  if (format === "json" && !data.truncated) {
    try {
      return JSON.stringify(JSON.parse(data.data), null, 2);
    } catch {
      /* fall through to raw text */
    }
  }

  return data.data;
}

const oneLine = (d: MessageData | null) =>
  d ? (d.encoding === "base64" ? `<binary ${formatBytes(d.sizeBytes)}>` : d.data.replace(/\s+/g, " ")) : "∅";

export interface MessageViewerProps {
  /** Oldest → newest. The owner is responsible for bounding this list (see the web-ui MessageBuffer). */
  messages: KafkaMessagePayload[];
  follow: boolean;
  onFollowChange: (follow: boolean) => void;
  /** Number of older messages evicted from the bounded buffer. */
  evicted?: number;
  className?: string;
}

/**
 * Virtualized message list + detail pane. Only the visible rows are in the DOM, so it stays fast
 * with thousands of buffered messages.
 */
export function MessageViewer({
  messages,
  follow,
  onFollowChange,
  evicted = 0,
  className,
}: MessageViewerProps) {
  const scrollRef = useRef<HTMLDivElement>(null);
  const [selectedKey, setSelectedKey] = useState<string | null>(null);

  const selected = useMemo(
    () => messages.find((m) => messageKey(m) === selectedKey) ?? null,
    [messages, selectedKey],
  );

  const virtualizer = useVirtualizer({
    count: messages.length,
    getScrollElement: () => scrollRef.current,
    estimateSize: () => ROW_HEIGHT,
    overscan: 12,
    initialRect: { width: 800, height: 400 },
  });

  useEffect(() => {
    if (follow && messages.length > 0) virtualizer.scrollToIndex(messages.length - 1, { align: "end" });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [follow, messages.length]);

  const onScroll = () => {
    const el = scrollRef.current;

    if (el && follow && el.scrollHeight - el.scrollTop - el.clientHeight > ROW_HEIGHT * 2)
      onFollowChange(false);
  };

  return (
    <div className={cn("flex min-h-0 flex-1 flex-col", className)}>
      <div className="flex items-center justify-between border-b border-border px-3 py-1 text-xs text-muted-foreground">
        <span aria-live="polite">
          {messages.length.toLocaleString("en-US")} buffered
          {evicted > 0 && <> · {evicted.toLocaleString("en-US")} older dropped</>}
        </span>
        <Button
          size="sm"
          variant={follow ? "primary" : "outline"}
          aria-pressed={follow}
          onClick={() => onFollowChange(!follow)}
        >
          <ArrowDownToLine aria-hidden className="h-3.5 w-3.5" />
          Follow
        </Button>
      </div>

      {messages.length === 0 ? (
        <EmptyState
          title="Waiting for messages"
          description="New records on this topic will appear here as they arrive."
        />
      ) : (
        <div className="grid min-h-0 flex-1 grid-rows-[minmax(0,1fr)_auto]">
          <div
            ref={scrollRef}
            onScroll={onScroll}
            role="listbox"
            aria-label="Kafka messages"
            className="min-h-0 overflow-auto font-mono text-xs"
          >
            <div style={{ height: virtualizer.getTotalSize(), position: "relative" }}>
              {virtualizer.getVirtualItems().map((v) => {
                const m = messages[v.index]!;
                const key = messageKey(m);
                const isSel = key === selectedKey;

                return (
                  <div
                    key={key}
                    role="option"
                    aria-selected={isSel}
                    tabIndex={0}
                    onClick={() => setSelectedKey(key)}
                    onKeyDown={(e) => {
                      if (e.key === "Enter" || e.key === " ") {
                        e.preventDefault();
                        setSelectedKey(key);
                      } else if (e.key === "ArrowDown" || e.key === "ArrowUp") {
                        e.preventDefault();

                        const sib =
                          e.key === "ArrowDown"
                            ? e.currentTarget.nextElementSibling
                            : e.currentTarget.previousElementSibling;

                        (sib as HTMLElement | null)?.focus();
                      }
                    }}
                    style={{
                      position: "absolute",
                      top: 0,
                      left: 0,
                      width: "100%",
                      height: v.size,
                      transform: `translateY(${v.start}px)`,
                    }}
                    className={cn(
                      "flex cursor-pointer items-center gap-3 border-b border-border/40 px-3 hover:bg-muted/60 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring",
                      isSel && "bg-primary/10",
                    )}
                  >
                    <span className="w-24 shrink-0 text-muted-foreground">{formatClock(m.timestampMs)}</span>
                    <span className="w-8 shrink-0 text-right">p{m.partition}</span>
                    <span className="w-20 shrink-0 text-right text-muted-foreground">@{m.offset}</span>
                    <span className="w-32 shrink-0 truncate text-primary">{oneLine(m.key)}</span>
                    <span className="min-w-0 flex-1 truncate">
                      {m.decoded?.json ? m.decoded.json.replace(/\s+/g, " ") : oneLine(m.value)}
                    </span>
                  </div>
                );
              })}
            </div>
          </div>
          {selected && <MessageDetail message={selected} />}
        </div>
      )}
    </div>
  );
}

export function MessageDetail({ message }: { message: KafkaMessagePayload }) {
  const [view, setView] = useState<"decoded" | "raw">("decoded");
  const decoded = message.decoded;
  const showDecoded = view === "decoded" && !!decoded?.json;
  const value = showDecoded ? decoded!.json! : formatMessageData(message.value, message.valueFormat);

  const copy = () => {
    try {
      void navigator.clipboard?.writeText(value);
    } catch {
      /* clipboard unavailable (e.g. inside a webview) */
    }
  };

  return (
    <section
      aria-label="Message detail"
      className="max-h-[50vh] min-h-[8rem] overflow-auto border-t border-border bg-card p-3 text-xs"
    >
      <div className="mb-2 flex flex-wrap items-center gap-2">
        <span className="font-mono">
          {message.topic}[{message.partition}] @{message.offset}
        </span>
        <span className="text-muted-foreground">{message.timestamp}</span>
        <StatusBadge tone="info">{message.valueFormat}</StatusBadge>
        {message.schemaId !== undefined && <StatusBadge>schema #{message.schemaId}</StatusBadge>}
        {decoded?.json && <StatusBadge tone="success">decoded · {decoded.format}</StatusBadge>}
        {decoded?.json && (
          <span
            role="group"
            aria-label="Value view"
            className="inline-flex overflow-hidden rounded border border-input"
          >
            {(["decoded", "raw"] as const).map((v) => (
              <button
                key={v}
                type="button"
                aria-pressed={view === v}
                onClick={() => setView(v)}
                className={cn(
                  "px-2 py-0.5 capitalize",
                  view === v ? "bg-primary text-primary-foreground" : "hover:bg-muted",
                )}
              >
                {v}
              </button>
            ))}
          </span>
        )}
        {decoded?.error && (
          <StatusBadge tone="warning" title={decoded.error}>
            decode failed
          </StatusBadge>
        )}
        {message.value?.truncated && (
          <StatusBadge tone="warning">truncated ({formatBytes(message.value.sizeBytes)} total)</StatusBadge>
        )}
        <Button size="sm" className="ml-auto" onClick={copy} aria-label="Copy value">
          <Copy aria-hidden className="h-3.5 w-3.5" />
          Copy value
        </Button>
      </div>
      <dl className="mb-2 grid grid-cols-[6rem_1fr] gap-x-3 gap-y-1">
        <dt className="text-muted-foreground">Key</dt>
        <dd className="break-all font-mono">{formatMessageData(message.key, "text")}</dd>
        <dt className="text-muted-foreground">Headers</dt>
        <dd className="font-mono">
          {message.headers.length === 0
            ? "—"
            : message.headers.map((h, i) => (
                <div key={`${h.key}-${i}`}>
                  {h.key}=
                  {h.value
                    ? h.value.encoding === "base64"
                      ? `<base64> ${h.value.data}`
                      : h.value.data
                    : "∅"}
                </div>
              ))}
        </dd>
      </dl>
      <pre className="whitespace-pre-wrap break-all rounded border border-border bg-background p-2 font-mono">
        {value}
      </pre>
    </section>
  );
}
