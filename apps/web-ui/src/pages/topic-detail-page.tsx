import { useState } from "react";
import { Link, useParams, useSearchParams } from "react-router-dom";
import {
  Button,
  EmptyState,
  ErrorState,
  MessageViewer,
  PartitionTable,
  Sparkline,
  StatusBadge,
  cn,
  formatCount,
} from "@kafka-nexus/ui-components";
import type { TailStart, TopicSubscribeInput } from "@kafka-nexus/shared-dto";
import { ProducePanel } from "../components/produce-panel";
import { QueryBoundary } from "../components/query-boundary";
import { TopicSettings } from "../components/topic-settings";
import { TopicConfigEditor } from "../components/topic-config-editor";
import { useCluster } from "../lib/cluster-context";
import { useAbilities, useThroughputHistory, useTopic, useTopicConfigs } from "../lib/queries";
import { useTopicStream } from "../realtime/realtime-provider";

const TABS = [
  { id: "partitions", label: "Partitions" },
  { id: "config", label: "Configuration" },
  { id: "messages", label: "Messages" },
  { id: "produce", label: "Produce" },
  { id: "settings", label: "Settings", adminOnly: true },
] as const;

type TabId = (typeof TABS)[number]["id"];

function MessagesTab({ topic, partitions }: { topic: string; partitions: number[] }) {
  const { clusterId } = useCluster();
  const [partition, setPartition] = useState<number | "all">("all");
  const [startKind, setStartKind] = useState<TailStart["type"]>("last");
  const [running, setRunning] = useState(false);
  const [follow, setFollow] = useState(true);

  const start: TailStart = startKind === "last" ? { type: "last", count: 100 } : { type: startKind };

  const params: TopicSubscribeInput | null =
    running && clusterId
      ? { cluster: clusterId, topic, partition: partition === "all" ? undefined : partition, start }
      : null;

  const stream = useTopicStream(params);

  return (
    <div className="flex min-h-0 flex-1 flex-col">
      <div className="flex flex-wrap items-center gap-3 border-b border-border px-4 py-2 text-xs">
        <label className="flex items-center gap-1.5">
          Partition
          <select
            className="h-7 rounded border border-input bg-card px-1"
            value={partition}
            disabled={running}
            onChange={(e) => setPartition(e.target.value === "all" ? "all" : Number(e.target.value))}
          >
            <option value="all">All</option>
            {partitions.map((p) => (
              <option key={p} value={p}>
                {p}
              </option>
            ))}
          </select>
        </label>
        <label className="flex items-center gap-1.5">
          Start from
          <select
            className="h-7 rounded border border-input bg-card px-1"
            value={startKind}
            disabled={running}
            onChange={(e) => setStartKind(e.target.value as TailStart["type"])}
          >
            <option value="last">Last 100 per partition</option>
            <option value="latest">Latest (new only)</option>
            <option value="earliest">Earliest</option>
          </select>
        </label>
        <Button size="sm" variant={running ? "outline" : "primary"} onClick={() => setRunning((r) => !r)}>
          {running ? "Stop" : "Start tailing"}
        </Button>
        <Button size="sm" variant="ghost" onClick={stream.clear} disabled={stream.messages.length === 0}>
          Clear
        </Button>
        <span
          className={cn("ml-auto", stream.status === "streaming" ? "text-success" : "text-muted-foreground")}
          aria-live="polite"
        >
          {running
            ? {
                idle: "",
                starting: "Starting consumer…",
                streaming: "Streaming",
                ended: "Stream ended",
                error: "Stream failed",
              }[stream.status]
            : "Stopped"}
        </span>
      </div>
      {stream.gapDetected && (
        <div
          role="status"
          className="border-b border-warning/40 bg-warning/10 px-4 py-1 text-xs text-warning"
        >
          Connection was interrupted and resumed; records produced in between are not shown.
        </div>
      )}
      {stream.error && <ErrorState title="Stream error" error={stream.error} />}
      {!running && stream.messages.length === 0 ? (
        <EmptyState
          title="Not tailing"
          description="Start tailing to inspect live records. Tailing uses a temporary consumer group and never commits offsets."
        />
      ) : (
        <MessageViewer
          messages={stream.messages}
          evicted={stream.evicted}
          follow={follow}
          onFollowChange={setFollow}
        />
      )}
    </div>
  );
}

export function TopicDetailPage() {
  const { name = "" } = useParams();
  const { clusterId } = useCluster();
  const [search, setSearch] = useSearchParams();
  const { isAdmin } = useAbilities();
  const tabs = TABS.filter((t) => !("adminOnly" in t) || isAdmin);
  const tab = (tabs.find((t) => t.id === search.get("tab"))?.id ?? "partitions") as TabId;
  const topic = useTopic(clusterId, name);
  const throughput = useThroughputHistory(clusterId, name);
  const configs = useTopicConfigs(clusterId, name);

  return (
    <div className="flex min-h-0 flex-1 flex-col">
      <div className="flex flex-wrap items-center gap-3 border-b border-border px-4 pt-3">
        <Link to="/topics" className="text-xs text-muted-foreground hover:text-foreground">
          ← Topics
        </Link>
        <h1 className="font-mono text-base font-semibold">{name}</h1>
        {topic.data && (
          <span className="flex items-center gap-2 text-xs text-muted-foreground">
            {topic.data.partitionCount} partitions · RF {topic.data.replicationFactor} ·{" "}
            {formatCount(topic.data.partitions.reduce((n, p) => n + Number(p.messageCount ?? 0), 0))} records
            {topic.data.underReplicatedPartitions > 0 && (
              <StatusBadge tone="warning">
                {topic.data.underReplicatedPartitions} under-replicated
              </StatusBadge>
            )}
          </span>
        )}
        {throughput.data && throughput.data.points.length >= 2 && (
          <Sparkline
            className="ml-auto"
            label="records/s"
            points={throughput.data.points}
            format={(v) => (v >= 100 ? Math.round(v).toLocaleString("en-US") : v.toFixed(1))}
            width={120}
            height={28}
          />
        )}
        <div role="tablist" aria-label="Topic sections" className="flex w-full gap-1">
          {tabs.map((t) => (
            <button
              key={t.id}
              role="tab"
              id={`tab-${t.id}`}
              aria-selected={tab === t.id}
              aria-controls="tabpanel"
              onClick={() => setSearch({ tab: t.id }, { replace: true })}
              className={cn(
                "border-b-2 px-3 py-1.5 text-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
                tab === t.id
                  ? "border-primary font-medium text-primary"
                  : "border-transparent text-muted-foreground hover:text-foreground",
              )}
            >
              {t.label}
            </button>
          ))}
        </div>
      </div>
      <div
        id="tabpanel"
        role="tabpanel"
        aria-labelledby={`tab-${tab}`}
        className="flex min-h-0 flex-1 flex-col overflow-auto"
      >
        {tab === "partitions" && (
          <QueryBoundary query={topic} label="Loading partitions…">
            {(t) => <PartitionTable partitions={t.partitions} />}
          </QueryBoundary>
        )}
        {tab === "config" && (
          <QueryBoundary query={configs} label="Loading configuration…">
            {(c) => <TopicConfigEditor topic={name} configs={c} />}
          </QueryBoundary>
        )}
        {tab === "produce" && (
          <ProducePanel topic={name} partitions={topic.data?.partitions.map((p) => p.partitionId) ?? []} />
        )}
        {tab === "settings" && (
          <QueryBoundary query={topic} label="Loading topic…">
            {(t) => <TopicSettings topic={t} />}
          </QueryBoundary>
        )}
        {tab === "messages" && (
          <MessagesTab topic={name} partitions={topic.data?.partitions.map((p) => p.partitionId) ?? []} />
        )}
      </div>
    </div>
  );
}
