import { useMemo, useState } from "react";
import { useNavigate } from "react-router-dom";
import { Button, Input, TopicTable } from "@kafka-nexus/ui-components";
import { CreateTopicForm } from "../components/create-topic-form";
import { QueryBoundary } from "../components/query-boundary";
import { useCluster } from "../lib/cluster-context";
import { useAbilities, useTopics } from "../lib/queries";

export function TopicsPage() {
  const { clusterId } = useCluster();
  const query = useTopics(clusterId);
  const navigate = useNavigate();
  const { canAdmin } = useAbilities();
  const [creating, setCreating] = useState(false);
  const [filter, setFilter] = useState("");
  const [showInternal, setShowInternal] = useState(false);

  const rows = useMemo(
    () =>
      (query.data ?? []).filter(
        (t) => (showInternal || !t.isInternal) && t.name.toLowerCase().includes(filter.toLowerCase()),
      ),
    [query.data, filter, showInternal],
  );

  return (
    <div className="flex min-h-0 flex-1 flex-col">
      <div className="flex flex-wrap items-center gap-3 border-b border-border px-4 py-2">
        <h1 className="text-base font-semibold">Topics</h1>
        <Input
          className="max-w-xs"
          value={filter}
          onChange={(e) => setFilter(e.target.value)}
          placeholder="Filter by name"
          aria-label="Filter topics by name"
        />
        <label className="flex items-center gap-1.5 text-xs text-muted-foreground">
          <input type="checkbox" checked={showInternal} onChange={(e) => setShowInternal(e.target.checked)} />
          Show internal
        </label>
        <span className="ml-auto text-xs text-muted-foreground">
          {query.data ? `${rows.length} of ${query.data.length}` : ""}
        </span>
        {canAdmin && !creating && (
          <Button size="sm" variant="primary" onClick={() => setCreating(true)}>
            New topic
          </Button>
        )}
      </div>
      {creating && <CreateTopicForm onDone={() => setCreating(false)} />}
      <QueryBoundary query={query} label="Loading topics…">
        {() => (
          <TopicTable topics={rows} onSelect={(t) => navigate(`/topics/${encodeURIComponent(t.name)}`)} />
        )}
      </QueryBoundary>
    </div>
  );
}
