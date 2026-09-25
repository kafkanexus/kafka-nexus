import { useId } from "react";
import { cn } from "../lib";

export interface ClusterOption {
  id: string;
  name: string;
}

export function ClusterSelector({
  clusters,
  value,
  onChange,
  className,
}: {
  clusters: ClusterOption[];
  value: string | undefined;
  onChange: (id: string) => void;
  className?: string;
}) {
  const id = useId();

  return (
    <div className={cn("flex items-center gap-2", className)}>
      <label htmlFor={id} className="text-xs uppercase tracking-wide text-muted-foreground">
        Cluster
      </label>
      <select
        id={id}
        value={value ?? ""}
        onChange={(e) => onChange(e.target.value)}
        disabled={clusters.length === 0}
        className="h-8 rounded border border-input bg-card px-2 text-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
      >
        {clusters.length === 0 && <option value="">No clusters</option>}
        {clusters.map((c) => (
          <option key={c.id} value={c.id}>
            {c.name}
          </option>
        ))}
      </select>
    </div>
  );
}
