import {
  DataTable,
  EmptyState,
  LoadingState,
  StatusBadge,
  formatClock,
  type Column,
} from "@kafka-nexus/ui-components";
import type { AuditEntry } from "@kafka-nexus/shared-dto";
import { QueryBoundary } from "../components/query-boundary";
import { useAbilities, useAudit } from "../lib/queries";

const TONE = { ok: "success", error: "danger", denied: "warning" } as const;

export function AuditPage() {
  const { isAdmin } = useAbilities();
  const audit = useAudit(isAdmin);

  if (!isAdmin) return <EmptyState title="Admin only" description="The audit log requires the admin role." />;

  const columns: Column<AuditEntry>[] = [
    {
      id: "at",
      header: "Time",
      sortValue: (e) => e.at,
      cell: (e) => (
        <span className="font-mono text-xs" title={e.at}>
          {formatClock(Date.parse(e.at))}
        </span>
      ),
    },
    {
      id: "actor",
      header: "Actor",
      sortValue: (e) => e.actor,
      cell: (e) => (
        <span>
          {e.actor} <span className="text-xs text-muted-foreground">({e.role})</span>
        </span>
      ),
    },
    {
      id: "action",
      header: "Action",
      sortValue: (e) => e.action,
      cell: (e) => <span className="font-mono">{e.action}</span>,
    },
    { id: "target", header: "Target", cell: (e) => <span className="font-mono">{e.target ?? "—"}</span> },
    { id: "cluster", header: "Cluster", cell: (e) => e.cluster ?? "—" },
    {
      id: "outcome",
      header: "Outcome",
      sortValue: (e) => e.outcome,
      cell: (e) => <StatusBadge tone={TONE[e.outcome]}>{e.outcome}</StatusBadge>,
    },
    {
      id: "details",
      header: "Details",
      cell: (e) => (
        <span className="break-all font-mono text-xs text-muted-foreground">
          {Object.keys(e.details).length ? JSON.stringify(e.details) : ""}
        </span>
      ),
    },
  ];

  return (
    <div className="flex min-h-0 flex-1 flex-col">
      <div className="border-b border-border px-4 py-2">
        <h1 className="text-base font-semibold">Audit log</h1>
        <p className="text-xs text-muted-foreground">
          Who changed what. Newest first; message contents are never recorded. The daemon keeps recent entries
          in memory and can also write them to a file (NEXUS_AUDIT_LOG_FILE).
        </p>
      </div>
      <QueryBoundary query={audit} label="Loading audit log…">
        {(rows) =>
          rows.length === 0 ? (
            <EmptyState title="No events yet" />
          ) : (
            <DataTable caption="Audit log" columns={columns} rows={rows} getRowId={(e) => e.id} />
          )
        }
      </QueryBoundary>
      {audit.isLoading && <LoadingState />}
    </div>
  );
}
