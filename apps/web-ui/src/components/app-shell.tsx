import {
  Activity,
  Boxes,
  LayoutDashboard,
  ListTree,
  Lock,
  Moon,
  ScrollText,
  ShieldCheck,
  Sun,
  Users,
} from "lucide-react";
import { LinkStatus } from "@kafka-nexus/shared-dto";
import { useMemo, useRef, useState, type ReactNode } from "react";
import { NavLink, Outlet, useNavigate } from "react-router-dom";
import {
  Button,
  ClusterSelector,
  ClusterStateIndicator,
  ConnectionIndicator,
  ErrorState,
  Input,
  StatusBadge,
  cn,
} from "@kafka-nexus/ui-components";
import { useEmbedded } from "../embed/embedded";
import { ApiError } from "../lib/api";
import { useCluster } from "../lib/cluster-context";
import { TokenPrompt } from "./query-boundary";
import { useAbilities, useClusterStatus, useTopics } from "../lib/queries";
import { useTheme } from "../lib/theme";
import { useRealtimeState } from "../realtime/realtime-provider";
import { useHotkey } from "../lib/hotkeys";

const navItem = ({ isActive }: { isActive: boolean }) =>
  cn(
    "flex items-center gap-2 rounded px-2 py-1.5 text-sm hover:bg-muted focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
    isActive && "bg-muted font-medium text-primary",
  );

function ClusterExplorer() {
  const { clusterId } = useCluster();
  const topics = useTopics(clusterId);
  const [filter, setFilter] = useState("");
  const ref = useRef<HTMLInputElement>(null);

  useHotkey("/", () => ref.current?.focus());

  const visible = useMemo(
    () =>
      (topics.data ?? [])
        .filter((t) => !t.isInternal && t.name.toLowerCase().includes(filter.toLowerCase()))
        .slice(0, 200),
    [topics.data, filter],
  );

  return (
    <div className="flex min-h-0 flex-1 flex-col gap-2">
      <div className="px-1 text-xs uppercase tracking-wide text-muted-foreground">Topics</div>
      <Input
        ref={ref}
        value={filter}
        onChange={(e) => setFilter(e.target.value)}
        placeholder="Filter…  ( / )"
        aria-label="Filter topics"
      />
      <nav aria-label="Topic explorer" className="min-h-0 flex-1 overflow-auto">
        {topics.isLoading && <p className="px-2 py-1 text-xs text-muted-foreground">Loading…</p>}
        {topics.data && visible.length === 0 && (
          <p className="px-2 py-1 text-xs text-muted-foreground">No matching topics</p>
        )}
        <ul>
          {visible.map((t) => (
            <li key={t.name}>
              <NavLink
                to={`/topics/${encodeURIComponent(t.name)}`}
                className={({ isActive }) =>
                  cn(
                    "block truncate rounded px-2 py-1 font-mono text-xs hover:bg-muted focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
                    isActive && "bg-muted text-primary",
                  )
                }
                title={t.name}
              >
                {t.name}
              </NavLink>
            </li>
          ))}
        </ul>
      </nav>
    </div>
  );
}

export function AppShell(): ReactNode {
  const { clusters, clusterId, setClusterId, error: clustersError } = useCluster();
  const link = useRealtimeState();
  const status = useClusterStatus(clusterId);

  // Cached cluster state must not be presented as current while we can't reach the daemon.
  const stale =
    link.status === LinkStatus.reconnecting || link.status === LinkStatus.disconnected || status.isError;

  const { embedded } = useEmbedded();
  const [theme, toggleTheme] = useTheme(!embedded);
  const { me, readOnly, isAdmin } = useAbilities();
  const navigate = useNavigate();

  useHotkey("g", () => navigate("/"), { chord: "o" });
  useHotkey("g", () => navigate("/topics"), { chord: "t" });
  useHotkey("g", () => navigate("/consumer-groups"), { chord: "c" });

  return (
    <div className="grid h-full grid-rows-[auto_minmax(0,1fr)] bg-background">
      <a href="#main" className="sr-only focus:not-sr-only focus:absolute focus:z-50 focus:bg-card focus:p-2">
        Skip to content
      </a>
      <header className="flex flex-wrap items-center gap-x-4 gap-y-1 border-b border-border bg-card px-3 py-1.5">
        <div className="flex items-center gap-2 font-semibold">
          <Boxes aria-hidden className="h-5 w-5 text-primary" />
          Kafka Nexus
        </div>
        <ClusterSelector
          clusters={clusters.map((c) => ({ id: c.id, name: c.name }))}
          value={clusterId}
          onChange={setClusterId}
        />
        {status.data &&
          (stale ? (
            <StatusBadge
              tone="warning"
              title="The daemon is unreachable, so the last known cluster state may be out of date"
            >
              Status stale
            </StatusBadge>
          ) : (
            <ClusterStateIndicator state={status.data.state} />
          ))}
        <div className="ml-auto flex items-center gap-3">
          {me && me.authRequired && (
            <span className="text-xs text-muted-foreground" title={`Signed in as ${me.name}`}>
              {me.name} · {me.role}
            </span>
          )}
          {readOnly && (
            <StatusBadge tone="warning" title="The daemon rejects all changes">
              <Lock aria-hidden className="h-3 w-3" />
              Read-only
            </StatusBadge>
          )}
          <ConnectionIndicator state={link.status} />
          {!embedded && (
            <Button
              size="icon"
              variant="ghost"
              onClick={toggleTheme}
              aria-label={theme === "dark" ? "Switch to light theme" : "Switch to dark theme"}
            >
              {theme === "dark" ? (
                <Sun aria-hidden className="h-4 w-4" />
              ) : (
                <Moon aria-hidden className="h-4 w-4" />
              )}
            </Button>
          )}
        </div>
      </header>

      <div className="grid min-h-0 grid-cols-1 md:grid-cols-[15rem_minmax(0,1fr)]">
        <aside className="hidden min-h-0 flex-col gap-3 border-r border-border p-2 md:flex">
          <nav aria-label="Primary" className="flex flex-col gap-0.5">
            <NavLink to="/" end className={navItem}>
              <LayoutDashboard aria-hidden className="h-4 w-4" />
              Overview
            </NavLink>
            <NavLink to="/topics" className={navItem}>
              <ListTree aria-hidden className="h-4 w-4" />
              Topics
            </NavLink>
            <NavLink to="/consumer-groups" className={navItem}>
              <Users aria-hidden className="h-4 w-4" />
              Consumer groups
            </NavLink>
            {isAdmin && (
              <>
                <NavLink to="/acls" className={navItem}>
                  <ShieldCheck aria-hidden className="h-4 w-4" />
                  ACLs
                </NavLink>
                <NavLink to="/audit" className={navItem}>
                  <ScrollText aria-hidden className="h-4 w-4" />
                  Audit log
                </NavLink>
              </>
            )}
          </nav>
          <ClusterExplorer />
        </aside>
        <main id="main" className="flex min-h-0 min-w-0 flex-col overflow-auto">
          {link.status !== LinkStatus.connected && link.status !== LinkStatus.connecting && (
            <div
              role="status"
              className="flex items-center gap-2 border-b border-warning/40 bg-warning/10 px-3 py-1 text-xs text-warning"
            >
              <Activity aria-hidden className="h-3.5 w-3.5" />
              Realtime updates are paused ({link.error ?? "connection lost"}). Data on screen may be stale;
              reconnecting automatically.
            </div>
          )}
          {clustersError instanceof ApiError && clustersError.body.code === "UNAUTHORIZED" ? (
            <TokenPrompt />
          ) : clustersError ? (
            <ErrorState
              error={
                clustersError instanceof ApiError
                  ? clustersError.body
                  : { code: "INTERNAL_ERROR", message: "Could not load clusters" }
              }
              onRetry={() => window.location.reload()}
            />
          ) : (
            <Outlet />
          )}
        </main>
      </div>
    </div>
  );
}
