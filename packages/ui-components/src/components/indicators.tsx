import type { ConnectionState } from "@kafka-nexus/shared-dto";
import { cn, formatCount } from "../lib";

export type LinkState = "connected" | "connecting" | "reconnecting" | "disconnected";

const LINK: Record<LinkState, { label: string; dot: string }> = {
  connected: { label: "Live", dot: "bg-success" },
  connecting: { label: "Connecting", dot: "bg-warning animate-pulse" },
  reconnecting: { label: "Reconnecting", dot: "bg-warning animate-pulse" },
  disconnected: { label: "Offline", dot: "bg-destructive" },
};

/** Realtime-channel status (WebSocket). */
export function ConnectionIndicator({
  state,
  label,
  className,
}: {
  state: LinkState;
  label?: string;
  className?: string;
}) {
  const s = LINK[state];

  return (
    <span
      role="status"
      className={cn("inline-flex items-center gap-1.5 text-xs text-muted-foreground", className)}
    >
      <span aria-hidden className={cn("h-2 w-2 rounded-full", s.dot)} />
      {label ?? s.label}
    </span>
  );
}

const CLUSTER: Record<ConnectionState, { label: string; dot: string }> = {
  connected: { label: "Connected", dot: "bg-success" },
  degraded: { label: "Degraded", dot: "bg-warning" },
  unavailable: { label: "Unavailable", dot: "bg-destructive" },
};

/** Kafka cluster reachability (from the daemon's health probe). */
export function ClusterStateIndicator({ state, className }: { state: ConnectionState; className?: string }) {
  const s = CLUSTER[state];

  return (
    <span role="status" className={cn("inline-flex items-center gap-1.5 text-xs", className)}>
      <span aria-hidden className={cn("h-2 w-2 rounded-full", s.dot)} />
      {s.label}
    </span>
  );
}

export type LagLevel = "ok" | "warn" | "critical";

export function lagLevel(lag: number, warnAt = 1_000, criticalAt = 10_000): LagLevel {
  return lag >= criticalAt ? "critical" : lag >= warnAt ? "warn" : "ok";
}

const LAG_STYLE: Record<LagLevel, string> = {
  ok: "text-success",
  warn: "text-warning",
  critical: "text-destructive",
};
const LAG_WORD: Record<LagLevel, string> = { ok: "OK", warn: "elevated", critical: "critical" };

/** Consumer lag number with a severity cue that doesn't rely on color alone. */
export function LagIndicator({
  lag,
  warnAt,
  criticalAt,
  className,
}: {
  lag: number;
  warnAt?: number;
  criticalAt?: number;
  className?: string;
}) {
  const level = lagLevel(lag, warnAt, criticalAt);

  return (
    <span
      className={cn("inline-flex items-center gap-1.5 font-mono tabular-nums", LAG_STYLE[level], className)}
      title={`${lag.toLocaleString("en-US")} records behind`}
    >
      {formatCount(lag)}
      <span className="text-xs font-sans opacity-80">{LAG_WORD[level]}</span>
    </span>
  );
}
