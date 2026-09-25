import { cn } from "../lib";

export interface SparkPoint {
  t: number;
  value: number;
}

export interface SparklineProps {
  points: SparkPoint[];
  /** What is being plotted, e.g. "Total lag". Used for the accessible description. */
  label: string;
  format?: (v: number) => string;
  width?: number;
  height?: number;
  className?: string;
}

const defaultFormat = (v: number) => (Number.isInteger(v) ? String(v) : v.toFixed(1));

/** Tiny dependency-free trend line with an accessible text summary. */
export function Sparkline({
  points,
  label,
  format = defaultFormat,
  width = 160,
  height = 36,
  className,
}: SparklineProps) {
  if (points.length < 2) {
    return <span className={cn("text-xs text-muted-foreground", className)}>{label}: collecting data…</span>;
  }

  const values = points.map((p) => p.value);
  const min = Math.min(...values);
  const max = Math.max(...values);
  const span = max - min || 1;
  const t0 = points[0]!.t;
  const tSpan = points[points.length - 1]!.t - t0 || 1;
  const pad = 2;

  const coords = points.map((p) => {
    const x = pad + ((p.t - t0) / tSpan) * (width - pad * 2);
    const y = height - pad - ((p.value - min) / span) * (height - pad * 2);

    return `${x.toFixed(1)},${y.toFixed(1)}`;
  });

  const latest = values[values.length - 1]!;
  const summary = `${label}: latest ${format(latest)}, min ${format(min)}, max ${format(max)} over ${points.length} samples`;

  return (
    <span className={cn("inline-flex items-center gap-2", className)}>
      <svg
        role="img"
        aria-label={summary}
        width={width}
        height={height}
        viewBox={`0 0 ${width} ${height}`}
        className="shrink-0 overflow-visible"
      >
        <polyline
          points={coords.join(" ")}
          fill="none"
          stroke="hsl(var(--primary))"
          strokeWidth="1.5"
          strokeLinejoin="round"
          strokeLinecap="round"
        />
        <circle
          cx={coords[coords.length - 1]!.split(",")[0]}
          cy={coords[coords.length - 1]!.split(",")[1]}
          r="2.5"
          fill="hsl(var(--primary))"
        />
      </svg>
      <span className="text-xs leading-tight">
        <span className="block font-mono tabular-nums">{format(latest)}</span>
        <span className="block text-muted-foreground">{label}</span>
      </span>
    </span>
  );
}
