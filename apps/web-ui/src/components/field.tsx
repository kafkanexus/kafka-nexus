import type { ReactNode } from "react";

/** Label + control + optional hint, used by every form so spacing and semantics stay consistent. */
export function Field({
  label,
  hint,
  children,
  className,
}: {
  label: string;
  hint?: ReactNode;
  children: ReactNode;
  className?: string;
}) {
  return (
    <label className={`flex flex-col gap-1 text-xs text-muted-foreground ${className ?? ""}`}>
      {label}
      {children}
      {hint && <span className="text-[11px] opacity-80">{hint}</span>}
    </label>
  );
}

export function ErrorNote({ error }: { error: unknown }) {
  if (!error) return null;

  const e = error as { body?: { code?: string; message?: string }; message?: string };

  return (
    <div role="alert" className="rounded border border-destructive/40 bg-destructive/10 p-3 text-sm">
      {e.body?.code && <strong className="font-medium">{e.body.code}</strong>}
      {e.body?.code ? ": " : ""}
      {e.body?.message ?? e.message ?? "Request failed"}
    </div>
  );
}

export function ReadOnlyNotice({ reason }: { reason: string }) {
  return (
    <p
      role="note"
      className="rounded border border-border bg-muted/50 px-3 py-2 text-xs text-muted-foreground"
    >
      {reason}
    </p>
  );
}
