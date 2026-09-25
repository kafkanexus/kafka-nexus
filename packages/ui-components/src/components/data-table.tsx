import { ArrowDown, ArrowUp } from "lucide-react";
import { useMemo, useState, type KeyboardEvent, type ReactNode } from "react";
import { cn } from "../lib";

export interface Column<T> {
  id: string;
  header: ReactNode;
  cell: (row: T) => ReactNode;
  /** Provide to make the column sortable. */
  sortValue?: (row: T) => string | number;
  align?: "left" | "right";
  className?: string;
}

export interface DataTableProps<T> {
  columns: Column<T>[];
  rows: T[];
  getRowId: (row: T) => string;
  /** Accessible table name (rendered as a screen-reader caption). */
  caption: string;
  onRowActivate?: (row: T) => void;
  selectedRowId?: string | null;
  initialSort?: { columnId: string; direction: "asc" | "desc" };
  empty?: ReactNode;
  className?: string;
}

/**
 * Dense, keyboard-navigable table. Rows are focusable when `onRowActivate` is set:
 * ↑/↓ move between rows, Enter/Space activate.
 */
export function DataTable<T>({
  columns,
  rows,
  getRowId,
  caption,
  onRowActivate,
  selectedRowId,
  initialSort,
  empty,
  className,
}: DataTableProps<T>) {
  const [sort, setSort] = useState(initialSort);

  const sorted = useMemo(() => {
    const col = columns.find((c) => c.id === sort?.columnId);

    if (!col?.sortValue || !sort) return rows;

    const get = col.sortValue;
    const dir = sort.direction === "asc" ? 1 : -1;

    return [...rows].sort((a, b) => {
      const x = get(a);
      const y = get(b);

      return (
        (typeof x === "number" && typeof y === "number" ? x - y : String(x).localeCompare(String(y))) * dir
      );
    });
  }, [rows, columns, sort]);

  const toggleSort = (id: string) =>
    setSort((s) =>
      s?.columnId === id
        ? { columnId: id, direction: s.direction === "asc" ? "desc" : "asc" }
        : { columnId: id, direction: "asc" },
    );

  const onKeyDown = (e: KeyboardEvent<HTMLTableRowElement>, row: T) => {
    if (e.key === "Enter" || e.key === " ") {
      e.preventDefault();
      onRowActivate?.(row);
    } else if (e.key === "ArrowDown" || e.key === "ArrowUp") {
      e.preventDefault();

      const sibling =
        e.key === "ArrowDown" ? e.currentTarget.nextElementSibling : e.currentTarget.previousElementSibling;

      (sibling as HTMLElement | null)?.focus();
    }
  };

  if (rows.length === 0 && empty) return <>{empty}</>;

  return (
    <div className={cn("overflow-auto", className)}>
      <table className="w-full border-collapse text-sm">
        <caption className="sr-only">{caption}</caption>
        <thead className="sticky top-0 z-10 bg-card">
          <tr className="border-b border-border">
            {columns.map((c) => {
              const active = sort?.columnId === c.id;

              return (
                <th
                  key={c.id}
                  scope="col"
                  aria-sort={
                    active
                      ? sort?.direction === "asc"
                        ? "ascending"
                        : "descending"
                      : c.sortValue
                        ? "none"
                        : undefined
                  }
                  className={cn(
                    "px-3 py-1.5 text-xs font-medium uppercase tracking-wide text-muted-foreground",
                    c.align === "right" ? "text-right" : "text-left",
                  )}
                >
                  {c.sortValue ? (
                    <button
                      type="button"
                      onClick={() => toggleSort(c.id)}
                      className="inline-flex items-center gap-1 rounded hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                    >
                      {c.header}
                      {active &&
                        (sort?.direction === "asc" ? (
                          <ArrowUp aria-hidden className="h-3 w-3" />
                        ) : (
                          <ArrowDown aria-hidden className="h-3 w-3" />
                        ))}
                    </button>
                  ) : (
                    c.header
                  )}
                </th>
              );
            })}
          </tr>
        </thead>
        <tbody>
          {sorted.map((row) => {
            const id = getRowId(row);
            const selected = id === selectedRowId;

            return (
              <tr
                key={id}
                tabIndex={onRowActivate ? 0 : undefined}
                aria-selected={onRowActivate ? selected : undefined}
                onClick={onRowActivate ? () => onRowActivate(row) : undefined}
                onKeyDown={onRowActivate ? (e) => onKeyDown(e, row) : undefined}
                className={cn(
                  "border-b border-border/60 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring",
                  onRowActivate && "cursor-pointer hover:bg-muted/60",
                  selected && "bg-primary/10",
                )}
              >
                {columns.map((c) => (
                  <td
                    key={c.id}
                    className={cn(
                      "px-3 py-1 align-middle",
                      c.align === "right" && "text-right tabular-nums",
                      c.className,
                    )}
                  >
                    {c.cell(row)}
                  </td>
                ))}
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}
