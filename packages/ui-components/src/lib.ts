import { clsx, type ClassValue } from "clsx";
import { twMerge } from "tailwind-merge";

export const cn = (...inputs: ClassValue[]) => twMerge(clsx(inputs));

/** 1234567 → "1.23M". Small numbers are shown exactly. */
export function formatCount(n: number | string): string {
  const v = typeof n === "string" ? Number(n) : n;

  if (!Number.isFinite(v)) return String(n);

  if (Math.abs(v) < 10_000) return v.toLocaleString("en-US");

  const units: Array<[number, string]> = [
    [1e12, "T"],
    [1e9, "B"],
    [1e6, "M"],
    [1e3, "K"],
  ];

  for (const [size, suffix] of units)
    if (Math.abs(v) >= size) return `${(v / size).toFixed(2).replace(/\.?0+$/, "")}${suffix}`;

  return String(v);
}

export function formatBytes(n: number): string {
  if (n < 1024) return `${n} B`;

  const units = ["KiB", "MiB", "GiB", "TiB"];
  let v = n / 1024;
  let i = 0;

  while (v >= 1024 && i < units.length - 1) {
    v /= 1024;
    i++;
  }

  return `${v.toFixed(v < 10 ? 1 : 0)} ${units[i]}`;
}

/** HH:MM:SS.mmm in local time. */
export function formatClock(ms: number): string {
  const d = new Date(ms);
  const p = (n: number, w = 2) => String(n).padStart(w, "0");

  return `${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}.${p(d.getMilliseconds(), 3)}`;
}
