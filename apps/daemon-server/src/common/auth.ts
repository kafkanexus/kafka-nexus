import { timingSafeEqual } from "node:crypto";
import { SetMetadata } from "@nestjs/common";

export const IS_PUBLIC = "nexus:isPublic";
export const Public = () => SetMetadata(IS_PUBLIC, true);

/** Constant-time comparison of a presented bearer token against the configured one. */
export function tokenMatches(expected: string, presented: string | undefined): boolean {
  if (!presented) return false;
  const a = Buffer.from(expected);
  const b = Buffer.from(presented);
  return a.length === b.length && timingSafeEqual(a, b);
}

export function bearerFrom(header: string | undefined): string | undefined {
  const m = /^Bearer\s+(.+)$/i.exec(header ?? "");
  return m?.[1];
}
