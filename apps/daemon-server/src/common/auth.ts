import { createHash, timingSafeEqual } from "node:crypto";
import { SetMetadata } from "@nestjs/common";
import type { Role } from "@kafka-nexus/shared-dto";

export const IS_PUBLIC = "nexus:isPublic";

export const REQUIRED_ROLE = "nexus:requiredRole";

/** No token needed (e.g. /api/health). */
export const Public = () => SetMetadata(IS_PUBLIC, true);

/**
 * Minimum role for an endpoint (default: viewer). Anything above viewer is a *mutating* operation:
 * it is also refused while the daemon runs in read-only mode.
 */
export const Requires = (role: Role) => SetMetadata(REQUIRED_ROLE, role);

export const sha256 = (value: string): Buffer => createHash("sha256").update(value).digest();

/** Constant-time comparison of two secrets (compared as fixed-length digests, so length doesn't leak). */
export function secretsEqual(a: string, b: string): boolean {
  return timingSafeEqual(sha256(a), sha256(b));
}

/** Kept for callers that compare a presented token with one configured token. */
export function tokenMatches(expected: string, presented: string | undefined): boolean {
  return !!presented && secretsEqual(expected, presented);
}

export function bearerFrom(header: string | undefined): string | undefined {
  const m = /^Bearer\s+(.+)$/i.exec(header ?? "");

  return m?.[1];
}
