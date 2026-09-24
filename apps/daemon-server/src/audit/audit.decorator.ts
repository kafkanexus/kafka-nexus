import { SetMetadata } from "@nestjs/common";

export const AUDIT_META = "nexus:audit";

export interface AuditRequestView {
  params: Record<string, string>;
  query: Record<string, unknown>;
  body: unknown;
}

export interface AuditDescriptor {
  action: string;
  describe?: (req: AuditRequestView) => { target?: string; details?: Record<string, unknown> };
}

/** Marks a mutating endpoint for the audit log. `describe` must only return non-sensitive facts. */
export const Audited = (action: string, describe?: AuditDescriptor["describe"]) =>
  SetMetadata(AUDIT_META, { action, describe } satisfies AuditDescriptor);
