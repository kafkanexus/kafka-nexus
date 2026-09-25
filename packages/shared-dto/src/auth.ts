import { z } from "zod";
import { ClusterIdSchema } from "./common.js";

/** viewer: read-only · operator: + produce and topic-config changes · admin: + topic/ACL/partition management, audit log. */
export const RoleSchema = z.enum(["viewer", "operator", "admin"]);

export type Role = z.infer<typeof RoleSchema>;

export const Role = RoleSchema.enum;

export const ROLE_RANK: Record<Role, number> = { [Role.viewer]: 1, [Role.operator]: 2, [Role.admin]: 3 };

export const hasRole = (actual: Role, required: Role): boolean => ROLE_RANK[actual] >= ROLE_RANK[required];

export const MeSchema = z.object({
  name: z.string(),
  role: RoleSchema,
  /** False when the daemon runs without any token (open, loopback-only by default). */
  authRequired: z.boolean(),
  /** When true the daemon rejects every mutating operation regardless of role. */
  readOnly: z.boolean(),
});

export type Me = z.infer<typeof MeSchema>;

export const AuditOutcomeSchema = z.enum(["ok", "denied", "error"]);

export type AuditOutcome = z.infer<typeof AuditOutcomeSchema>;

export const AuditOutcome = AuditOutcomeSchema.enum;

export const AuditEntrySchema = z.object({
  id: z.string(),
  at: z.string(),
  actor: z.string(),
  role: RoleSchema,
  action: z.string(),
  cluster: ClusterIdSchema.nullable(),
  target: z.string().nullable(),
  outcome: AuditOutcomeSchema,
  /** Non-sensitive facts (config keys changed, partition counts, payload SIZE — never message contents). */
  details: z.record(z.string(), z.unknown()).default({}),
});

export type AuditEntry = z.infer<typeof AuditEntrySchema>;
