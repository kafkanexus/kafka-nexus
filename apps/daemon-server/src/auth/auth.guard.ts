import { Inject, Injectable, type CanActivate, type ExecutionContext } from "@nestjs/common";
import { Reflector } from "@nestjs/core";
import type { Request } from "express";
import { hasRole, Role, AuditOutcome } from "@kafka-nexus/shared-dto";
import { NexusError } from "@kafka-nexus/core";
import { AuditService } from "../audit/audit.service";
import { IS_PUBLIC, REQUIRED_ROLE, bearerFrom } from "../common/auth";
import { AuthService, type Principal } from "./auth.service";

export type AuthedRequest = Request & { principal?: Principal };

/**
 * Authenticates the bearer token, enforces the endpoint's minimum role, and refuses mutations in
 * read-only mode. Denials are audited.
 */
@Injectable()
export class AuthGuard implements CanActivate {
  constructor(
    @Inject(AuthService) private readonly auth: AuthService,
    @Inject(AuditService) private readonly audit: AuditService,
    @Inject(Reflector) private readonly reflector: Reflector,
  ) {}

  canActivate(ctx: ExecutionContext): boolean {
    const req = ctx.switchToHttp().getRequest<AuthedRequest>();
    const targets = [ctx.getHandler(), ctx.getClass()];
    const isPublic = this.reflector.getAllAndOverride<boolean>(IS_PUBLIC, targets);
    const principal = this.auth.authenticate(bearerFrom(req.headers.authorization));

    if (isPublic) {
      req.principal = principal ?? { name: "anonymous", role: Role.viewer };

      return true;
    }

    if (!principal) throw new NexusError("UNAUTHORIZED", "Missing or invalid bearer token");

    req.principal = principal;

    const required: Role =
      this.reflector.getAllAndOverride<Role | undefined>(REQUIRED_ROLE, targets) ?? Role.viewer;

    if (!hasRole(principal.role, required)) {
      this.deny(req, principal, "insufficient role", required);

      throw new NexusError("FORBIDDEN", `This operation requires the "${required}" role`, {
        details: { required, actual: principal.role },
      });
    }

    if (required !== Role.viewer && this.auth.readOnly) {
      this.deny(req, principal, "read-only mode", required);

      throw new NexusError("READ_ONLY", "The daemon is running in read-only mode; changes are disabled");
    }

    return true;
  }

  private deny(req: AuthedRequest, p: Principal, reason: string, required: Role): void {
    this.audit.record({
      actor: p.name,
      role: p.role,
      action: `${req.method} ${req.path}`,
      cluster: null,
      target: null,
      outcome: AuditOutcome.denied,
      details: { reason, required },
    });
  }
}
