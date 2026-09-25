import {
  Inject,
  Injectable,
  type CallHandler,
  type ExecutionContext,
  type NestInterceptor,
} from "@nestjs/common";
import { Reflector } from "@nestjs/core";
import type { Request } from "express";
import { catchError, tap, throwError, type Observable } from "rxjs";
import { isNexusError } from "@kafka-nexus/core";
import { ClusterService } from "../cluster/cluster.service";
import type { Principal } from "../auth/auth.service";
import { AUDIT_META, type AuditDescriptor } from "./audit.decorator";
import { AuditService } from "./audit.service";
import { Role, AuditOutcome } from "@kafka-nexus/shared-dto";

/** Records every call to an @Audited endpoint, whether it succeeds or fails. */
@Injectable()
export class AuditInterceptor implements NestInterceptor {
  constructor(
    @Inject(Reflector) private readonly reflector: Reflector,
    @Inject(AuditService) private readonly audit: AuditService,
    @Inject(ClusterService) private readonly clusters: ClusterService,
  ) {}

  intercept(ctx: ExecutionContext, next: CallHandler): Observable<unknown> {
    const meta = this.reflector.get<AuditDescriptor | undefined>(AUDIT_META, ctx.getHandler());

    if (!meta) return next.handle();

    const req = ctx.switchToHttp().getRequest<Request & { principal?: Principal }>();
    const principal = req.principal ?? { name: "unknown", role: Role.viewer };

    const record = (
      outcome: typeof AuditOutcome.ok | typeof AuditOutcome.error,
      extra: Record<string, unknown> = {},
    ) => {
      let cluster: string | null = null;

      try {
        cluster = this.clusters.resolve(
          typeof req.query.cluster === "string" ? req.query.cluster : undefined,
        );
      } catch {
        /* unknown cluster: recorded as null */
      }

      const d = meta.describe?.({
        params: req.params as Record<string, string>,
        query: req.query,
        body: req.body,
      });

      this.audit.record({
        actor: principal.name,
        role: principal.role,
        action: meta.action,
        cluster,
        target: d?.target ?? null,
        outcome,
        details: { ...d?.details, ...extra },
      });
    };

    return next.handle().pipe(
      tap(() => record(AuditOutcome.ok)),
      catchError((err: unknown) => {
        record("error", { code: isNexusError(err) ? err.code : "INTERNAL_ERROR" });

        return throwError(() => err);
      }),
    );
  }
}
