import { Controller, Get, Inject, Req } from "@nestjs/common";
import type { AuditEntry, Me } from "@kafka-nexus/shared-dto";
import { Role } from "@kafka-nexus/shared-dto";
import { Query } from "@nestjs/common";
import { z } from "zod";
import { AuditService } from "../audit/audit.service";
import { Requires } from "../common/auth";
import { ZodPipe } from "../common/zod.pipe";
import type { AuthedRequest } from "./auth.guard";
import { AuthService } from "./auth.service";

const LimitSchema = z.object({ limit: z.coerce.number().int().min(1).max(1000).default(100) });

@Controller()
export class MeController {
  constructor(
    @Inject(AuthService) private readonly auth: AuthService,
    @Inject(AuditService) private readonly audit: AuditService,
  ) {}

  /** Who am I, and what am I allowed to do? (Used by the UI to hide controls the caller can't use.) */
  @Get("me")
  me(@Req() req: AuthedRequest): Me {
    return this.auth.me(req.principal ?? { name: "anonymous", role: Role.viewer });
  }

  @Requires(Role.admin)
  @Get("audit")
  list(@Query(new ZodPipe(LimitSchema)) q: { limit: number }): AuditEntry[] {
    return this.audit.list(q.limit);
  }
}
