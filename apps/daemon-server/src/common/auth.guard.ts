import { Inject, Injectable, type CanActivate, type ExecutionContext } from "@nestjs/common";
import { Reflector } from "@nestjs/core";
import type { Request } from "express";
import { NexusError } from "@kafka-nexus/core";
import { NEXUS_CONFIG, type NexusConfig } from "../config/config";
import { IS_PUBLIC, bearerFrom, tokenMatches } from "./auth";

/** Optional static bearer-token gate (see README "Security boundaries"). No-op when NEXUS_API_TOKEN is unset. */
@Injectable()
export class AuthGuard implements CanActivate {
  constructor(
    @Inject(NEXUS_CONFIG) private readonly config: NexusConfig,
    @Inject(Reflector) private readonly reflector: Reflector,
  ) {}

  canActivate(ctx: ExecutionContext): boolean {
    if (!this.config.apiToken) return true;
    if (this.reflector.getAllAndOverride<boolean>(IS_PUBLIC, [ctx.getHandler(), ctx.getClass()])) return true;
    const req = ctx.switchToHttp().getRequest<Request>();
    if (tokenMatches(this.config.apiToken, bearerFrom(req.headers.authorization))) return true;
    throw new NexusError("UNAUTHORIZED", "Missing or invalid bearer token");
  }
}
