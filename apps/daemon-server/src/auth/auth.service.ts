import { timingSafeEqual } from "node:crypto";
import { Inject, Injectable } from "@nestjs/common";
import type { Me } from "@kafka-nexus/shared-dto";
import { Role } from "@kafka-nexus/shared-dto";
import { NEXUS_CONFIG, type NexusConfig } from "../config/config";
import { secretsEqual, sha256 } from "../common/auth";

export interface Principal {
  name: string;
  role: Role;
}

/**
 * Resolves a bearer token to a principal. Tokens are compared by SHA-256 digest in constant time.
 * - `NEXUS_API_TOKEN` (shared token) → admin principal "shared-token"
 * - `NEXUS_USERS[_FILE]` → the named user with their role
 * - neither configured → auth is off: every caller is an admin "anonymous" (loopback-only by default)
 */
@Injectable()
export class AuthService {
  private readonly users: Array<{ name: string; role: Role; digest: Buffer }>;

  constructor(@Inject(NEXUS_CONFIG) private readonly config: NexusConfig) {
    this.users = config.users.map((u) => ({
      name: u.name,
      role: u.role,
      digest: Buffer.from(u.tokenHash.slice("sha256:".length), "hex"),
    }));
  }

  get authRequired(): boolean {
    return !!this.config.apiToken || this.users.length > 0;
  }

  get readOnly(): boolean {
    return this.config.readOnly;
  }

  authenticate(token: string | undefined): Principal | undefined {
    if (!this.authRequired) return { name: "anonymous", role: Role.admin };

    if (!token) return undefined;

    if (this.config.apiToken && secretsEqual(this.config.apiToken, token))
      return { name: "shared-token", role: Role.admin };

    const digest = sha256(token);
    // Check every user (no early exit) so timing doesn't reveal which user matched.
    let found: Principal | undefined;

    for (const u of this.users) {
      if (timingSafeEqual(u.digest, digest)) found = { name: u.name, role: u.role };
    }

    return found;
  }

  me(p: Principal): Me {
    return { name: p.name, role: p.role, authRequired: this.authRequired, readOnly: this.readOnly };
  }
}
