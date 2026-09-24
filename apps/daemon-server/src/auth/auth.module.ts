import { Global, Module } from "@nestjs/common";
import { AuditService } from "../audit/audit.service";
import { AuthService } from "./auth.service";
import { MeController } from "./me.controller";

@Global()
@Module({
  controllers: [MeController],
  providers: [AuthService, AuditService],
  exports: [AuthService, AuditService],
})
export class AuthModule {}
