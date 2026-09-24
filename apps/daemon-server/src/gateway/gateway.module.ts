import { Module } from "@nestjs/common";
import { ClusterGateway } from "./cluster.gateway";

@Module({ providers: [ClusterGateway] })
export class GatewayModule {}
