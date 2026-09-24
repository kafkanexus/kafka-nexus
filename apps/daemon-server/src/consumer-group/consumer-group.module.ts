import { Module } from "@nestjs/common";
import { ConsumerGroupController } from "./consumer-group.controller";

@Module({ controllers: [ConsumerGroupController] })
export class ConsumerGroupModule {}
