import { Injectable, type PipeTransform } from "@nestjs/common";
import type { ErrorCode } from "@kafka-nexus/shared-dto";
import { NexusError } from "@kafka-nexus/core";
import type { z } from "zod";

/** Validates and transforms request input with a Zod schema; failures become 400 VALIDATION_ERROR. */
@Injectable()
export class ZodPipe<S extends z.ZodType> implements PipeTransform<unknown, z.output<S>> {
  constructor(
    private readonly schema: S,
    private readonly code: ErrorCode = "VALIDATION_ERROR",
  ) {}

  transform(value: unknown): z.output<S> {
    const r = this.schema.safeParse(value);

    if (r.success) return r.data;

    throw new NexusError(this.code, "Invalid request", {
      details: { issues: r.error.issues.map((i) => ({ path: i.path.join("."), message: i.message })) },
    });
  }
}
