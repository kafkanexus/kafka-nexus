import { Catch, HttpException, Logger, type ArgumentsHost, type ExceptionFilter } from "@nestjs/common";
import type { Response } from "express";
import {
  ERROR_HTTP_STATUS,
  HTTP_STATUS,
  type ApiErrorResponse,
  type ErrorCode,
} from "@kafka-nexus/shared-dto";
import { isNexusError, toNexusError } from "@kafka-nexus/core";

const HTTP_TO_CODE: Record<number, ErrorCode> = {
  [HTTP_STATUS.BAD_REQUEST]: "VALIDATION_ERROR",
  [HTTP_STATUS.UNAUTHORIZED]: "UNAUTHORIZED",
  [HTTP_STATUS.NOT_FOUND]: "NOT_FOUND",
  [HTTP_STATUS.TOO_MANY_REQUESTS]: "RATE_LIMITED",
};

/** Every REST failure leaves as `{ error: { code, message, retriable, details? } }`. */
@Catch()
export class ApiExceptionFilter implements ExceptionFilter {
  private readonly logger = new Logger("Api");

  catch(exception: unknown, host: ArgumentsHost): void {
    const res = host.switchToHttp().getResponse<Response>();
    let status: number;
    let body: ApiErrorResponse;

    if (exception instanceof HttpException) {
      status = exception.getStatus();
      const code = HTTP_TO_CODE[status] ?? "INTERNAL_ERROR";

      body = { error: { code, message: exception.message, retriable: false } };
    } else if (isNexusError(exception) || isKafkaJsError(exception)) {
      const ne = toNexusError(exception);

      status = ERROR_HTTP_STATUS[ne.code];
      body = { error: ne.toBody() };

      if (status >= HTTP_STATUS.INTERNAL_SERVER_ERROR) this.logger.warn(`${ne.code}: ${ne.message}`);
    } else {
      status = HTTP_STATUS.INTERNAL_SERVER_ERROR;
      // Never echo unknown error text to clients; it may carry connection details.
      this.logger.error(
        exception instanceof Error ? `${exception.name}: ${exception.message}` : "Unknown error",
      );
      body = { error: { code: "INTERNAL_ERROR", message: "Internal server error", retriable: false } };
    }

    res.status(status).json(body);
  }
}

function isKafkaJsError(e: unknown): boolean {
  return e instanceof Error && e.name.startsWith("KafkaJS");
}
