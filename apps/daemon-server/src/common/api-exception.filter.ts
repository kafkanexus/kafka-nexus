import { Catch, HttpException, Logger, type ArgumentsHost, type ExceptionFilter } from "@nestjs/common";
import type { Response } from "express";
import { ERROR_HTTP_STATUS, type ApiErrorResponse, type ErrorCode } from "@kafka-nexus/shared-dto";
import { isNexusError, toNexusError } from "@kafka-nexus/core";

const HTTP_TO_CODE: Record<number, ErrorCode> = {
  400: "VALIDATION_ERROR",
  401: "UNAUTHORIZED",
  404: "NOT_FOUND",
  429: "RATE_LIMITED",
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

      if (status >= 500) this.logger.warn(`${ne.code}: ${ne.message}`);
    } else {
      status = 500;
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
