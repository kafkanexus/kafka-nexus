import { appendFile } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { Inject, Injectable, Logger } from "@nestjs/common";
import { redactSecrets, type AuditEntry } from "@kafka-nexus/shared-dto";
import { NEXUS_CONFIG, type NexusConfig } from "../config/config";

export type AuditInput = Omit<AuditEntry, "id" | "at" | "details"> & { details?: Record<string, unknown> };

/**
 * Who did what. Entries go to the log, an in-memory ring (served by GET /api/audit) and, optionally, an
 * append-only JSONL file. Details must be non-sensitive (keys changed, sizes), never message contents;
 * they are also passed through `redactSecrets` as a second line of defense.
 */
@Injectable()
export class AuditService {
  private readonly logger = new Logger("Audit");
  private readonly ring: AuditEntry[] = [];
  private fileQueue: Promise<void> = Promise.resolve();
  private fileFailed = false;

  constructor(@Inject(NEXUS_CONFIG) private readonly config: NexusConfig) {}

  record(input: AuditInput): AuditEntry {
    const entry: AuditEntry = {
      id: randomUUID(),
      at: new Date().toISOString(),
      ...input,
      details: redactSecrets(input.details ?? {}),
    };

    this.ring.push(entry);

    if (this.ring.length > this.config.auditMemoryEntries)
      this.ring.splice(0, this.ring.length - this.config.auditMemoryEntries);

    this.logger.log(
      `${entry.outcome} ${entry.action} actor=${entry.actor} role=${entry.role} cluster=${entry.cluster ?? "-"} target=${entry.target ?? "-"}`,
    );

    if (this.config.auditLogFile) {
      const line = `${JSON.stringify(entry)}\n`;

      this.fileQueue = this.fileQueue
        .then(() => appendFile(this.config.auditLogFile!, line, { mode: 0o600 }))
        .catch((err: unknown) => {
          if (!this.fileFailed) {
            this.fileFailed = true;
            this.logger.error(
              `Cannot write audit log file: ${err instanceof Error ? err.message : "unknown error"}`,
            );
          }
        });
    }

    return entry;
  }

  /** Newest first. */
  list(limit = 100): AuditEntry[] {
    return this.ring.slice(-limit).reverse();
  }

  /** Resolves once queued file writes have been flushed (used by tests and shutdown). */
  flush(): Promise<void> {
    return this.fileQueue;
  }
}
