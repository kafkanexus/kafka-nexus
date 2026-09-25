import { Inject, Injectable, Logger, type OnApplicationShutdown, type OnModuleInit } from "@nestjs/common";
import type { KafkaClientManager } from "@kafka-nexus/core";
import { NEXUS_CONFIG, type NexusConfig } from "../config/config";
import { KAFKA_MANAGER } from "./kafka.tokens";

const FIRST_SWEEP_DELAY_MS = 15_000;

/**
 * Removes `kafka-nexus-tail-*` consumer groups that a crashed or killed daemon left behind. Only member-less
 * groups that no live stream of this process owns are deleted, so concurrent daemons never disturb each other.
 */
@Injectable()
export class TailJanitor implements OnModuleInit, OnApplicationShutdown {
  private readonly logger = new Logger("TailJanitor");
  private timer?: NodeJS.Timeout;
  private stopped = false;

  constructor(
    @Inject(NEXUS_CONFIG) private readonly config: NexusConfig,
    @Inject(KAFKA_MANAGER) private readonly manager: KafkaClientManager,
  ) {}

  onModuleInit(): void {
    if (this.config.tailSweepIntervalMs > 0) this.schedule(FIRST_SWEEP_DELAY_MS);
  }

  onApplicationShutdown(): void {
    this.stopped = true;

    if (this.timer) clearTimeout(this.timer);
  }

  private schedule(delay: number): void {
    if (this.stopped) return;

    this.timer = setTimeout(
      () => void this.sweepOnce().finally(() => this.schedule(this.config.tailSweepIntervalMs)),
      delay,
    );
    this.timer.unref();
  }

  /** One pass over all clusters; unreachable clusters are skipped quietly. Returns how many groups were removed. */
  async sweepOnce(): Promise<number> {
    let removed = 0;

    for (const c of this.manager.listClusters()) {
      try {
        const n = await this.manager.consumers(c.id).sweepOrphanedGroups();

        if (n > 0) this.logger.log(`removed ${n} orphaned tail group(s) on ${c.id}`);

        removed += n;
      } catch {
        /* cluster unavailable right now; the next pass retries */
      }
    }

    return removed;
  }
}
