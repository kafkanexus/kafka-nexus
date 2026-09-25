import type { HistoryPoint } from "@kafka-nexus/shared-dto";

/** Fixed-capacity ring of (timestamp, value) samples: memory is bounded no matter how long the daemon runs. */
export class TimeSeries {
  private readonly points: HistoryPoint[] = [];
  constructor(private readonly capacity: number) {}

  push(t: number, value: number): void {
    this.points.push({ t, value });

    if (this.points.length > this.capacity) this.points.splice(0, this.points.length - this.capacity);
  }

  get latest(): HistoryPoint | undefined {
    return this.points.at(-1);
  }

  snapshot(): HistoryPoint[] {
    return this.points.slice();
  }
}
