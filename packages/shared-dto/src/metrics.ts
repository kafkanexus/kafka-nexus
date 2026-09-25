import { z } from "zod";

export const HistoryPointSchema = z.object({ t: z.number(), value: z.number() });

export type HistoryPoint = z.infer<typeof HistoryPointSchema>;

export const LagHistorySchema = z.object({
  groupId: z.string(),
  intervalMs: z.number(),
  points: z.array(HistoryPointSchema),
});

export type LagHistory = z.infer<typeof LagHistorySchema>;

/** Records/second derived from log-end-offset deltas between samples. */
export const ThroughputHistorySchema = z.object({
  topic: z.string(),
  intervalMs: z.number(),
  points: z.array(HistoryPointSchema),
});

export type ThroughputHistory = z.infer<typeof ThroughputHistorySchema>;
