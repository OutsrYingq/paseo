export interface ModelUsageObservation {
  agentId: string;
  model: string;
  outcome: "succeeded" | "failed" | "cancelled" | "unknown";
  /** Includes cache reads and excludes separately reported cache writes. */
  inputTokens?: number;
  outputTokens?: number;
  cacheReadTokens?: number;
  cacheWriteTokens?: number;
}

export type ModelUsageObserver = (call: ModelUsageObservation) => void;
