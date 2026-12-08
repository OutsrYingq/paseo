import type { Logger } from "pino";
import type {
  ModelUsageObservation,
  ModelUsageObserver,
} from "../../../model-usage/observation.js";
import type { OmpAgentMessage } from "./rpc-types.js";

type AssistantMessage = Extract<OmpAgentMessage, { role: "assistant" }>;

export type OmpModelCallObserver = (
  message: AssistantMessage,
  fallbackModel: string | undefined,
) => void;

const MAX_OBSERVED_OMP_CALL_IDS = 512;

export function readNativeMessageId(
  message: OmpAgentMessage & { id?: unknown; entryId?: unknown },
): string | undefined {
  if (typeof message.id === "string") return message.id;
  return typeof message.entryId === "string" ? message.entryId : undefined;
}

function modelCallId(message: AssistantMessage): string | undefined {
  const entryId = readNativeMessageId(message);
  if (entryId) return `entry:${entryId}`;
  if (message.responseId) return `response:${message.provider ?? ""}:${message.responseId}`;
  return undefined;
}

function servedModel(message: AssistantMessage): string | undefined {
  const upstreamModel =
    typeof message.upstreamModel === "string" ? message.upstreamModel : undefined;
  return upstreamModel || message.responseModel || message.model;
}

function tokenCount(value: unknown): number | undefined {
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) return undefined;
  return value;
}

function outcome(message: AssistantMessage): ModelUsageObservation["outcome"] {
  if (message.stopReason === "aborted") return "cancelled";
  if (message.errorMessage) return "failed";
  switch (message.stopReason) {
    case "error":
      return "failed";
    case "stop":
    case "toolUse":
    case "length":
      return "succeeded";
    default:
      return "unknown";
  }
}

function normalizeUsage(
  agentId: string,
  model: string,
  message: AssistantMessage,
): ModelUsageObservation {
  const raw = message.usage;
  const usage =
    typeof raw === "object" && raw !== null ? (raw as Record<string, unknown>) : undefined;
  const input = tokenCount(usage?.input);
  const outputTokens = tokenCount(usage?.output);
  const cacheReadTokens = tokenCount(usage?.cacheRead);
  const cacheWriteTokens = tokenCount(usage?.cacheWrite);
  return {
    agentId,
    model,
    outcome: outcome(message),
    ...(input === undefined ? {} : { inputTokens: input + (cacheReadTokens ?? 0) }),
    ...(outputTokens === undefined ? {} : { outputTokens }),
    ...(cacheReadTokens === undefined ? {} : { cacheReadTokens }),
    ...(cacheWriteTokens === undefined ? {} : { cacheWriteTokens }),
  };
}

export function createOmpModelUsageObserver(
  observe: ModelUsageObserver | undefined,
  agentId: string | undefined,
  logger: Logger,
): OmpModelCallObserver | undefined {
  if (!observe || !agentId) return undefined;
  const observed = new Set<string>();

  function isDuplicate(message: AssistantMessage): boolean {
    // Identical usage or text is not proof that two assistant messages are the same call.
    const id = modelCallId(message);
    if (!id) return false;
    if (observed.has(id)) return true;
    observed.add(id);
    if (observed.size > MAX_OBSERVED_OMP_CALL_IDS) {
      const oldest = observed.values().next();
      if (!oldest.done) observed.delete(oldest.value);
    }
    return false;
  }

  return (message, fallbackModel) => {
    const model = servedModel(message) || fallbackModel;
    if (!model || isDuplicate(message)) return;
    try {
      observe(normalizeUsage(agentId, model, message));
    } catch (error) {
      logger.debug({ err: error }, "OMP model usage observation failed");
    }
  };
}
