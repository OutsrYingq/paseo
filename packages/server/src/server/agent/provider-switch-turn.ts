import type { UploadedImage } from "@getpaseo/protocol/agent-types";
import type { QueuedProviderSwitch } from "@getpaseo/protocol/messages";
import type { Logger } from "pino";
import {
  AgentAlreadyOnProviderError,
  AgentProviderSwitchStartError,
  type AgentManager,
  type ManagedAgent,
} from "./agent-manager.js";
import {
  AgentTurnBusyError,
  AgentTurnStartRejectedError,
  sendPreparedPromptToAgent,
  startAgentRun,
  type PromptDispatchResult,
  type SendPromptToAgentParams,
} from "./agent-prompt.js";
import { workerMessageHeld } from "./agent-messages/delivery.js";
import type { AgentPromptInput } from "./agent-sdk-types.js";

export interface ProviderSwitchTurn {
  agentManager: AgentManager;
  logger: Logger;
  agentId: string;
  providerSwitch: QueuedProviderSwitch;
  prompt: AgentPromptInput;
  uploadedImages?: readonly UploadedImage[];
  messageId: string;
  /** Cut a running turn for the switch. Otherwise the switch is rejected while one runs. */
  interruptRunning?: boolean;
  /**
   * Runs right before irreversible provider-switch commit (or before starting the first turn
   * when resuming an already-committed empty segment).
   */
  beforeDispatch?: () => Promise<void>;
  /** Claims the prompt when the target provider admits it. */
  admit?: () => boolean;
}

/**
 * Move a chat to another provider and start the first turn there with `prompt`. A failure after
 * the move is an `AgentProviderSwitchStartError`: the chat stays on the target.
 */
export async function startProviderSwitchTurn(
  turn: ProviderSwitchTurn,
): Promise<PromptDispatchResult & { agent: ManagedAgent }> {
  const { agentManager, agentId, providerSwitch, messageId } = turn;
  let dispatch: PromptDispatchResult | undefined;
  let beforeDispatchRan = false;
  const runBeforeDispatchOnce = turn.beforeDispatch
    ? async () => {
        if (beforeDispatchRan) return;
        beforeDispatchRan = true;
        await turn.beforeDispatch!();
      }
    : undefined;
  const switched = await agentManager.switchAgentProvider(agentId, {
    toProvider: providerSwitch.provider,
    model: providerSwitch.model,
    modeId: providerSwitch.modeId,
    thinkingOptionId: providerSwitch.thinkingOptionId,
    providerOptions: providerSwitch.providerOptions,
    prompt: turn.prompt,
    messageId,
    interruptRunning: turn.interruptRunning,
    beforeCommit: runBeforeDispatchOnce,
    admitFirstTurn: async (result, switchReservationToken) => {
      try {
        await runBeforeDispatchOnce?.();
        dispatch = await startAgentRun(agentManager, agentId, result.handoffPrompt, turn.logger, {
          idleOnly: true,
          skipPluginReload: true,
          switchReservationToken,
          admit: turn.admit,
          runOptions: {
            clientMessageId: messageId,
            ...(turn.uploadedImages?.length ? { uploadedImages: turn.uploadedImages } : {}),
          },
        });
      } catch (error) {
        throw new AgentProviderSwitchStartError(
          agentManager.getAgent(agentId) ?? result.agent,
          error,
        );
      }
    },
  });
  if (!dispatch) throw new Error(`Provider switch for agent ${agentId} started no turn`);
  return { ...dispatch, agent: switched.agent };
}

type QueuedSwitchDispatch = Pick<
  SendPromptToAgentParams,
  | "agentManager"
  | "agentStorage"
  | "agentId"
  | "prompt"
  | "uploadedImages"
  | "activeTurnBehavior"
  | "clearPendingPermissions"
  | "unarchive"
  | "validate"
  | "logger"
> & {
  providerSwitch: QueuedProviderSwitch;
  messageId: string;
  /** Wait for the running turn to end. Otherwise the switch replaces it. */
  idleOnly: boolean;
  admit: () => boolean;
  beforeDispatch?: () => Promise<void> | void;
};

/**
 * Run a provider switch that waited in the message queue. A chat that already moved to the target
 * takes the prompt and the chosen settings. A switch that fails is a rejected turn start, so the
 * queue keeps the message and holds.
 */
export async function runQueuedProviderSwitch(
  queued: QueuedSwitchDispatch,
): Promise<PromptDispatchResult> {
  const { providerSwitch, messageId, validate, beforeDispatch, ...send } = queued;
  validate?.();
  try {
    return await startProviderSwitchTurn({
      agentManager: queued.agentManager,
      logger: queued.logger,
      agentId: queued.agentId,
      providerSwitch,
      prompt: queued.prompt,
      uploadedImages: queued.uploadedImages,
      messageId,
      interruptRunning: !queued.idleOnly,
      beforeDispatch:
        validate || beforeDispatch
          ? async () => {
              validate?.();
              await beforeDispatch?.();
            }
          : undefined,
      admit: queued.admit,
    });
  } catch (error) {
    if (error instanceof AgentAlreadyOnProviderError) {
      return sendPreparedPromptToAgent({
        ...send,
        validate,
        runOptions: { clientMessageId: messageId },
        beforeDispatch: async () => {
          await applySettings(queued.agentManager, queued.agentId, providerSwitch);
          validate?.();
          await beforeDispatch?.();
        },
      });
    }
    if (error === workerMessageHeld) throw error;
    if (error instanceof AgentTurnBusyError && queued.idleOnly) throw error;
    const cause = error instanceof AgentProviderSwitchStartError ? error.cause : error;
    if (cause === workerMessageHeld) throw cause;
    throw new AgentTurnStartRejectedError(cause instanceof Error ? cause.message : String(cause), {
      cause,
    });
  }
}

async function applySettings(
  agentManager: AgentManager,
  agentId: string,
  { model, modeId, thinkingOptionId, providerOptions }: QueuedProviderSwitch,
): Promise<void> {
  if (model) await agentManager.setAgentModel(agentId, model);
  if (modeId) await agentManager.setAgentMode(agentId, modeId);
  if (thinkingOptionId) await agentManager.setAgentThinkingOption(agentId, thinkingOptionId);
  if (providerOptions && Object.keys(providerOptions).length > 0)
    await agentManager.setAgentOptions(agentId, providerOptions);
}
