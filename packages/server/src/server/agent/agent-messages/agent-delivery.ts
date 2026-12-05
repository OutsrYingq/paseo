import type { Logger } from "pino";
import type { AgentManager } from "../agent-manager.js";
import type { AgentStorage } from "../agent-storage.js";
import { sendPreparedPromptToAgent, waitForAgentRunStartWithTimeout } from "../agent-prompt.js";
import { createAgentMessageDelivery } from "./delivery.js";

export function createManagedAgentMessageDelivery(
  agentManager: AgentManager,
  agentStorage: AgentStorage,
  logger: Logger,
  separateImagePrompts = false,
) {
  return createAgentMessageDelivery({
    separateImagePrompts,
    tryRunOutOfBand: (request, onAccepted) =>
      agentManager.tryRunOutOfBand(
        request.recipientId,
        request.prompt,
        {
          clientMessageId: request.messageIds[0],
          ...(request.uploadedImages.length > 0 ? { uploadedImages: request.uploadedImages } : {}),
        },
        onAccepted,
      ),
    isRunning: (agentId) => agentManager.hasInFlightRun(agentId),
    canSteer: (agentId) => agentManager.canSteer(agentId),
    hasPendingPermission: (agentId) => agentManager.hasPendingPermissions(agentId),
    subscribe: (notify) =>
      agentManager.subscribe(
        (event) => {
          if (event.type === "agent_state") notify(event.agent.id);
        },
        { replayState: false },
      ),
    onStop: (notify) => agentManager.onStop(notify),
    dispatch: async (batch) => {
      const dispatch = await sendPreparedPromptToAgent({
        agentManager,
        agentStorage,
        agentId: batch.recipientId,
        prompt: batch.prompt,
        ...(batch.uploadedImages.length > 0 ? { uploadedImages: batch.uploadedImages } : {}),
        activeTurnBehavior: batch.activeTurnBehavior,
        idleOnly: batch.idleOnly,
        admit: batch.admit,
        validate: batch.validate,
        sessionMode: batch.sessionMode,
        clearPendingPermissions: batch.clearPendingPermissions,
        unarchive: batch.unarchive,
        runOptions: { clientMessageId: batch.messageIds[0] },
        logger,
      });
      if (dispatch.disposition === "turn_started") {
        await waitForAgentRunStartWithTimeout(agentManager, batch.recipientId, dispatch.started);
        if (dispatch.finished) return { finished: dispatch.finished };
      }
      return dispatch.disposition;
    },
    awaitStart: (agentId, started) =>
      waitForAgentRunStartWithTimeout(agentManager, agentId, started),
    onError: (err, batch) =>
      logger.error(
        { err, agentId: batch.recipientId, messageIds: batch.messageIds },
        "Agent message batch dispatch failed",
      ),
  });
}
