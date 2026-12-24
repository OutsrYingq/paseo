import { randomUUID } from "node:crypto";
import type { Logger } from "pino";
import type { AgentManager } from "../agent-manager.js";
import type { AgentStorage } from "../agent-storage.js";
import type { ImageLimits } from "../preprocess-image.js";
import { sendPreparedPromptToAgent, waitForAgentRunStartWithTimeout } from "../agent-prompt.js";
import { workerAdmission, type WorkerAuthority } from "../../paseo-admission.js";
import {
  createAgentMessageDelivery,
  type AgentMessageDeliveryDependencies,
  type EnqueueAgentMessageInput,
  type ReconcileUnknownPolicy,
  type WorkerAgentMessageDelivery,
} from "./delivery.js";
import type { AgentMessageQueueStore } from "./store.js";

export interface ManagedAgentMessageDeliveryOptions {
  agentManager: AgentManager;
  agentStorage: AgentStorage;
  store: AgentMessageQueueStore;
  logger: Logger;
  paseoHome?: string;
  imageLimits?: ImageLimits;
  strictUploadedImages?: boolean;
  separateImagePrompts?: boolean;
  reconcileUnknownPolicy?: ReconcileUnknownPolicy;
  deferMarkDispatching?: boolean;
  refreshWorkerBinding?: AgentMessageDeliveryDependencies["refreshWorkerBinding"];
  onActiveDelivery?: AgentMessageDeliveryDependencies["onActiveDelivery"];
  onHoldPersistFailed?: AgentMessageDeliveryDependencies["onHoldPersistFailed"];
  onHoldCleared?: AgentMessageDeliveryDependencies["onHoldCleared"];
  checkPersistedReceipt?: AgentMessageDeliveryDependencies["checkPersistedReceipt"];
  onIndeterminateRecovery?: AgentMessageDeliveryDependencies["onIndeterminateRecovery"];
  classifyRestoredRecord?: AgentMessageDeliveryDependencies["classifyRestoredRecord"];
  recipientStatus?: AgentMessageDeliveryDependencies["recipientStatus"];
  onClearedMessageIdsPurged?: AgentMessageDeliveryDependencies["onClearedMessageIdsPurged"];
  readHistory?: AgentMessageDeliveryDependencies["readHistory"];
  onDelivered?: AgentMessageDeliveryDependencies["onDelivered"];
  validateDispatch?: (recipientId: string) => void;
  beforeDispatchBatch?: (
    recipientId: string,
    messageIds: readonly string[],
  ) => Promise<void> | void;
  defaultWorkerAuthority?: WorkerAuthority;
  awaitStartSignal?: AbortSignal;
  onError?: AgentMessageDeliveryDependencies["onError"];
}

function authorityKey(recipientId: string, messageId: string): string {
  return `${recipientId}\0${messageId}`;
}

export function createManagedAgentMessageDelivery(
  options: ManagedAgentMessageDeliveryOptions,
): WorkerAgentMessageDelivery {
  const { agentManager, agentStorage, store, logger } = options;
  const capturedAuthorities = new Map<string, WorkerAuthority>();

  const captureAuthority = (
    recipientId: string,
    messageId: string,
    authority: WorkerAuthority,
    dispatched: Promise<unknown>,
  ) => {
    const key = authorityKey(recipientId, messageId);
    capturedAuthorities.set(key, authority);
    const cleanup = () => {
      if (capturedAuthorities.get(key) === authority) capturedAuthorities.delete(key);
    };
    dispatched.then(cleanup, cleanup);
  };

  const resolveAuthority = (
    recipientId: string,
    messageIds: readonly string[],
  ): WorkerAuthority | undefined => {
    for (const id of messageIds) {
      const captured = capturedAuthorities.get(authorityKey(recipientId, id));
      if (captured) return captured;
    }
    return options.defaultWorkerAuthority;
  };

  const runWithAuthority = <T>(
    recipientId: string,
    messageIds: readonly string[],
    operation: () => Promise<T>,
  ): Promise<T> => {
    const authority = resolveAuthority(recipientId, messageIds);
    if (!authority) return operation();
    authority.assertAllowed();
    return workerAdmission.run(authority, operation);
  };

  const delivery = createAgentMessageDelivery({
    store,
    paseoHome: options.paseoHome,
    imageLimits: options.imageLimits,
    strictUploadedImages: options.strictUploadedImages,
    separateImagePrompts: options.separateImagePrompts ?? false,
    batchScope: (recipientId, messageId) =>
      capturedAuthorities.get(authorityKey(recipientId, messageId)) ??
      options.defaultWorkerAuthority,
    onMessagesReleased: (recipientId, messages) => {
      const authority = workerAdmission.getStore();
      if (!authority || authority === options.defaultWorkerAuthority || !authority.allowsWork) {
        return;
      }
      if (
        options.defaultWorkerAuthority &&
        authority.host !== options.defaultWorkerAuthority.host
      ) {
        return;
      }
      for (const { id, dispatched } of messages) {
        captureAuthority(recipientId, id, authority, dispatched);
      }
    },
    reconcileUnknownPolicy: options.reconcileUnknownPolicy,
    deferMarkDispatching: options.deferMarkDispatching,
    refreshWorkerBinding: options.refreshWorkerBinding,
    onActiveDelivery: options.onActiveDelivery,
    onHoldPersistFailed: options.onHoldPersistFailed,
    onHoldCleared: options.onHoldCleared,
    checkPersistedReceipt: options.checkPersistedReceipt,
    onIndeterminateRecovery: options.onIndeterminateRecovery,
    classifyRestoredRecord: options.classifyRestoredRecord,
    recipientStatus: options.recipientStatus,
    onClearedMessageIdsPurged: options.onClearedMessageIdsPurged,
    readHistory: options.readHistory
      ? (recipientId) => runWithAuthority(recipientId, [], () => options.readHistory!(recipientId))
      : undefined,
    onDelivered: options.onDelivered,
    tryRunOutOfBand: (request, onAccepted) =>
      runWithAuthority(request.recipientId, request.messageIds, () =>
        agentManager.tryRunOutOfBand(
          request.recipientId,
          request.prompt,
          {
            clientMessageId: request.messageIds[0],
            ...(request.uploadedImages.length > 0
              ? { uploadedImages: request.uploadedImages }
              : {}),
            ...(request.uploadedImagesByMessageId.size > 0
              ? { uploadedImagesByMessageId: request.uploadedImagesByMessageId }
              : {}),
          },
          onAccepted,
        ),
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
    onFollowUpCleared: (agentId) => agentManager.releasePendingTurnClaim(agentId),
    dispatch: (batch) =>
      runWithAuthority(batch.recipientId, batch.messageIds, async () => {
        const dispatch = await sendPreparedPromptToAgent({
          agentManager,
          agentStorage,
          agentId: batch.recipientId,
          prompt: batch.prompt,
          ...(batch.uploadedImages.length > 0 ? { uploadedImages: batch.uploadedImages } : {}),
          ...(batch.uploadedImagesByMessageId.size > 0
            ? { uploadedImagesByMessageId: batch.uploadedImagesByMessageId }
            : {}),
          activeTurnBehavior: batch.activeTurnBehavior,
          idleOnly: batch.idleOnly,
          replaceRunning: batch.replaceRunning,
          admit: batch.admit,
          validate: options.validateDispatch
            ? () => options.validateDispatch!(batch.recipientId)
            : undefined,
          beforeDispatch:
            options.beforeDispatchBatch || batch.markAttempted
              ? async () => {
                  await options.beforeDispatchBatch?.(batch.recipientId, batch.messageIds);
                  if (batch.markAttempted && !(await batch.markAttempted())) {
                    throw new Error("Queued agent message was withdrawn");
                  }
                }
              : undefined,
          sessionMode: batch.sessionMode,
          clearPendingPermissions: batch.clearPendingPermissions,
          unarchive: batch.unarchive,
          runOptions: { clientMessageId: batch.messageIds[0] },
          logger,
        });
        if (dispatch.disposition === "turn_started") {
          await waitForAgentRunStartWithTimeout(
            agentManager,
            batch.recipientId,
            dispatch.started,
            options.awaitStartSignal,
          );
        }
        return dispatch.disposition;
      }),
    awaitStart: (agentId, started) =>
      waitForAgentRunStartWithTimeout(agentManager, agentId, started, options.awaitStartSignal),
    onError:
      options.onError ??
      ((err, batch) =>
        logger.error(
          { err, agentId: batch.recipientId, messageIds: batch.messageIds },
          "Agent message batch dispatch failed",
        )),
  });

  return {
    ...delivery,
    async enqueue(message: EnqueueAgentMessageInput) {
      const authority = workerAdmission.getStore();
      authority?.assertAllowed();
      const messageId = message.messageId ?? randomUUID();
      const key = authorityKey(message.recipientId, messageId);
      if (authority) capturedAuthorities.set(key, authority);
      try {
        const receipt = await delivery.enqueue({ ...message, messageId });
        if (authority) {
          captureAuthority(message.recipientId, messageId, authority, receipt.dispatched);
        }
        return receipt;
      } catch (error) {
        if (authority && capturedAuthorities.get(key) === authority) {
          capturedAuthorities.delete(key);
        }
        throw error;
      }
    },
    async close() {
      try {
        await delivery.close();
      } finally {
        capturedAuthorities.clear();
      }
    },
  };
}
