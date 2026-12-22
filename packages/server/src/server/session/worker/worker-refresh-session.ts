import type { SessionInboundMessage, SessionOutboundMessage } from "@getpaseo/protocol/messages";
import { getErrorMessage } from "@getpaseo/protocol/error-utils";
import type pino from "pino";
import { v4 as uuidv4 } from "uuid";
import {
  type AgentManager,
  type ManagedAgent,
  WorkerRefreshNextStartError,
  type WorkerRefreshScope,
} from "../../agent/agent-manager.js";
import type { AgentMessageDelivery } from "../../agent/agent-messages/index.js";
import type { AgentStorage, StoredAgentRecord } from "../../agent/agent-storage.js";
import { agentRefreshErrorCode, SessionRequestError } from "./worker-host-policy.js";

export type RefreshAgentRequestMessage = Extract<
  SessionInboundMessage,
  {
    type:
      | "refresh_agent_request"
      | "refresh_active_agent_request"
      | "refresh_scoped_active_agent_request";
  }
>;

export interface RefreshAgentOutcome {
  snapshot: ManagedAgent;
  reconciled: Awaited<ReturnType<AgentManager["reconcileProviderHistory"]>> | null;
}

// Connections on one daemon share refreshes; independent managers own independent agents.
const pendingAgentRefreshes = new WeakMap<AgentManager, Map<string, Promise<RefreshAgentOutcome>>>();
// Worker sends can be preparing or committing receipts outside delivery.hasPending().
const pendingWorkerSends = new WeakMap<AgentManager, Map<string, number>>();

export function trackWorkerSend(
  agentManager: AgentManager,
  agentId: string,
  sent: Promise<unknown>,
): void {
  const pending = pendingWorkerSends.get(agentManager) ?? new Map<string, number>();
  pendingWorkerSends.set(agentManager, pending);
  pending.set(agentId, (pending.get(agentId) ?? 0) + 1);
  const release = () => {
    const remaining = (pending.get(agentId) ?? 1) - 1;
    if (remaining > 0) pending.set(agentId, remaining);
    else pending.delete(agentId);
  };
  void sent.then(release, release);
}

export function hasPendingWorkerSend(agentManager: AgentManager, agentId: string): boolean {
  return pendingWorkerSends.get(agentManager)?.has(agentId) === true;
}

export interface HandleRefreshAgentInput {
  msg: RefreshAgentRequestMessage;
  workerHost: boolean;
  agentManager: AgentManager;
  agentStorage: AgentStorage;
  agentMessages: Pick<AgentMessageDelivery, "hasPending">;
  logger: pino.Logger;
  restoreLegacyWorkspace: (agentId: string) => Promise<void>;
  refreshLocalAgent: (agentId: string) => Promise<RefreshAgentOutcome>;
  forwardLiveAgent: (agent: ManagedAgent) => Promise<void>;
  forwardStoredAgent: (record: StoredAgentRecord) => Promise<void>;
  emit: (message: SessionOutboundMessage) => void;
}

export async function handleWorkerRefreshAgentRequest(
  input: HandleRefreshAgentInput,
): Promise<void> {
  const {
    msg,
    workerHost,
    agentManager,
    agentStorage,
    agentMessages,
    logger,
    restoreLegacyWorkspace,
    refreshLocalAgent,
    forwardLiveAgent,
    forwardStoredAgent,
    emit,
  } = input;
  const { agentId, requestId } = msg;
  logger.info({ agentId }, `Refreshing agent ${agentId} from persistence`);

  try {
    if (msg.type !== "refresh_agent_request" && !workerHost) {
      throw new SessionRequestError("unavailable", "Active-agent refresh requires a Worker Host");
    }
    if (!workerHost) await restoreLegacyWorkspace(agentId);
    // Runtime replacement is serialized, but the reply also reconciles provider history.
    // Share the whole reload and reconciliation across connections, including failures.
    const refreshes =
      pendingAgentRefreshes.get(agentManager) ??
      new Map<string, Promise<RefreshAgentOutcome>>();
    pendingAgentRefreshes.set(agentManager, refreshes);
    const expected: WorkerRefreshScope | undefined =
      msg.type === "refresh_scoped_active_agent_request" ? msg.expected : undefined;
    const key = JSON.stringify([
      msg.type,
      agentId,
      expected?.provider,
      expected?.workspaceId,
      expected?.cwd,
    ]);
    let refresh = refreshes.get(key);
    if (!refresh) {
      const started: Promise<RefreshAgentOutcome> = workerHost
        ? agentManager
            .refreshWorkerAgentSession(
              agentId,
              () => hasPendingWorkerSend(agentManager, agentId) || agentMessages.hasPending(agentId),
              false,
              expected,
            )
            .then((snapshot) => ({ snapshot, reconciled: null }))
        : refreshLocalAgent(agentId);
      refresh = started;
      refreshes.set(key, started);
      void started
        .catch(() => undefined)
        .finally(() => {
          if (refreshes.get(key) === started) refreshes.delete(key);
        });
    }
    const { reconciled } = await refresh;
    const liveAgent = agentManager.getAgent(agentId);
    const storedRecord = await agentStorage.get(agentId);
    if (liveAgent && !storedRecord?.archivedAt) {
      await forwardLiveAgent(liveAgent);
    } else if (!liveAgent && storedRecord && !storedRecord.archivedAt) {
      await forwardStoredAgent(storedRecord);
    }
    const timelineSize = (await agentManager.getTimeline(agentId)).length;
    if (requestId) {
      emit({
        type: "status",
        payload: {
          status: "agent_refreshed",
          agentId,
          requestId,
          timelineSize,
          ...(reconciled?.kind === "diverged" ? { historyDiverged: true } : {}),
        },
      });
    }
  } catch (error) {
    if (error instanceof WorkerRefreshNextStartError) {
      if (requestId) {
        emit({
          type: "rpc_error",
          payload: {
            requestId,
            requestType: msg.type,
            code: "agent_refresh_next_start",
            error: error.message,
          },
        });
      }
      return;
    }
    const message = getErrorMessage(error);
    logger.error({ err: error, agentId }, `Failed to refresh agent ${agentId}`);
    if (requestId) {
      emit({
        type: "rpc_error",
        payload: {
          requestId,
          requestType: msg.type,
          error: message,
          code: agentRefreshErrorCode(error),
        },
      });
    }
    emit({
      type: "activity_log",
      payload: {
        id: uuidv4(),
        timestamp: new Date(),
        type: "error",
        content: `Failed to refresh agent: ${message}`,
      },
    });
  }
}
