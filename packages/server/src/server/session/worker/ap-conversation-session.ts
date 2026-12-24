import { setTimeout as delay } from "node:timers/promises";
import type {
  AgentSnapshotPayload,
  CreateAgentRequestMessage,
  QueuedAgentMessagePayload,
  SessionInboundMessage,
  SessionOutboundMessage,
} from "@getpaseo/protocol/messages";
import type {
  SyncCollectionDelta,
  SyncCollectionSnapshot,
} from "@getpaseo/protocol/sync/descriptor";
import type { AgentManager, ManagedAgent } from "../../agent/agent-manager.js";
import type { AgentMessageBehavior } from "../../agent/agent-messages/guidance.js";
import type { AgentSlashCommand } from "../../agent/agent-sdk-types.js";
import type { AgentStorage, StoredAgentRecord } from "../../agent/agent-storage.js";
import {
  AP_CONVERSATION_PROVIDER,
  ApConversationError,
  apRunCommand,
  isApConversationUnavailable,
} from "../../ap-conversations.js";
import type { CreatedAgent } from "../../creation/index.js";
import type { LogicalHost } from "../../logical-hosts.js";
import type { SyncBackend } from "../../sync/index.js";
import { requireWorkerWorkspacePath } from "../../workspace-automation-gate.js";

const AP_CONVERSATION_CONFLICT_MESSAGE =
  "AP conversation state conflicts with this request; open its timeline and try again";

export type UnsupportedApConversationAction =
  | "provider.switch"
  | "rewind"
  | "queue.withdraw"
  | "queue.promote";

const UNSUPPORTED_AP_ACTION_MESSAGES: Record<UnsupportedApConversationAction, string> = {
  "provider.switch": "AP conversations do not support provider switching",
  rewind: "AP conversations do not support timeline rewind",
  "queue.withdraw": "AP conversations do not support agent message queue withdrawal",
  "queue.promote": "AP conversations do not support agent message queue promotion",
};

export function assertApActiveSendBehavior(behavior: AgentMessageBehavior | undefined): void {
  if (behavior === "queue" || behavior === "interrupt") {
    throw new Error(
      `AP conversations do not support ${behavior} during an active Run; wait for it to finish and send a new turn`,
    );
  }
}

export function assertNotApConversationAction(
  record: StoredAgentRecord | null | undefined,
  action: UnsupportedApConversationAction,
): void {
  if (record?.provider === AP_CONVERSATION_PROVIDER) {
    throw new Error(UNSUPPORTED_AP_ACTION_MESSAGES[action]);
  }
}

export function createEmptyApAgentQueueBackend(): SyncBackend<
  { agentId: string },
  SyncCollectionSnapshot<QueuedAgentMessagePayload, { held: boolean }>,
  SyncCollectionDelta<QueuedAgentMessagePayload, { held: boolean }>,
  SyncCollectionDelta<QueuedAgentMessagePayload, { held: boolean }>
> {
  return {
    async read() {
      return {
        mode: "snapshot",
        epoch: "ap-custom:empty",
        headSeq: 0,
        snapshot: { items: [], meta: { held: false } },
      };
    },
    subscribe() {
      return () => {};
    },
  };
}

export class ApConversationSession {
  private readonly deliveredApRuns = new WeakMap<object, Map<string, string | null>>();
  readonly emptyQueueBackend = createEmptyApAgentQueueBackend();

  recordDeliveredAgentState(
    workerHost: boolean,
    source: object,
    message: SessionOutboundMessage,
  ): void {
    if (!workerHost) return;
    let agent: AgentSnapshotPayload | null;
    switch (message.type) {
      case "agent_update":
        if (message.payload.kind === "remove") {
          this.deliveredApRuns.get(source)?.delete(message.payload.agentId);
          return;
        }
        agent = message.payload.agent;
        break;
      case "fetch_agent_response":
      case "fetch_agent_timeline_response":
        agent = message.payload.agent;
        break;
      case "agent_status":
        agent = message.payload.info;
        break;
      case "fetch_agents_response":
        for (const { agent: entry } of message.payload.entries) {
          this.recordDeliveredApAgent(source, entry);
        }
        return;
      default:
        return;
    }
    this.recordDeliveredApAgent(source, agent);
  }

  private recordDeliveredApAgent(source: object, agent: AgentSnapshotPayload | null): void {
    if (agent?.provider !== AP_CONVERSATION_PROVIDER) return;
    let runs = this.deliveredApRuns.get(source);
    if (!runs) this.deliveredApRuns.set(source, (runs = new Map()));
    if (agent.activeTurn && !agent.archivedAt) runs.set(agent.id, agent.activeTurn.turnId);
    else if (
      agent.activeTurn === null &&
      (agent.status === "idle" || agent.status === "error") &&
      !agent.archivedAt
    ) {
      runs.set(agent.id, null);
    } else {
      runs.delete(agent.id);
    }
  }

  deliveredApRun(source: object | undefined, agentId: string): string | null | undefined {
    return source ? this.deliveredApRuns.get(source)?.get(agentId) : undefined;
  }

  async readApConversationAgent(
    workerHost: boolean,
    agentStorage: AgentStorage,
    agentId: string,
  ): Promise<StoredAgentRecord | null> {
    if (!workerHost) return null;
    return this.readStoredApAgent(agentStorage, agentId);
  }

  async readStoredApAgent(
    agentStorage: AgentStorage,
    agentId: string,
  ): Promise<StoredAgentRecord | null> {
    const record = await agentStorage.get(agentId);
    return record?.provider === AP_CONVERSATION_PROVIDER ? record : null;
  }

  async createApConversation(input: {
    host: LogicalHost;
    msg: CreateAgentRequestMessage;
    buildStoredAgentPayload: (record: StoredAgentRecord) => AgentSnapshotPayload;
    onAgentReady?: (agent: AgentSnapshotPayload) => Promise<void>;
  }): Promise<CreatedAgent> {
    const { host, msg, buildStoredAgentPayload, onAgentReady } = input;
    const directory = host.getWorkerRuntime()?.conversationDirectory;
    if (!directory) throw new Error("AP conversations are unavailable on this Host");
    const { workspaceId, clientMessageId, initialPrompt, config } = msg;
    const definitionId = config.providerOptions?.definitionId;
    if (typeof definitionId !== "string" || !definitionId) {
      throw new Error(
        "Select an AgentPlatform profile from the Profiles section of the model picker",
      );
    }
    if (
      !workspaceId ||
      !clientMessageId ||
      !initialPrompt?.trim() ||
      msg.attachments?.length ||
      msg.images?.length ||
      msg.callerAgentId
    ) {
      throw new Error(
        "AP conversations require an existing workspace and an identified plain-text message",
      );
    }
    requireWorkerWorkspacePath(await host.workspaces.get(workspaceId));
    const { conversationId } = await directory.api.start(
      {
        definitionId,
        workspaceId,
        messageId: clientMessageId,
        input: initialPrompt,
      },
      host.signal,
    );
    const record = await directory.register({ conversationId, definitionId, workspaceId });
    const agent = buildStoredAgentPayload(record);
    await onAgentReady?.(agent);
    return { agent, initialPromptStarted: true };
  }

  async listApConversationCommands(input: {
    host: LogicalHost | undefined;
    definitionId: unknown;
    isProviderVisible: boolean;
    signal: AbortSignal;
  }): Promise<AgentSlashCommand[]> {
    const directory = input.host?.getWorkerRuntime()?.conversationDirectory;
    if (!directory || !input.isProviderVisible) {
      throw new Error("AP conversation commands are unavailable on this host");
    }
    if (typeof input.definitionId !== "string" || !input.definitionId) {
      throw new Error("AP conversation definition is missing");
    }
    return directory.listCommands(input.definitionId, input.signal);
  }

  async sendApConversationMessage(input: {
    host: LogicalHost;
    record: StoredAgentRecord;
    msg: Extract<SessionInboundMessage, { type: "send_agent_message_request" }>;
    observedRunId: string | null | undefined;
    requestSignal: AbortSignal;
    emit: (message: SessionOutboundMessage) => void;
  }): Promise<void> {
    const { host, record, msg, observedRunId, requestSignal, emit } = input;
    if (
      !msg.messageId ||
      !msg.text.trim() ||
      msg.attachments?.length ||
      msg.images?.length ||
      msg.sessionMode
    ) {
      throw new Error("AP conversations require an identified plain-text message");
    }
    await this.operateApConversation({
      host,
      record,
      messageId: msg.messageId,
      observedRunId,
      requestSignal,
      message: msg,
    });
    emit({
      type: "send_agent_message_response",
      payload: { agentId: record.id, requestId: msg.requestId, accepted: true, error: null },
    });
  }

  async operateApConversation(input: {
    host: LogicalHost;
    record: StoredAgentRecord;
    messageId: string;
    observedRunId: string | null | undefined;
    requestSignal: AbortSignal;
    message?: { text: string; activeTurnBehavior?: AgentMessageBehavior };
  }): Promise<void> {
    const { host, record, messageId, observedRunId, requestSignal, message } = input;
    const runtime = host.getWorkerRuntime();
    if (!runtime) throw new Error("AP conversations are currently unavailable");
    const conversationId = record.persistence?.sessionId;
    if (!conversationId || record.archivedAt) throw new Error("AP conversation is unavailable");
    requireWorkerWorkspacePath(
      record.workspaceId ? await host.workspaces.get(record.workspaceId) : null,
    );
    const api = runtime.conversationDirectory?.api;
    if (!api) throw new Error("AP conversations are currently unavailable");
    const text = message?.text;
    const signal = AbortSignal.any([host.signal, requestSignal]);
    const operation = text === undefined ? "stop" : "send";
    // The connection's observation is captured before the request yields. A receipt
    // keeps that binding even when the sender reconnects or receives a newer snapshot.
    const runId = await host.admitSend(JSON.stringify([record.id, operation, messageId]), () =>
      runtime.messageReceipts.bindConversationRun({
        agentId: record.id,
        messageId,
        operation,
        text,
        capture: async () => {
          if (observedRunId === undefined || (operation === "stop" && observedRunId === null)) {
            throw new ApConversationError(409, AP_CONVERSATION_CONFLICT_MESSAGE);
          }
          if (observedRunId) assertApActiveSendBehavior(message?.activeTurnBehavior);
          return observedRunId;
        },
      }),
    );
    if (text === undefined) {
      if (runId === null) throw new ApConversationError(409, AP_CONVERSATION_CONFLICT_MESSAGE);
      await api.cancel(conversationId, runId, messageId, signal);
    } else if (runId === null) {
      await api.startRun(conversationId, { messageId, input: text }, signal);
    } else {
      assertApActiveSendBehavior(message?.activeTurnBehavior);
      if (apRunCommand(text)) {
        throw new Error(
          "AP conversation commands require an idle conversation; wait for the active Run to finish and send the command as a new turn",
        );
      }
      await api.steer(conversationId, runId, { messageId, input: text }, signal);
    }
  }

  async retryTimelineLoad(
    agentManager: AgentManager,
    agentId: string,
    signal: AbortSignal,
  ): Promise<ManagedAgent> {
    let consecutiveFailures = 0;
    for (;;) {
      signal.throwIfAborted();
      try {
        return await agentManager.loadWorkerAgentSession(agentId, {
          purpose: "history",
          broadcastTimeline: true,
          signal,
        });
      } catch (error) {
        if (!isApConversationUnavailable(error)) throw error;
        consecutiveFailures++;
        const waitMs = Math.min(750 * 2 ** Math.min(consecutiveFailures - 1, 4), 10_000);
        await delay(waitMs, undefined, { signal, ref: false });
      }
    }
  }

  async refreshLoadedTimeline(input: {
    host: LogicalHost | undefined;
    agent: ManagedAgent;
    agentManager: AgentManager;
    signal: AbortSignal;
  }): Promise<ManagedAgent> {
    const { host, agent, agentManager, signal } = input;
    if (agent.provider !== AP_CONVERSATION_PROVIDER || !agent.persistence) return agent;
    const provider = host?.getWorkerRuntime()?.conversationProvider;
    await provider?.get(agent.persistence.sessionId)?.refresh(signal);
    await agentManager.syncProviderEvents(agent.id);
    return agentManager.getAgent(agent.id) ?? agent;
  }
}
