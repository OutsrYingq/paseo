import { randomUUID } from "node:crypto";
import type { SessionInboundMessage } from "@getpaseo/protocol/messages";
import type { Logger } from "pino";
import type { AgentManager } from "./agent/agent-manager.js";
import {
  workerMessageHeld,
  type WorkerAgentMessageDelivery,
} from "./agent/agent-messages/delivery.js";
import type { AgentMessageBehavior } from "./agent/agent-messages/guidance.js";
import {
  sendPromptToAgent,
  unarchiveAgentState,
  waitForAgentRunStartWithTimeout,
} from "./agent/agent-prompt.js";
import type { ResolvedAgentPrompt } from "./agent/prompt-attachments.js";
import type { LogicalHost, WorkerQueuedSend, WorkerSendBinding } from "./logical-hosts.js";
import { fingerprintMessageRequest, type MessageReceipts } from "./message-receipts/index.js";
import { workerAdmission } from "./paseo-admission.js";
import { requireWorkerWorkspacePath } from "./workspace-automation-gate.js";

export async function sendWorkerMessage(input: {
  host: LogicalHost;
  agentId: string;
  msg: Extract<SessionInboundMessage, { type: "send_agent_message_request" }>;
  prompt: ResolvedAgentPrompt;
  agentManager: AgentManager;
  agentMessages: WorkerAgentMessageDelivery;
  messageReceipts: MessageReceipts;
  prepare(): Promise<void>;
  track(sent: Promise<void>): void;
  logger: Logger;
}): Promise<{
  status: "queued";
  activeTurnBehavior: AgentMessageBehavior;
  guidance: string;
} | void> {
  const { host, agentId, msg, prompt, agentManager, agentMessages, messageReceipts, logger } =
    input;
  const authority = workerAdmission.getStore();
  if (authority?.host !== host) throw new Error("Worker send requires a current admission");
  authority.assertAllowed();
  const record = await host.agents.get(agentId);
  if (!record?.workspaceId) throw new Error("Worker agent requires a registered workspace");
  const workspace = await host.workspaces.get(record.workspaceId);
  if (!workspace) throw new Error("Worker workspace not found");
  const binding: WorkerSendBinding = {
    workspaceId: record.workspaceId,
    cwd: requireWorkerWorkspacePath(workspace),
    workspaceCreatedAt: workspace.createdAt,
    agentCreatedAt: record.createdAt,
  };
  const assertBinding = (allowArchived = false) => {
    authority.assertAllowed();
    const current = host.agents.getCached(agentId);
    const currentWorkspace = host.workspaces.getCached(binding.workspaceId);
    if (
      !current ||
      current.createdAt !== binding.agentCreatedAt ||
      current.workspaceId !== binding.workspaceId ||
      current.cwd !== binding.cwd ||
      !currentWorkspace ||
      currentWorkspace.createdAt !== binding.workspaceCreatedAt ||
      requireWorkerWorkspacePath(currentWorkspace, "history") !== binding.cwd
    ) {
      throw new Error("Worker agent workspace binding changed");
    }
    if (
      currentWorkspace.archivedAt ||
      host.workspaces.isPublicationDeferred(binding.workspaceId) ||
      (!allowArchived && current.archivedAt)
    ) {
      throw workerMessageHeld;
    }
  };
  assertBinding(true);

  const requested = msg.activeTurnBehavior ?? "interrupt";
  const messageId = msg.messageId;
  const request = {
    prompt: prompt.prompt,
    ...(prompt.uploadedImages.length ? { uploadedImages: prompt.uploadedImages } : {}),
    sessionMode: msg.sessionMode,
    activeTurnBehavior: requested,
  };
  const fingerprint = messageId ? fingerprintMessageRequest(request) : undefined;
  const queue = host.workerSends;
  const key = host.workerSendKey(agentId);
  const entries = queue.get(key);
  const matchesBinding = (other: WorkerSendBinding) =>
    other.workspaceId === binding.workspaceId &&
    other.cwd === binding.cwd &&
    other.workspaceCreatedAt === binding.workspaceCreatedAt &&
    other.agentCreatedAt === binding.agentCreatedAt;
  const findReplay = () => {
    for (const entry of entries?.values() ?? []) {
      if (entry.state === "held" && !matchesBinding(entry.binding)) queue.remove(key, entry);
    }
    const existing = messageId ? entries?.get(messageId) : undefined;
    if (!existing) return undefined;
    if (existing.fingerprint !== fingerprint) throw new Error("agent_request_key_conflict");
    if (!matchesBinding(existing.binding)) throw new Error("agent_request_outcome_unknown");
    // An attempted send must go through the durable pending/completed check.
    return existing.state === "attempted" ? undefined : existing;
  };
  const existing = findReplay();

  const attach = (entry: WorkerQueuedSend, held: boolean) => {
    const receipt = agentMessages.enqueue(
      {
        ...entry.prompt,
        activeTurnBehavior: "queue",
        clearPendingPermissions: false,
        retainOnStop: () => {
          entry.state = "held";
        },
        validateDispatch: assertBinding,
        onAttempt: () => {
          entry.state = "attempted";
        },
      },
      held,
    );
    entry.state = "live";
    const sent = receipt.dispatched.then(() =>
      entry.fingerprint
        ? messageReceipts.completeQueued(agentId, entry.prompt.messageId, entry.fingerprint)
        : undefined,
    );
    host.track(sent);
    input.track(sent);
    void sent.then(
      () => queue.remove(key, entry),
      (error) => {
        if (error === workerMessageHeld) return;
        queue.remove(key, entry);
        logger.error({ err: error, agentId }, "Failed to dispatch queued Worker message");
      },
    );
    return receipt;
  };
  const restore = () => {
    assertBinding();
    for (const entry of queue.get(key)?.values() ?? []) {
      if (entry.state === "held" && matchesBinding(entry.binding)) attach(entry, true);
    }
  };
  const prepare = async () => {
    assertBinding(true);
    if (host.agents.getCached(agentId)?.archivedAt) {
      await unarchiveAgentState(host.agents, agentManager, agentId);
    }
    assertBinding();
    await input.prepare();
    assertBinding();
  };

  if (existing) {
    if (existing.state === "held") {
      await prepare();
      restore();
      agentMessages.releaseHeld(agentId);
    }
    return {
      status: "queued" as const,
      activeTurnBehavior: "queue" as const,
      guidance: "The message is queued for delivery.",
    };
  }

  const enqueue = async () => {
    let entry: WorkerQueuedSend | undefined;
    const reserve = async () => {
      await prepare();
      entry = queue.reserve(
        key,
        binding,
        {
          recipientId: agentId,
          messageId: messageId ?? randomUUID(),
          prompt: request.prompt,
          uploadedImages: request.uploadedImages,
          sessionMode: request.sessionMode,
        },
        fingerprint,
      );
    };
    try {
      if (messageId && fingerprint) {
        if (!(await messageReceipts.beginQueued(agentId, messageId, fingerprint, reserve))) return;
      } else {
        await reserve();
      }
      restore();
      return attach(entry!, false);
    } catch (error) {
      if (entry) queue.remove(key, entry);
      agentMessages.detachHeld(agentId);
      throw error;
    }
  };
  if (requested === "queue") return enqueue();

  const send = async (beforeDispatch: () => Promise<void>) => {
    await prepare();
    restore();
    try {
      const result = await sendPromptToAgent({
        agentMessages,
        agentManager,
        agentStorage: host.agents,
        agentId,
        ...prompt,
        messageId,
        activeTurnBehavior: requested,
        sessionMode: msg.sessionMode,
        clearPendingPermissions: true,
        validate: assertBinding,
        admit: () => {
          assertBinding();
          return true;
        },
        beforeDispatch,
        logger,
      });
      if (result.disposition === "turn_started") {
        await waitForAgentRunStartWithTimeout(agentManager, agentId, result.started, host.signal);
      }
    } finally {
      agentMessages.detachHeld(agentId);
    }
  };
  if (messageId) await messageReceipts.send({ agentId, messageId, request, send });
  else await send(async () => {});
}
