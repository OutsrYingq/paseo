import { randomUUID } from "node:crypto";
import type { SessionInboundMessage } from "@getpaseo/protocol/messages";
import type { Logger } from "pino";
import type { AgentManager } from "./agent/agent-manager.js";
import {
  workerMessageHeld,
  type WorkerAgentMessageDelivery,
} from "./agent/agent-messages/delivery.js";
import type { AgentMessageBehavior } from "./agent/agent-messages/guidance.js";
import type { WorkerQueueBinding } from "./agent/agent-messages/store.js";
import {
  sendPromptToAgent,
  unarchiveAgentState,
  waitForAgentRunStartWithTimeout,
} from "./agent/agent-prompt.js";
import type { ResolvedAgentPrompt } from "./agent/prompt-attachments.js";
import type { LogicalHost } from "./logical-hosts.js";
import { fingerprintMessageRequest, type MessageReceipts } from "./message-receipts/index.js";
import { workerAdmission } from "./paseo-admission.js";
import { requireWorkerWorkspacePath } from "./workspace-automation-gate.js";

function matchesNonPodBinding(
  saved: WorkerQueueBinding | undefined,
  current: WorkerQueueBinding,
): boolean {
  return (
    saved !== undefined &&
    saved.workspaceId === current.workspaceId &&
    saved.cwd === current.cwd &&
    saved.workspaceCreatedAt === current.workspaceCreatedAt &&
    saved.agentCreatedAt === current.agentCreatedAt
  );
}

export async function sendWorkerMessage(input: {
  host: LogicalHost;
  agentId: string;
  msg: Extract<SessionInboundMessage, { type: "send_agent_message_request" }>;
  prompt: ResolvedAgentPrompt;
  agentManager: AgentManager;
  agentMessages: WorkerAgentMessageDelivery;
  messageReceipts: MessageReceipts;
  prepare(): Promise<void>;
  track?(sent: Promise<void>): void;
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
  const runtime = host.getWorkerRuntime();
  if (!runtime) throw new Error("Worker send requires an active Worker runtime");
  const record = await host.agents.get(agentId);
  if (!record?.workspaceId) throw new Error("Worker agent requires a registered workspace");
  const workspace = await host.workspaces.get(record.workspaceId);
  if (!workspace) throw new Error("Worker workspace not found");
  const binding: WorkerQueueBinding = {
    podUid: runtime.podUid,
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
  // Preserve exact v0.18.2 request shape (un-preprocessed inline images + client-uploaded images
  // only, excluding random inline-image upload IDs) so retries and rollback compute identical SHA-256.
  const request = {
    prompt: prompt.fingerprintPrompt,
    ...(prompt.fingerprintUploadedImages.length
      ? { uploadedImages: prompt.fingerprintUploadedImages }
      : {}),
    sessionMode: msg.sessionMode,
    activeTurnBehavior: requested,
  };
  const fingerprint = messageId ? fingerprintMessageRequest(request) : undefined;

  const prepare = async () => {
    assertBinding(true);
    if (host.agents.getCached(agentId)?.archivedAt) {
      await unarchiveAgentState(host.agents, agentManager, agentId);
    }
    assertBinding();
    await input.prepare();
    assertBinding();
  };

  const trackDispatched = (dispatched: Promise<unknown>) => {
    const hostAborted = new Promise<void>((resolve) => {
      if (host.signal.aborted) resolve();
      else host.signal.addEventListener("abort", () => resolve(), { once: true });
    });
    const tracked = Promise.race([
      dispatched.then(
        () => undefined,
        () => undefined,
      ),
      hostAborted,
    ]);
    host.track(tracked);
    input.track?.(tracked);
  };

  if (requested === "queue") {
    if (messageId) {
      const { held: queueHeld, items } = await agentMessages.list(agentId);
      const existing = items.find((item) => item.id === messageId);
      if (existing) {
        if (existing.fingerprint !== fingerprint) throw new Error("agent_request_key_conflict");
        if (!matchesNonPodBinding(existing.workerBinding, binding)) {
          throw new Error("agent_request_outcome_unknown");
        }
        if (existing.state === "queued" && (existing.held || queueHeld)) {
          await prepare();
          await agentMessages.releaseHeld(agentId);
        }
        return {
          status: "queued" as const,
          activeTurnBehavior: "queue" as const,
          guidance: "The message is queued for delivery.",
        };
      }
    }

    let queuedReceipt:
      | {
          status: "queued";
          activeTurnBehavior: AgentMessageBehavior;
          guidance: string;
        }
      | undefined;

    const admit = async () => {
      await prepare();
      const effectiveMessageId = messageId ?? randomUUID();
      const receipt = await agentMessages.enqueue({
        recipientId: agentId,
        messageId: effectiveMessageId,
        text: msg.text,
        attachments: prompt.attachments,
        sessionMode: msg.sessionMode,
        activeTurnBehavior: "queue",
        clearPendingPermissions: false,
        fingerprint,
        workerBinding: binding,
        beforeDispatch: async () => {
          assertBinding();
          if (fingerprint) {
            await messageReceipts.markPending(agentId, effectiveMessageId, fingerprint);
          }
        },
      });
      trackDispatched(receipt.dispatched);
      queuedReceipt = {
        status: "queued",
        activeTurnBehavior: receipt.activeTurnBehavior,
        guidance: receipt.guidance,
      };
    };

    if (messageId) {
      await messageReceipts.accept({ agentId, messageId, request, persistPending: true, admit });
    } else {
      await admit();
    }
    return queuedReceipt;
  }

  let queuedReceipt:
    | {
        status: "queued";
        activeTurnBehavior: AgentMessageBehavior;
        guidance: string;
      }
    | undefined;

  const send = async (beforeDispatch: () => Promise<void>) => {
    await prepare();
    const result = await sendPromptToAgent({
      agentMessages,
      agentManager,
      agentStorage: host.agents,
      agentId,
      prompt: prompt.prompt,
      text: msg.text,
      attachments: prompt.attachments,
      uploadedImages: prompt.uploadedImages,
      messageId,
      fingerprint,
      activeTurnBehavior: requested === "steer" ? "steer" : "interrupt",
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
    if (result.disposition === "queued") {
      trackDispatched(result.receipt.dispatched);
      queuedReceipt = {
        status: "queued",
        activeTurnBehavior: result.receipt.activeTurnBehavior,
        guidance: result.receipt.guidance,
      };
      return "queued" as const;
    }
    if (result.disposition === "turn_started") {
      await waitForAgentRunStartWithTimeout(agentManager, agentId, result.started, host.signal);
    }
  };
  if (messageId) await messageReceipts.send({ agentId, messageId, request, send });
  else await send(async () => {});
  return queuedReceipt;
}
