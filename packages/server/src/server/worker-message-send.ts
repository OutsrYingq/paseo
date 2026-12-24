import { randomUUID } from "node:crypto";
import type { QueuedProviderSwitch, SessionInboundMessage } from "@getpaseo/protocol/messages";
import type { Logger } from "pino";
import { AgentProviderSwitchStartError, type AgentManager } from "./agent/agent-manager.js";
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
import { startProviderSwitchTurn } from "./agent/provider-switch-turn.js";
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

async function createWorkerBinding(host: LogicalHost, agentId: string) {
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
  return { binding, record, assertBinding };
}

function watchQueuedDispatchError(
  dispatched: Promise<unknown>,
  onError?: (error: unknown) => void,
): void {
  void dispatched.catch((error: unknown) => {
    if (error instanceof Error && error.name === "AbortError") return;
    onError?.(error);
  });
}

async function matchExistingQueuedItem(input: {
  agentMessages: WorkerAgentMessageDelivery;
  agentId: string;
  messageId: string;
  fingerprint: string;
  binding: WorkerQueueBinding;
  beforeRelease?: () => Promise<void>;
}): Promise<boolean> {
  const { held: queueHeld, items } = await input.agentMessages.list(input.agentId);
  const existing = items.find((item) => item.id === input.messageId);
  if (!existing) return false;
  if (existing.fingerprint !== input.fingerprint) throw new Error("agent_request_key_conflict");
  if (!matchesNonPodBinding(existing.workerBinding, input.binding)) {
    throw new Error("agent_request_outcome_unknown");
  }
  if (existing.state === "queued" && (existing.held || queueHeld)) {
    await input.beforeRelease?.();
    await input.agentMessages.releaseHeld(input.agentId);
  }
  return true;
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
  logger: Logger;
}): Promise<{
  status: "queued";
  activeTurnBehavior: AgentMessageBehavior;
  guidance: string;
} | void> {
  const { host, agentId, msg, prompt, agentManager, agentMessages, messageReceipts, logger } =
    input;
  const { binding, assertBinding } = await createWorkerBinding(host, agentId);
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

export interface SendWorkerProviderSwitchInput {
  host: LogicalHost;
  agentId: string;
  msg: Extract<SessionInboundMessage, { type: "agent.provider.switch.request" }>;
  prompt: ResolvedAgentPrompt;
  providerSwitch: QueuedProviderSwitch;
  agentManager: AgentManager;
  agentMessages: WorkerAgentMessageDelivery;
  messageReceipts: MessageReceipts;
  seedTitle?: () => Promise<void>;
  onQueuedDispatchError?: (error: unknown) => void;
  logger: Logger;
}

export async function sendWorkerProviderSwitch(
  input: SendWorkerProviderSwitchInput,
): Promise<{ status: "queued" } | void> {
  const { host, agentId, msg, prompt, providerSwitch, agentMessages, messageReceipts } = input;
  const { binding, record, assertBinding } = await createWorkerBinding(host, agentId);
  if (record.archivedAt) {
    throw new Error(`Agent is archived: ${agentId}`);
  }
  assertBinding(false);

  const request = {
    kind: "provider_switch",
    provider: providerSwitch.provider,
    model: providerSwitch.model ?? null,
    modeId: providerSwitch.modeId ?? null,
    thinkingOptionId: providerSwitch.thinkingOptionId ?? null,
    providerOptions: providerSwitch.providerOptions ?? null,
    prompt: prompt.fingerprintPrompt,
    ...(prompt.fingerprintUploadedImages.length
      ? { uploadedImages: prompt.fingerprintUploadedImages }
      : {}),
  };
  const fingerprint = fingerprintMessageRequest(request);

  if (
    await matchExistingQueuedItem({
      agentMessages,
      agentId,
      messageId: msg.messageId,
      fingerprint,
      binding,
      beforeRelease: async () => assertBinding(false),
    })
  ) {
    return { status: "queued" };
  }

  if (msg.activeTurnBehavior === "queue") {
    return await enqueueWorkerProviderSwitch(input, {
      binding,
      request,
      fingerprint,
      assertBinding,
    });
  }

  return await dispatchDirectWorkerProviderSwitch(input, {
    binding,
    request,
    fingerprint,
    assertBinding,
    messageReceipts,
  });
}

async function enqueueWorkerProviderSwitch(
  input: SendWorkerProviderSwitchInput,
  context: {
    binding: WorkerQueueBinding;
    request: Record<string, unknown>;
    fingerprint: string;
    assertBinding: (allowArchived?: boolean) => void;
  },
): Promise<{ status: "queued" } | void> {
  const { agentId, msg, prompt, providerSwitch, agentMessages, messageReceipts } = input;
  let queued = false;
  await messageReceipts.accept({
    agentId,
    messageId: msg.messageId,
    request: context.request,
    persistPending: true,
    admit: async () => {
      context.assertBinding(false);
      if (input.agentManager.getAgent(agentId)) {
        await input.seedTitle?.();
      }
      const receipt = await agentMessages.enqueue({
        recipientId: agentId,
        messageId: msg.messageId,
        text: msg.text,
        attachments: prompt.attachments,
        providerSwitch,
        activeTurnBehavior: "queue",
        clearPendingPermissions: false,
        unarchive: false,
        fingerprint: context.fingerprint,
        workerBinding: context.binding,
        beforeDispatch: async () => {
          context.assertBinding(false);
          await messageReceipts.markPending(agentId, msg.messageId, context.fingerprint);
        },
      });
      watchQueuedDispatchError(receipt.dispatched, input.onQueuedDispatchError);
      queued = true;
    },
  });
  return queued ? { status: "queued" } : undefined;
}

async function dispatchDirectWorkerProviderSwitch(
  input: SendWorkerProviderSwitchInput,
  context: {
    binding: WorkerQueueBinding;
    request: Record<string, unknown>;
    fingerprint: string;
    assertBinding: (allowArchived?: boolean) => void;
    messageReceipts: MessageReceipts;
  },
): Promise<{ status: "queued" } | void> {
  const { host, agentId, msg, prompt, providerSwitch, agentManager, agentMessages, logger } = input;
  let queued = false;
  const send = async (beforeDispatch: () => Promise<void>): Promise<"queued" | void> => {
    context.assertBinding(false);
    const switched = await agentMessages.sendDirect(
      {
        recipientId: agentId,
        prompt: prompt.prompt,
        text: msg.text,
        attachments: prompt.attachments,
        uploadedImages: prompt.uploadedImages,
        messageId: msg.messageId,
        sessionMode: providerSwitch.modeId ?? undefined,
        providerSwitch,
        unarchive: false,
        fingerprint: context.fingerprint,
        workerBinding: context.binding,
      },
      (joined) =>
        startProviderSwitchTurn({
          agentManager,
          logger,
          agentId,
          providerSwitch,
          prompt: joined.prompt,
          uploadedImages: joined.uploadedImages,
          messageId: msg.messageId,
          beforeDispatch: async () => {
            context.assertBinding(false);
            await beforeDispatch();
          },
        }),
    );
    if (switched.disposition === "queued") {
      await beforeDispatch();
      queued = true;
      watchQueuedDispatchError(switched.receipt.dispatched, input.onQueuedDispatchError);
      return "queued";
    }
    await input.seedTitle?.();
    if (switched.disposition === "turn_started") {
      try {
        await waitForAgentRunStartWithTimeout(agentManager, agentId, switched.started, host.signal);
      } catch (startError) {
        const liveAgent = agentManager.getAgent(agentId) ?? switched.agent;
        throw new AgentProviderSwitchStartError(liveAgent, startError);
      }
    }
  };
  await context.messageReceipts.send({
    agentId,
    messageId: msg.messageId,
    request: context.request,
    send,
  });
  return queued ? { status: "queued" } : undefined;
}
