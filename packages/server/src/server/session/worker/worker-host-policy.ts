import type {
  AgentAttachment,
  CreateAgentRequestMessage,
  SessionEventSubscription,
  SessionInboundMessage,
  UploadedFileAttachment,
} from "@getpaseo/protocol/messages";
import { isTerminalMessage } from "../../../terminal/terminal-session-controller.js";
import {
  WorkerRefreshNextStartError,
  WorkerRefreshRejectedError,
  WorkerRefreshScopeChangedError,
} from "../../agent/agent-manager.js";
import type { AgentSessionConfig } from "../../agent/agent-sdk-types.js";
import {
  checkWorkerImageUpload,
  validateWorkerImage,
  validateWorkerImageCount,
  WORKER_UPLOAD_ID_PATTERN,
} from "../../agent/providers/worker-inline-images.js";
import { workerDocumentBlock, workerDocumentText } from "../../agent/worker-text-input.js";
import { AP_CONVERSATION_PROVIDER } from "../../ap-conversations.js";
import type { LogicalHost } from "../../logical-hosts.js";
import { WorktreeRequestError } from "../../worktree-errors.js";

export class SessionRequestError extends Error {
  constructor(
    readonly code: string,
    message: string,
  ) {
    super(message);
    this.name = "SessionRequestError";
  }
}

export const LOGICAL_HOST_REQUESTS: Partial<Record<SessionInboundMessage["type"], true>> = {
  get_daemon_config_request: true,
  set_daemon_config_request: true,
  fetch_agents_request: true,
  fetch_agent_request: true,
  fetch_agent_history_request: true,
  fetch_workspaces_request: true,
  fetch_workspace_request: true,
  update_agent_request: true,
  "workspace.title.set.request": true,
  "session.events.set_subscription.request": true,
  "subscription.release.request": true,
};

// Explicitly excludes unadapted v0.22.2 requests (agent.provider.switch.request,
// workspace.archive.inspect.request, daemon.auth.password.set.request,
// daemon.clients.list.request, mcp_server.*, plugin.*).
export const WORKER_HOST_REQUESTS: Partial<Record<SessionInboundMessage["type"], true>> = {
  "file.upload.request": true,
  "browser.host.register.request": true,
  "browser.automation.execute.response": true,
  "agent.create.request": true,
  "agent.skills.get_status.request": true,
  "agent.skills.reconcile.request": true,
  "agent.skills.save_selection.request": true,
  "agent.skills.uninstall.request": true,
  "creation.subscribe.request": true,
  "project.add.request": true,
  "project.create_directory.request": true,
  "project.github.clone.request": true,
  "project.list.request": true,
  "project.rename.request": true,
  "project.remove.request": true,
  "workspace.pin.set.request": true,
  "workspace.clear_attention.request": true,
  "workspace.mark_unread.request": true,
  archive_workspace_request: true,
  "workspace.archive.list.request": true,
  "workspace.archive.sync.request": true,
  "workspace.archive.undo.request": true,
  "workspace.recovery.inspect.request": true,
  "workspace.recovery.restore.request": true,
  "workspace.create.request": true,
  checkout_status_request: true,
  "checkout.worktrees.list.request": true,
  "workspace.base_branch.set.request": true,
  validate_branch_request: true,
  branch_suggestions_request: true,
  "checkout.refresh.request": true,
  "diff.subscribe.request": true,
  "diff.unsubscribe.request": true,
  subscribe_checkout_diff_request: true,
  unsubscribe_checkout_diff_request: true,
  "checkout.diff.get.request": true,
  checkout_switch_branch_request: true,
  "workspace.metadata.update.request": true,
  "agent.metadata.update.request": true,
  create_agent_request: true,
  send_agent_message_request: true,
  wait_for_finish_request: true,
  cancel_agent_request: true,
  agent_permission_response: true,
  clear_agent_attention: true,
  resume_agent_request: true,
  refresh_agent_request: true,
  refresh_active_agent_request: true,
  refresh_scoped_active_agent_request: true,
  directory_suggestions_request: true,
  archive_agent_request: true,
  "agent.unarchive.request": true,
  "agent.archive.sync.request": true,
  set_agent_model_request: true,
  set_agent_mode_request: true,
  set_agent_thinking_request: true,
  "agent.config.apply.request": true,
  "agent.queue.sync.request": true,
  "agent.queue.withdraw.request": true,
  "agent.queue.promote.request": true,
  "provider.controls.list.request": true,
  fetch_agent_timeline_request: true,
  "agent.timeline.search.request": true,
  "agent.timeline.list_prompts.request": true,
  "agent.timeline.set_subscription.request": true,
  "agent.rewind.request": true,
  "agent.background_work.list.request": true,
  "agent.background_work.stop.request": true,
  "agent.provider_subagents.list.request": true,
  "agent.provider_subagents.archive.request": true,
  "agent.provider_subagents.timeline.get.request": true,
  list_commands_request: true,
  list_provider_models_request: true,
  list_provider_modes_request: true,
  get_providers_snapshot_request: true,
  refresh_providers_snapshot_request: true,
  file_explorer_request: true,
};

export const WORKER_HOST_EVENTS = new Set<SessionEventSubscription>([
  "agent_permission_request",
  "agent_permission_resolved",
  "agent.background_work.update",
  "agent.provider_subagents.update",
  "checkout_status_update",
  "providers_snapshot_update",
  "project.update",
]);

export function allowsLogicalHostRequest(input: {
  logicalHost: LogicalHost | undefined;
  workerHost: boolean;
  msg: SessionInboundMessage;
  hasTerminalWritePermission: boolean;
}): boolean {
  const { logicalHost, workerHost, msg, hasTerminalWritePermission } = input;
  return (
    !logicalHost ||
    Object.hasOwn(LOGICAL_HOST_REQUESTS, msg.type) ||
    (workerHost && Object.hasOwn(WORKER_HOST_REQUESTS, msg.type)) ||
    Boolean(logicalHost.terminalAvailable && isTerminalMessage(msg) && hasTerminalWritePermission)
  );
}

export function filterLogicalHostEvents(
  events: readonly SessionEventSubscription[],
  workerHost: boolean,
): SessionEventSubscription[] {
  return events.filter(
    (event) =>
      event === "status.server_info" ||
      event === "status.daemon_config_changed" ||
      (workerHost && WORKER_HOST_EVENTS.has(event)),
  );
}

export function validateWorkerImages(
  provider: string | undefined,
  images: CreateAgentRequestMessage["images"],
): void {
  if (!images?.length) return;
  if (provider !== "codex" && provider !== "omp") {
    throw new Error("This Worker provider accepts text input only");
  }
  validateWorkerImageCount(images.length);
  for (const image of images) validateWorkerImage(image);
}

function isWorkerUploadedImageAttachment(
  attachment: AgentAttachment,
): attachment is UploadedFileAttachment & { role: "image" } {
  return attachment.type === "uploaded_file" && attachment.role === "image";
}

function validateWorkerUploadedImageAttachmentMetadata(
  attachment: UploadedFileAttachment & { role: "image" },
): void {
  if (!WORKER_UPLOAD_ID_PATTERN.test(attachment.id)) {
    throw new Error("Uploaded image unavailable on this Worker Host");
  }
  checkWorkerImageUpload(attachment.fileName, attachment.mimeType, attachment.size);
  const trimmedPath = attachment.path.trim();
  if (
    !trimmedPath ||
    trimmedPath.split(/[\\/]+/).some((segment) => segment === ".." || segment === ".pending-upload")
  ) {
    throw new Error("Uploaded image path is invalid for this Worker Host");
  }
}

export async function prepareWorkerAttachments(input: {
  paseoHome: string;
  provider: string | undefined;
  text: string;
  images?: CreateAgentRequestMessage["images"];
  attachments?: readonly AgentAttachment[];
}): Promise<{ text: string; attachments: AgentAttachment[] | undefined }> {
  const imageAttachments: Array<UploadedFileAttachment & { role: "image" }> = [];
  const otherAttachments: AgentAttachment[] = [];
  for (const attachment of input.attachments ?? []) {
    if (isWorkerUploadedImageAttachment(attachment)) {
      imageAttachments.push(attachment);
    } else {
      otherAttachments.push(attachment);
    }
  }

  const totalImages = (input.images?.length ?? 0) + imageAttachments.length;
  if (totalImages > 0) {
    if (input.provider !== "codex" && input.provider !== "omp") {
      throw new Error("This Worker provider accepts text input only");
    }
    validateWorkerImageCount(totalImages);
    if (input.images?.length) {
      for (const image of input.images) validateWorkerImage(image);
    }
    for (const imageAttachment of imageAttachments) {
      validateWorkerUploadedImageAttachmentMetadata(imageAttachment);
    }
  }

  if (otherAttachments.length > 0) {
    const docText = await workerDocumentText(input.paseoHome, input.text, otherAttachments);
    if (input.provider === AP_CONVERSATION_PROVIDER) {
      return { text: docText, attachments: undefined };
    }
    return {
      text: "",
      attachments: [workerDocumentBlock(docText), ...imageAttachments],
    };
  }

  return {
    text: input.text,
    attachments: imageAttachments.length > 0 ? imageAttachments : undefined,
  };
}

export function workerResumeOverrides(
  overrides: Partial<AgentSessionConfig> | undefined,
): Pick<Partial<AgentSessionConfig>, "model" | "modeId" | "thinkingOptionId"> | undefined {
  const { cwd: _clientCwd, model, modeId, thinkingOptionId, ...unsupported } = overrides ?? {};
  const [unsupportedKey] = Object.keys(unsupported);
  if (unsupportedKey) throw new Error(`Unsupported Worker resume override: ${unsupportedKey}`);
  for (const [key, value] of Object.entries({ model, modeId, thinkingOptionId })) {
    if (value !== undefined && (!value.trim() || value !== value.trim() || value === "default")) {
      throw new Error(`Invalid Worker resume override: ${key}`);
    }
  }
  if (model === undefined && modeId === undefined && thinkingOptionId === undefined) {
    return undefined;
  }
  return {
    ...(model !== undefined && { model }),
    ...(modeId !== undefined && { modeId }),
    ...(thinkingOptionId !== undefined && { thinkingOptionId }),
  };
}

export function agentRefreshErrorCode(error: unknown): string {
  if (error instanceof WorkerRefreshNextStartError) return "agent_refresh_next_start";
  if (error instanceof WorkerRefreshScopeChangedError) return "agent_refresh_scope_changed";
  if (error instanceof WorkerRefreshRejectedError) return "agent_refresh_rejected";
  if (error instanceof SessionRequestError) return error.code;
  return error instanceof WorktreeRequestError ? error.code : "agent_refresh_failed";
}
