import { createHash } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import type { AgentProfile } from "@getpaseo/protocol/agent-profile";
import type { Logger } from "pino";
import {
  AP_CONVERSATION_PROVIDER,
  type ApConversation,
  isApConversationUnavailable,
  type ApConversations,
} from "./ap-conversations.js";
import type { AgentSlashCommand } from "./agent/agent-sdk-types.js";
import type { StoredAgentRecord } from "./agent/agent-storage.js";
import type { LogicalHost } from "./logical-hosts.js";
import { requireWorkerWorkspacePath } from "./workspace-automation-gate.js";
import {
  createPersistedProjectRecord,
  createPersistedWorkspaceRecord,
} from "./workspace-registry.js";

const BACKGROUND_CWD = "/workspace";
const BACKGROUND_NAME = "AgentPlatform";
const RECONCILE_BACKOFF_INITIAL_MS = 750;
const RECONCILE_BACKOFF_MAX_MS = 10_000;

function reconcileBackoffMs(consecutiveFailures: number): number {
  return Math.min(
    RECONCILE_BACKOFF_INITIAL_MS * 2 ** Math.min(consecutiveFailures - 1, 4),
    RECONCILE_BACKOFF_MAX_MS,
  );
}

function conversationAgentId(conversationId: string) {
  const hash = createHash("sha256").update(`ap-custom:${conversationId}`).digest("hex");
  return `${hash.slice(0, 8)}-${hash.slice(8, 12)}-8${hash.slice(13, 16)}-a${hash.slice(17, 20)}-${hash.slice(20, 32)}`;
}

export class ApConversationDirectory {
  private listing?: Promise<void>;
  private dirty = false;
  private revision?: number;
  private reconciledRevision?: number;
  private mutations = Promise.resolve();
  private lastProfiles?: AgentProfile[];

  constructor(
    readonly api: ApConversations,
    private readonly host: LogicalHost,
    private readonly logger: Logger,
  ) {}

  async profiles(signal: AbortSignal): Promise<AgentProfile[]> {
    try {
      const definitions = await this.api.definitions(AbortSignal.any([this.host.signal, signal]));
      const profiles = definitions.map(({ definitionId, model, title }) => ({
        id: `${AP_CONVERSATION_PROVIDER}:${definitionId}`,
        name: title ?? definitionId,
        provider: AP_CONVERSATION_PROVIDER,
        model,
        options: { definitionId },
      }));
      this.lastProfiles = profiles;
      return profiles;
    } catch (err) {
      signal.throwIfAborted();
      this.host.signal.throwIfAborted();
      if (!this.lastProfiles || !isApConversationUnavailable(err)) throw err;
      this.logger.warn({ err }, "Could not refresh AP agent profiles; retaining last observation");
      return this.lastProfiles;
    }
  }

  async listCommands(definitionId: string, signal: AbortSignal): Promise<AgentSlashCommand[]> {
    const definitions = await this.api.definitions(
      AbortSignal.any([this.host.signal, signal]),
      definitionId,
    );
    const commands = definitions.find(
      (definition) => definition.definitionId === definitionId,
    )?.commands;
    return (commands ?? []).map(({ name, description = "", argumentHint = "", kind }) => ({
      name,
      description,
      argumentHint,
      kind,
    }));
  }

  reconcile(revision?: number) {
    if (
      revision !== undefined &&
      revision === this.revision &&
      (this.listing || (!this.dirty && revision === this.reconciledRevision))
    )
      return;
    this.revision = revision;
    this.dirty = true;
    if (this.listing || this.host.signal.aborted) return;
    const listing = (async () => {
      let consecutiveFailures = 0;
      while (this.dirty && !this.host.signal.aborted) {
        this.dirty = false;
        const requestedRevision = this.revision;
        try {
          const conversations = await this.api.list(this.host.signal);
          consecutiveFailures = 0;
          let registered = true;
          for (const conversation of conversations) {
            this.host.signal.throwIfAborted();
            await this.register(conversation).catch((err: unknown) => {
              registered = false;
              if (!this.host.signal.aborted)
                this.logger.warn(
                  { err, conversationId: conversation.conversationId },
                  "Could not register AP conversation",
                );
            });
          }
          if (registered) this.reconciledRevision = requestedRevision;
        } catch (error) {
          if (!isApConversationUnavailable(error)) throw error;
          this.dirty = true;
          consecutiveFailures++;
          await delay(reconcileBackoffMs(consecutiveFailures), undefined, {
            signal: this.host.signal,
            ref: false,
          });
        }
      }
    })();
    this.listing = this.host.track(listing);
    void listing
      .catch((err) => {
        if (!this.host.signal.aborted)
          this.logger.warn({ err }, "Could not reconcile AP conversations");
      })
      .finally(() => {
        this.listing = undefined;
        if (this.dirty) this.reconcile(this.revision);
      });
  }

  register(conversation: ApConversation): Promise<StoredAgentRecord> {
    const result = this.mutations.then(() => this.registerOne(conversation));
    this.mutations = result.then(
      () => undefined,
      () => undefined,
    );
    return this.host.track(result);
  }

  private async registerOne(conversation: ApConversation): Promise<StoredAgentRecord> {
    const { conversationId, definitionId, workspaceId } = conversation;
    const id = conversationAgentId(conversationId);
    const existing = await this.host.agents.get(id);
    this.host.signal.throwIfAborted();
    if (existing) {
      if (
        existing.provider !== AP_CONVERSATION_PROVIDER ||
        existing.persistence?.sessionId !== conversationId
      ) {
        throw new Error("AP conversation conflicts with an existing Host agent");
      }
      if (!existing.background) return existing;
      // Records created by the initial integration carried both visibility flags.
      const updated = await this.host.agents.update(id, (record) => {
        const { background: _background, ...visible } = record;
        return visible;
      });
      this.host.signal.throwIfAborted();
      if (!updated) throw new Error("AP conversation agent disappeared during registration");
      this.host.publishAgentRecord(updated);
      return updated;
    }
    const workspace = workspaceId
      ? await this.host.workspaces.get(workspaceId)
      : await this.backgroundWorkspace();
    if (!workspace) throw new Error("AP conversation workspace is missing");
    const cwd = requireWorkerWorkspacePath(workspace, "history");
    const now = new Date().toISOString();
    // The workspace hides these conversations from default discovery. The agents
    // remain visible as tabs when someone opens that workspace.
    const record: StoredAgentRecord = {
      id,
      provider: AP_CONVERSATION_PROVIDER,
      cwd,
      workspaceId: workspace.workspaceId,
      title: definitionId,
      config: { providerOptions: { definitionId } },
      persistence: { provider: AP_CONVERSATION_PROVIDER, sessionId: conversationId },
      createdAt: now,
      updatedAt: now,
      lastStatus: "idle",
      labels: {},
      metadata: {},
    };
    this.host.signal.throwIfAborted();
    await this.host.agents.upsert(record);
    this.host.signal.throwIfAborted();
    this.host.publishAgentRecord(record);
    return record;
  }

  private async backgroundWorkspace() {
    // Registries are already per logical Host. These reserved IDs remain stable across generations.
    const workspaceId = "wks_61702d637573746f";
    const projectId = "prj_61702d637573746f";
    const existing = await this.host.workspaces.get(workspaceId);
    if (existing) return existing;
    const now = new Date().toISOString();
    const project = await this.host.projects.get(projectId);
    this.host.signal.throwIfAborted();
    if (!project) {
      await this.host.projects.upsert(
        createPersistedProjectRecord({
          projectId,
          rootPath: BACKGROUND_CWD,
          kind: "non_git",
          displayName: BACKGROUND_NAME,
          createdAt: now,
          updatedAt: now,
        }),
      );
    }
    const workspace = createPersistedWorkspaceRecord({
      workspaceId,
      projectId,
      cwd: BACKGROUND_CWD,
      kind: "directory",
      displayName: BACKGROUND_NAME,
      background: true,
      createdAt: now,
      updatedAt: now,
    });
    this.host.signal.throwIfAborted();
    await this.host.workspaces.upsert(workspace);
    return workspace;
  }
}
