import { join } from "node:path";
import type { Logger } from "pino";
import type { MutableDaemonConfigPatch } from "@getpaseo/protocol/messages";
import { AgentStorage, type StoredAgentRecord } from "./agent/agent-storage.js";
import type { RuntimeCleanupCandidate } from "./agent/idle-runtime-cleanup/index.js";
import type { UpdateAgentResult } from "./agent/lifecycle-command.js";
import { ProviderOverrideSchema } from "./agent/provider-launch-config.js";
import { DaemonConfigStore } from "./daemon-config-store.js";
import { DirectorySyncService } from "./directory-sync/index.js";
import type { LogicalHostConfig } from "./logical-host-config.js";
import { loadPersistedConfig } from "./persisted-config.js";
import { applyRecordPatch } from "./record-patch.js";
import { resolveStoredAgentUpdatedAt } from "./persistence-hooks.js";
import { FileBackedProjectRegistry, FileBackedWorkspaceRegistry } from "./workspace-registry.js";
import { createWorkerHostRuntime, type WorkerHostRuntime } from "./worker-host-runtime.js";

const LogicalProviderSchema = ProviderOverrideSchema.omit({ command: true, env: true });

export class LogicalHost {
  readonly home: string;
  readonly configStore: DaemonConfigStore;
  readonly agents: AgentStorage;
  readonly projects: FileBackedProjectRegistry;
  readonly workspaces: FileBackedWorkspaceRegistry;
  readonly directorySync = new DirectorySyncService();
  private readonly agentListeners = new Set<(record: StoredAgentRecord) => void>();
  private workerRuntime?: WorkerHostRuntime;

  constructor(
    readonly identity: LogicalHostConfig,
    home: string,
    private readonly logger: Logger,
  ) {
    this.home = join(home, "logical-hosts", `host-${identity.scope}`);
    const persisted = loadPersistedConfig(this.home, logger);
    const providers = Object.fromEntries(
      Object.entries(persisted.agents?.providers ?? {}).map(([id, provider]) => [
        id,
        LogicalProviderSchema.parse(provider),
      ]),
    );
    this.configStore = new DaemonConfigStore(
      this.home,
      {
        relay: { enabled: false },
        mcp: { enabled: false, injectIntoAgents: false },
        usage: { enabled: false },
        browserTools: { enabled: false },
        metadataGeneration: { providers: [] },
        autoArchiveAfterMerge: false,
        enableTerminalAgentHooks: false,
        appendSystemPrompt: "",
        providers,
        agentProfiles: persisted.daemon?.agentProfiles ?? [],
      },
      logger,
      { startupPersisted: persisted, relayEnabledMutable: false },
    );
    this.agents = new AgentStorage(join(this.home, "agents"), logger);
    this.projects = new FileBackedProjectRegistry(
      join(this.home, "projects", "projects.json"),
      logger,
    );
    this.workspaces = new FileBackedWorkspaceRegistry(
      join(this.home, "projects", "workspaces.json"),
      logger,
    );
  }

  getWorkerRuntime(): WorkerHostRuntime | undefined {
    const { workerBridge, workerBridgeTargetFile } = this.identity;
    if (workerBridge) {
      this.workerRuntime ??= createWorkerHostRuntime(
        this,
        workerBridge,
        workerBridgeTargetFile,
        this.logger,
      );
    }
    return this.workerRuntime;
  }

  getRuntimeCleanupCandidates(): RuntimeCleanupCandidate[] {
    const runtime = this.workerRuntime;
    if (!runtime) return [];
    const candidates = runtime.agentManager.getRuntimeCleanupCandidates();
    for (const candidate of candidates) {
      Object.assign(candidate, {
        scope: this,
        isProtected: () => runtime.agentMessages.hasPending(candidate.agentId),
      });
    }
    return candidates;
  }

  async close(): Promise<void> {
    await this.workerRuntime?.close();
  }

  patchConfig(patch: MutableDaemonConfigPatch) {
    const { agentProfiles, providers, removeProviders, ...unsupported } = patch;
    if (Object.keys(unsupported).length > 0) {
      throw new Error(
        "Only agent profiles and provider settings are configurable on a logical Host",
      );
    }
    return this.configStore.patch({
      agentProfiles,
      removeProviders,
      providers:
        providers &&
        Object.fromEntries(
          Object.entries(providers).map(([id, provider]) => [
            id,
            LogicalProviderSchema.strict().parse(provider),
          ]),
        ),
    });
  }

  onAgentChange(listener: (record: StoredAgentRecord) => void): () => void {
    this.agentListeners.add(listener);
    return () => {
      this.agentListeners.delete(listener);
    };
  }

  async updateAgent(
    id: string,
    name?: string,
    labels?: Record<string, string>,
  ): Promise<UpdateAgentResult> {
    const title = name?.trim();
    const labelPatch = labels && Object.keys(labels).length > 0 ? labels : undefined;
    if (!title && !labelPatch) {
      return { accepted: false, error: "Nothing to update (provide name and/or labels)" };
    }
    const record = await this.agents.update(id, (current) => ({
      ...current,
      ...(title ? { title } : {}),
      ...(labelPatch ? { labels: applyRecordPatch(current.labels, labelPatch) } : {}),
      updatedAt: new Date(
        Math.max(Date.now(), (Date.parse(resolveStoredAgentUpdatedAt(current)) || 0) + 1),
      ).toISOString(),
    }));
    if (!record) return { accepted: false, error: "Agent not found" };
    for (const listener of this.agentListeners) listener(record);
    return { accepted: true, error: null };
  }
}
