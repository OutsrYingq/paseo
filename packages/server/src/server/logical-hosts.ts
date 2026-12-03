import { join } from "node:path";
import type { Logger } from "pino";
import type { MutableDaemonConfigPatch } from "@getpaseo/protocol/messages";
import { AgentStorage, type StoredAgentRecord } from "./agent/agent-storage.js";
import type { RuntimeCleanupCandidate } from "./agent/idle-runtime-cleanup/index.js";
import type { UpdateAgentResult } from "./agent/lifecycle-command.js";
import { ProviderOverrideSchema } from "./agent/provider-launch-config.js";
import { DaemonConfigStore } from "./daemon-config-store.js";
import { DirectorySyncService } from "./directory-sync/index.js";
import type { LogicalHostConfig, WorkerBridgeTarget } from "./logical-host-config.js";
import { loadPersistedConfig } from "./persisted-config.js";
import {
  LiveWorkerLease,
  sameWorkerTarget,
  workerAdmission,
  type PaseoAdmissionClient,
  type PaseoLease,
} from "./paseo-admission.js";
import { applyRecordPatch } from "./record-patch.js";
import { resolveStoredAgentUpdatedAt } from "./persistence-hooks.js";
import { FileBackedProjectRegistry, FileBackedWorkspaceRegistry } from "./workspace-registry.js";
import { createWorkerHostRuntime, type WorkerHostRuntime } from "./worker-host-runtime.js";
import { WorkerWorkspaceOrganization } from "./worker-workspace-organization.js";

const LogicalProviderSchema = ProviderOverrideSchema.omit({ command: true, env: true });

export class LogicalHost {
  readonly home: string;
  readonly configStore: DaemonConfigStore;
  readonly agents: AgentStorage;
  readonly projects: FileBackedProjectRegistry;
  readonly workspaces: FileBackedWorkspaceRegistry;
  readonly directorySync = new DirectorySyncService();
  readonly workspaceOrganization?: WorkerWorkspaceOrganization;
  private readonly agentListeners = new Set<(record: StoredAgentRecord) => void>();
  private readonly workerRuntime?: WorkerHostRuntime;
  private readonly retiring = new AbortController();
  readonly signal = this.retiring.signal;
  private readonly operations = new Set<Promise<unknown>>();

  constructor(
    readonly identity: LogicalHostConfig,
    home: string,
    private readonly logger: Logger,
    private readonly worker?: {
      target: WorkerBridgeTarget;
      providers: PaseoLease["workerProviders"];
    },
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
      {
        startupPersisted: persisted,
        relayEnabledMutable: false,
        installedWorkerProviders: worker?.providers,
      },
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
    if (worker) {
      this.workerRuntime = createWorkerHostRuntime(
        this,
        worker.target,
        worker.providers,
        this.logger,
      );
      this.workspaceOrganization = new WorkerWorkspaceOrganization({
        projects: this.projects,
        workspaces: this.workspaces,
        agentStorage: this.agents,
        agentManager: this.workerRuntime.agentManager,
        sessionLogger: this.logger,
      });
    }
  }

  getWorkerRuntime(): WorkerHostRuntime | undefined {
    return this.workerRuntime;
  }

  stopAccepting(): void {
    this.retiring.abort();
  }

  track<T>(operation: Promise<T>): Promise<T> {
    this.operations.add(operation);
    const release = () => this.operations.delete(operation);
    void operation.then(release, release);
    return operation;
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
    // A response may have detached while its native or durable work was still settling.
    while (this.operations.size) await Promise.allSettled(this.operations);
    await this.agents.flush();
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
          Object.entries(providers).map(([id, provider]) => {
            if (this.worker && !this.worker.providers.some((installed) => installed === id)) {
              throw new Error(`Provider '${id}' is not installed on this Worker`);
            }
            return [id, LogicalProviderSchema.strict().parse(provider)];
          }),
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

interface WorkerGeneration {
  host: LogicalHost;
  admittedExpiry: number;
  target: Pick<PaseoLease, "workerId" | "serverId" | "target" | "workerProviders">;
  leases: Set<LiveWorkerLease>;
  closing?: Promise<void>;
}

export class CentralWorkerHosts {
  private readonly active = new Map<string, WorkerGeneration>();
  private readonly shutdown = new AbortController();

  constructor(
    private readonly client: PaseoAdmissionClient,
    private readonly home: string,
    private readonly logger: Logger,
  ) {}

  async admit(authority: string, password: string, disconnected: AbortSignal) {
    const signal = AbortSignal.any([this.shutdown.signal, disconnected]);
    const admission = await this.client.admit(authority, password, signal);
    const scope = admission.workerId;
    for (;;) {
      signal.throwIfAborted();
      if (admission.expiresAt <= Date.now()) throw new Error("Worker admission expired");
      const prior = this.active.get(scope);
      if (prior?.closing) {
        await prior.closing;
        continue;
      }
      if (prior && sameWorkerTarget(prior.target, admission)) {
        prior.admittedExpiry = Math.max(prior.admittedExpiry, admission.expiresAt);
        return this.attachLease(prior, admission);
      }
      if (prior) {
        if (admission.expiresAt <= prior.admittedExpiry) throw new Error("Stale Worker admission");
        this.retire(scope, prior);
        continue;
      }
      // Keep the scope tied to the AP Worker ID, never to its Pod or the supplied authority.
      const generation: WorkerGeneration = {
        admittedExpiry: admission.expiresAt,
        target: {
          workerId: scope,
          serverId: admission.serverId,
          target: admission.target,
          workerProviders: admission.workerProviders,
        },
        leases: new Set(),
        host: new LogicalHost(
          { scope, serverId: admission.serverId, hostname: authority },
          this.home,
          this.logger,
          { target: this.client.bridgeTarget(admission), providers: admission.workerProviders },
        ),
      };
      this.active.set(scope, generation);
      return this.attachLease(generation, admission);
    }
  }

  private attachLease(generation: WorkerGeneration, admission: PaseoLease) {
    const { host, leases } = generation;
    const lease = new LiveWorkerLease(this.client, admission, host, () => {
      leases.delete(lease);
      if (!leases.size) this.retire(host.identity.scope, generation);
    });
    leases.add(lease);
    return { host, lease, permissions: admission.permissions };
  }

  getRuntimeCleanupCandidates(): RuntimeCleanupCandidate[] {
    return [...this.active.values()].flatMap(({ host, closing }) =>
      closing ? [] : host.getRuntimeCleanupCandidates(),
    );
  }

  private retire(scope: string, generation: WorkerGeneration): void {
    if (generation.closing) return;
    generation.closing = workerAdmission.exit(async () => {
      // Publish the fence before aborting sockets or asking the old runtime to close.
      await Promise.resolve();
      await generation.host.close();
      if (this.active.get(scope) === generation) this.active.delete(scope);
    });
    generation.host.stopAccepting();
    for (const lease of generation.leases) lease.end();
    void generation.closing.catch(() => {
      this.logger.error({ scope }, "Could not retire Worker Host runtime");
    });
  }

  async close(): Promise<void> {
    this.shutdown.abort();
    const generations = [...this.active.values()];
    for (const generation of generations) this.retire(generation.host.identity.scope, generation);
    await Promise.allSettled(generations.map(({ closing }) => closing));
  }
}
