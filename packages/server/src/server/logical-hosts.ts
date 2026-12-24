import { setMaxListeners } from "node:events";
import { mkdirSync } from "node:fs";
import { readdir, rm } from "node:fs/promises";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import type { Logger } from "pino";
import type { MutableDaemonConfigPatch } from "@getpaseo/protocol/messages";
import { ProviderPaseoToolsPolicySchema } from "@getpaseo/protocol/provider-config";
import {
  createApTerminalManager,
  type ApTerminalManager,
} from "../terminal/ap-terminal-manager.js";
import {
  agentMessageQueueSchema,
  createSqliteAgentMessageQueueStore,
  type AgentMessageQueueStore,
} from "./agent/agent-messages/index.js";
import { AgentStorage, type StoredAgentRecord } from "./agent/agent-storage.js";
import type { RuntimeCleanupCandidate } from "./agent/idle-runtime-cleanup/index.js";
import type { UpdateAgentResult } from "./agent/lifecycle-command.js";
import { ProviderOverrideSchema } from "./agent/provider-launch-config.js";
import {
  createWorkerUploadSlotLimiter,
  MAX_WORKER_IN_FLIGHT_UPLOADS,
} from "./agent/providers/worker-inline-images.js";
import {
  createStoredAgentTimeline,
  timelineSchema,
  type AgentTimeline,
} from "./agent/timeline/index.js";
import { AP_CONVERSATION_PROVIDER, type ApConversationTransport } from "./ap-conversations.js";
import { DaemonConfigStore } from "./daemon-config-store.js";
import { openDaemonDatabase, type DaemonDatabase } from "./database/index.js";
import { WorkerDiffSubscriptions } from "./diff/worker-subscriptions.js";
import { DirectorySyncService } from "./directory-sync/index.js";
import type { LogicalHostConfig, WorkerBridgeTarget } from "./logical-host-config.js";
import type { ModelUsageRegistry } from "./model-usage/registry.js";
import {
  comparePaseoObservations,
  sameWorkerTarget,
  workerAdmission,
  type PaseoAdmission,
  type PaseoAdmissionClient,
  type PaseoObservationVersion,
  type PaseoWorkerSnapshot,
} from "./paseo-admission.js";
import { loadPersistedConfig } from "./persisted-config.js";
import { resolveStoredAgentUpdatedAt } from "./persistence-hooks.js";
import { applyRecordPatch } from "./record-patch.js";
import { bindWorkerBridgeTarget } from "./worker-bridge-tls.js";
import { createWorkerHostRuntime, type WorkerHostRuntime } from "./worker-host-runtime.js";
import { WorkerWorkspaceOrganization } from "./worker-workspace-organization.js";
import { FileBackedProjectRegistry, FileBackedWorkspaceRegistry } from "./workspace-registry.js";
import { WorkerWorkspaceGit } from "./workspace-worker-git.js";

const LogicalProviderSchema = ProviderOverrideSchema.omit({ command: true, env: true });
const StrictLogicalProviderSchema = LogicalProviderSchema.extend({
  paseoTools: ProviderPaseoToolsPolicySchema.strict().optional(),
}).strict();

export class LogicalHost {
  readonly home: string;
  readonly database: DaemonDatabase;
  readonly timeline: AgentTimeline;
  readonly agentMessageQueueStore: AgentMessageQueueStore;
  readonly configStore: DaemonConfigStore;
  readonly agents: AgentStorage;
  readonly projects: FileBackedProjectRegistry;
  readonly workspaces: FileBackedWorkspaceRegistry;
  readonly directorySync = new DirectorySyncService();
  readonly workspaceOrganization?: WorkerWorkspaceOrganization;
  readonly workspaceGit?: WorkerWorkspaceGit;
  readonly workspaceDiffs?: WorkerDiffSubscriptions;
  readonly terminals?: ApTerminalManager;
  terminalAvailable = false;
  skillsAvailable = false;
  private readonly agentListeners = new Set<(record: StoredAgentRecord) => void>();
  private readonly workerRuntime?: WorkerHostRuntime;
  private readonly retiring = new AbortController();
  readonly signal = this.retiring.signal;
  private readonly operations = new Set<Promise<unknown>>();
  private readonly sendAdmissions = new Map<string, Promise<unknown>>();
  private codexActivityOperation: Promise<unknown> = Promise.resolve();
  private hasCodexActivitySelection: boolean;
  private sessionCount = 0;
  private readonly acquireUploadSlot = createWorkerUploadSlotLimiter(MAX_WORKER_IN_FLIGHT_UPLOADS);

  private idleTimer?: NodeJS.Timeout;

  constructor(
    readonly identity: LogicalHostConfig,
    home: string,
    private readonly logger: Logger,
    private readonly worker?: {
      target: WorkerBridgeTarget;
      providers: PaseoAdmission["workerProviders"];
      terminalUrl?: string;
      workerSkillsVersion?: PaseoAdmission["workerSkillsVersion"];
      conversations?: ApConversationTransport;
      conversationsAvailable?: boolean;
      modelUsage?: ModelUsageRegistry;
    },
    private readonly onIdle?: () => void,
  ) {
    this.home = join(home, "logical-hosts", `host-${identity.scope}`);
    mkdirSync(this.home, { recursive: true });
    this.database = openDaemonDatabase({
      path: join(this.home, "paseo.db"),
      modules: [timelineSchema, agentMessageQueueSchema],
      logger: logger.child({ module: "database" }),
    });
    try {
      this.timeline = createStoredAgentTimeline(this.database);
      this.agentMessageQueueStore = createSqliteAgentMessageQueueStore(this.database);
      const persisted = loadPersistedConfig(this.home, logger);
      const daemon = persisted.daemon ?? {};
      this.hasCodexActivitySelection = daemon.enableTerminalAgentHooks !== undefined;
      const providers = Object.fromEntries(
        Object.entries(persisted.agents?.providers ?? {}).map(([id, provider]) => [
          id,
          LogicalProviderSchema.parse(provider),
        ]),
      );
      const tools = worker
        ? {
            enabled: daemon.tools?.enabled ?? daemon.mcp?.injectIntoAgents ?? true,
            groups: {
              orchestration: daemon.tools?.groups?.orchestration ?? true,
              schedules: false,
              changeRequests: false,
              browser: daemon.tools?.groups?.browser ?? daemon.browserTools?.enabled ?? false,
            },
          }
        : {
            enabled: false,
            groups: {
              orchestration: false,
              schedules: false,
              changeRequests: false,
              browser: false,
            },
          };
      this.configStore = new DaemonConfigStore(
        this.home,
        {
          relay: { enabled: false },
          tools,
          mcp: {
            enabled: false,
            injectIntoAgents: tools.enabled,
          },
          usage: { enabled: false },
          browserTools: { enabled: tools.groups.browser },
          metadataGeneration: { providers: [] },
          autoArchiveAfterMerge: false,
          enableTerminalAgentHooks:
            worker?.providers.includes("codex") === true &&
            daemon.enableTerminalAgentHooks === true,
          terminalProfiles: daemon.terminalProfiles,
          appendSystemPrompt: worker ? (daemon.appendSystemPrompt ?? "") : "",
          providers,
          agentProfiles: daemon.agentProfiles ?? [],
          skills: persisted.agents?.skills,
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
        setMaxListeners(0, this.signal);
        this.terminalAvailable = worker.terminalUrl !== undefined;
        this.skillsAvailable = worker.workerSkillsVersion === "1";
        const target = bindWorkerBridgeTarget(worker.target, this.signal);
        this.terminals = createApTerminalManager({
          url: `https://${worker.target.tlsServerName}:4602/v1/terminal`,
          workerId: identity.scope,
          target,
          signal: this.signal,
          codexActivitySelection: async () => {
            await this.codexActivityOperation;
            return this.configStore.get().enableTerminalAgentHooks;
          },
        });
        this.workerRuntime = createWorkerHostRuntime(
          this,
          target,
          worker.providers,
          this.logger,
          worker.conversations,
          worker.conversationsAvailable,
          worker.modelUsage,
        );
        this.workspaceGit = new WorkerWorkspaceGit(this);
        this.workspaceDiffs = new WorkerDiffSubscriptions(
          this,
          this.workspaceGit,
          this.logger.child({ module: "worker-diff" }),
        );
        this.workspaceOrganization = new WorkerWorkspaceOrganization({
          projects: this.projects,
          workspaces: this.workspaces,
          agentStorage: this.agents,
          agentManager: this.workerRuntime.agentManager,
          sessionLogger: this.logger,
        });
        this.restoreCodexActivity();
      }
    } catch (error) {
      this.database.close();
      throw error;
    }
  }

  getWorkerRuntime(): WorkerHostRuntime | undefined {
    return this.workerRuntime;
  }

  get workerProviders(): readonly PaseoAdmission["workerProviders"][number][] {
    return this.worker?.providers ?? [];
  }

  get uploadedImagesSupported(): boolean {
    return (
      this.workerRuntime !== undefined &&
      (this.worker?.providers.includes("codex") === true ||
        this.worker?.providers.includes("omp") === true)
    );
  }

  get providerSwitchingSupported(): boolean {
    return (
      this.workerRuntime !== undefined &&
      this.workerProviders.includes("codex") &&
      this.workerProviders.includes("omp")
    );
  }

  tryAcquireUploadSlot(): (() => void) | null {
    return this.acquireUploadSlot();
  }

  async start(): Promise<void> {
    await this.workerRuntime?.start();
  }

  stopAccepting(reason?: string): void {
    clearTimeout(this.idleTimer);
    this.retiring.abort(reason);
  }

  abandonNativeProcesses(): void {
    workerAdmission.exit(() => this.workerRuntime?.abandonNativeProcesses());
  }

  retainSession(): () => void {
    clearTimeout(this.idleTimer);
    this.sessionCount++;
    return () => {
      this.sessionCount--;
      this.checkIdle();
    };
  }

  track<T>(operation: Promise<T>): Promise<T> {
    this.operations.add(operation);
    const release = () => {
      this.operations.delete(operation);
      this.checkIdle();
    };
    void operation.then(release, release);
    return operation;
  }

  admitSend<T>(agentId: string, admit: () => Promise<T>): Promise<T> {
    const previous = this.sendAdmissions.get(agentId);
    const operation = (previous ? previous.catch(() => undefined) : Promise.resolve()).then(admit);
    this.sendAdmissions.set(agentId, operation);
    const release = () => {
      if (this.sendAdmissions.get(agentId) === operation) this.sendAdmissions.delete(agentId);
    };
    void operation.then(release, release);
    return this.track(operation);
  }

  private checkIdle(): void {
    if (this.sessionCount || this.operations.size || this.signal.aborted) return;
    if (!this.terminals?.listDirectories().length) {
      this.onIdle?.();
      return;
    }
    clearTimeout(this.idleTimer);
    this.idleTimer = setTimeout(() => this.onIdle?.(), 10 * 60_000);
    this.idleTimer.unref();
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
    this.stopAccepting("LogicalHost closing");
    await this.workspaceDiffs?.close();
    await this.terminals?.closeTerminals().catch((err: unknown) => {
      this.logger.warn({ err }, "Could not close retired Worker terminals");
    });
    await this.workerRuntime?.close();
    // A response may have detached while its native or durable work was still settling.
    while (this.operations.size) await Promise.allSettled(this.operations);
    await this.agents.flush();
    try {
      await this.timeline.close();
    } finally {
      this.database.close();
    }
  }

  private serializeCodexActivity<T>(run: () => Promise<T>): Promise<T> {
    const operation = this.codexActivityOperation.then(() => {
      this.signal.throwIfAborted();
      return run();
    });
    this.codexActivityOperation = operation.then(
      () => undefined,
      () => undefined,
    );
    return this.track(operation);
  }

  restoreCodexActivity(): void {
    const terminals = this.terminals;
    if (
      !this.hasCodexActivitySelection ||
      !this.terminalAvailable ||
      !terminals ||
      !this.worker?.providers.includes("codex")
    )
      return;
    void this.serializeCodexActivity(() =>
      terminals.applyCodexActivity(this.configStore.get().enableTerminalAgentHooks),
    ).catch(() => {
      if (!this.signal.aborted) this.logger.warn("Could not restore isolated Codex terminal hooks");
    });
  }

  patchConfig(patch: MutableDaemonConfigPatch) {
    const {
      agentProfiles,
      providers,
      removeProviders,
      tools,
      mcp,
      browserTools,
      appendSystemPrompt,
      terminalProfiles,
      enableTerminalAgentHooks,
      ...unsupported
    } = patch;
    const hasUnsupportedTools =
      tools !== undefined &&
      (Object.keys(tools).some((key) => key !== "enabled" && key !== "groups") ||
        (tools.groups !== undefined &&
          (tools.groups.schedules === true ||
            tools.groups.changeRequests === true ||
            Object.keys(tools.groups).some(
              (key) =>
                key !== "orchestration" &&
                key !== "browser" &&
                key !== "schedules" &&
                key !== "changeRequests",
            ))));
    if (
      Object.keys(unsupported).length > 0 ||
      hasUnsupportedTools ||
      (!this.worker &&
        (tools !== undefined ||
          mcp !== undefined ||
          browserTools !== undefined ||
          appendSystemPrompt !== undefined)) ||
      (terminalProfiles !== undefined && !this.terminalAvailable) ||
      (mcp && Object.keys(mcp).some((key) => key !== "injectIntoAgents")) ||
      (browserTools && Object.keys(browserTools).some((key) => key !== "enabled"))
    ) {
      throw new Error("Unsupported daemon configuration for this logical Host");
    }
    const supportedPatch: MutableDaemonConfigPatch = {
      agentProfiles: agentProfiles?.filter(
        (profile) => profile.provider !== AP_CONVERSATION_PROVIDER,
      ),
      removeProviders,
      tools,
      mcp,
      browserTools,
      appendSystemPrompt,
      terminalProfiles,
      providers:
        providers &&
        Object.fromEntries(
          Object.entries(providers).map(([id, provider]) => {
            if (this.worker && !this.worker.providers.some((installed) => installed === id)) {
              throw new Error(`Provider '${id}' is not installed on this Worker`);
            }
            return [id, StrictLogicalProviderSchema.parse(provider)];
          }),
        ),
    };
    if (enableTerminalAgentHooks === undefined) return this.configStore.patch(supportedPatch);
    const terminals = this.terminals;
    if (
      !terminals ||
      !this.worker?.providers.includes("codex") ||
      (enableTerminalAgentHooks && !this.terminalAvailable)
    ) {
      throw new Error("Isolated Codex terminal activity is unavailable on this logical Host");
    }
    return this.serializeCodexActivity(async () => {
      if (!enableTerminalAgentHooks) {
        // Persist the disabled selection before remote removal can fail.
        terminals.suspendCodexActivity();
        const updated = await this.configStore.patch({
          ...supportedPatch,
          enableTerminalAgentHooks,
        });
        this.hasCodexActivitySelection = true;
        if (this.terminalAvailable) await terminals.applyCodexActivity(false);
        return updated;
      }
      const previouslyEnabled = this.configStore.get().enableTerminalAgentHooks;
      await terminals.applyCodexActivity(true);
      try {
        this.signal.throwIfAborted();
        const updated = await this.configStore.patch({
          ...supportedPatch,
          enableTerminalAgentHooks,
        });
        this.hasCodexActivitySelection = true;
        return updated;
      } catch (error) {
        if (!previouslyEnabled) {
          await terminals.applyCodexActivity(false).catch(() => undefined);
        }
        throw error;
      }
    });
  }

  onAgentChange(listener: (record: StoredAgentRecord) => void): () => void {
    this.agentListeners.add(listener);
    return () => {
      this.agentListeners.delete(listener);
    };
  }

  publishAgentRecord(record: StoredAgentRecord): void {
    for (const listener of this.agentListeners) listener(record);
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
    this.publishAgentRecord(record);
    return { accepted: true, error: null };
  }
}

interface WorkerGeneration {
  host: LogicalHost;
  version: PaseoObservationVersion;
  revision: number;
  target: Pick<PaseoAdmission, "workerId" | "serverId" | "target" | "workerProviders">;
  closing?: Promise<void>;
}

export class CentralWorkerHosts {
  private readonly active = new Map<string, WorkerGeneration>();
  private readonly shutdown = new AbortController();
  private snapshot?: PaseoWorkerSnapshot;
  private observedEpoch = 0;
  private readonly latestAdmissions = new Map<string, PaseoObservationVersion>();
  // A confirmed deletion fences in-flight admissions until a complete snapshot
  // at least as new can enforce the same absence.
  private readonly purged = new Map<
    string,
    { version: PaseoObservationVersion; cleaned: boolean }
  >();
  private readonly purging = new Map<string, Promise<void>>();
  private purgeDiscovery?: Promise<void>;
  private retryPurgeOnHeartbeat = false;

  constructor(
    private readonly client: Pick<
      PaseoAdmissionClient,
      "admit" | "bridgeTarget" | "purgedWorkers" | "watchWorkerStates" | "requestAgentConversations"
    > &
      Partial<Pick<PaseoAdmissionClient, "close">>,
    private readonly home: string,
    private readonly logger: Logger,
    private readonly modelUsage?: ModelUsageRegistry,
  ) {
    this.stateWatch = this.watchWorkerStates();
  }

  private readonly stateWatch: Promise<void>;

  private async watchWorkerStates(): Promise<void> {
    const signal = this.shutdown.signal;
    let backoff = 1_000;
    while (!signal.aborted) {
      try {
        let reconnected = true;
        for await (const snapshot of this.client.watchWorkerStates(signal)) {
          signal.throwIfAborted();
          if (snapshot) {
            this.applyWorkerSnapshot(snapshot, reconnected);
            reconnected = false;
          } else if (this.retryPurgeOnHeartbeat) this.schedulePurgeDiscovery();
          backoff = 1_000;
        }
      } catch (err) {
        if (!signal.aborted) this.logger.debug({ err }, "Worker state stream interrupted");
      }
      if (signal.aborted) return;
      await delay(backoff, undefined, { signal, ref: false }).catch(() => {});
      backoff = Math.min(backoff * 2, 30_000);
    }
  }

  private applyWorkerSnapshot(snapshot: PaseoWorkerSnapshot, reconnected: boolean): void {
    const { version, workers } = snapshot;
    if (
      version.epoch < this.observedEpoch ||
      (this.snapshot && comparePaseoObservations(version, this.snapshot.version) <= 0)
    ) {
      return;
    }
    this.observedEpoch = version.epoch;
    this.snapshot = snapshot;
    for (const [id, fence] of this.purged) {
      if (
        fence.cleaned &&
        comparePaseoObservations(version, fence.version) >= 0 &&
        !Object.hasOwn(workers, id)
      ) {
        this.purged.delete(id);
      }
    }
    for (const [id, generation] of this.active) {
      if (comparePaseoObservations(version, generation.version) <= 0) continue;
      const state = workers[id];
      if (!state) {
        this.retire(id, generation, "Worker is no longer present.");
      } else if (state.state === "released") {
        this.retire(id, generation, "Worker is released. Wake it in AgentPlatform.");
      } else {
        const replaced = "podUid" in state && state.podUid !== generation.target.target.podUid;
        if (state.revision !== generation.revision || replaced) {
          this.retire(id, generation, "Worker connection changed. Reconnecting.");
          if (replaced) generation.host.abandonNativeProcesses();
        } else {
          this.invalidateConversationList(generation, state, reconnected);
        }
      }
    }
    this.schedulePurgeDiscovery();
  }

  private invalidateConversationList(
    generation: WorkerGeneration,
    state: PaseoWorkerSnapshot["workers"][string],
    reconnected: boolean,
  ): void {
    if (
      state.state === "connected" &&
      (reconnected || state.agentConversationsRevision !== undefined)
    )
      generation.host
        .getWorkerRuntime()
        ?.conversationDirectory?.reconcile(
          reconnected ? undefined : state.agentConversationsRevision,
        );
  }

  private schedulePurgeDiscovery(): void {
    if (!this.purgeDiscovery) {
      this.retryPurgeOnHeartbeat = false;
      this.purgeDiscovery = this.discoverPurgedWorkers()
        .catch((err: unknown) => {
          this.retryPurgeOnHeartbeat = true;
          if (!this.shutdown.signal.aborted)
            this.logger.warn({ err }, "Could not discover purged Workers");
        })
        .finally(() => {
          this.purgeDiscovery = undefined;
        });
    }
  }

  private async discoverPurgedWorkers(): Promise<void> {
    const signal = this.shutdown.signal;
    const directory = join(this.home, "logical-hosts");
    let inspected: PaseoWorkerSnapshot | undefined;
    while (this.snapshot && this.snapshot !== inspected && !signal.aborted) {
      const entries = await readdir(directory, { withFileTypes: true }).catch(
        (err: NodeJS.ErrnoException) => {
          if (err.code === "ENOENT") return [];
          throw err;
        },
      );
      inspected = this.snapshot;
      const known = new Set<string>(this.latestAdmissions.keys());
      for (const id of this.active.keys()) known.add(id);
      for (const entry of entries) {
        if (entry.isDirectory() && /^host-ctr-[a-f0-9]{12}$/.test(entry.name)) {
          known.add(entry.name.slice("host-".length));
        }
      }
      const snapshotAtDiscovery = inspected;
      const missing = [...known].filter(
        (id) => !Object.hasOwn(snapshotAtDiscovery.workers, id) && !this.purging.has(id),
      );
      for (let i = 0; i < missing.length; i += 1024) {
        const result = await this.client.purgedWorkers(new Set(missing.slice(i, i + 1024)), signal);
        signal.throwIfAborted();
        if (result.version.epoch < this.observedEpoch) continue;
        this.observedEpoch = result.version.epoch;
        for (const id of result.workerIds) {
          const admission = this.latestAdmissions.get(id);
          const snapshot = this.snapshot;
          if (
            (admission && comparePaseoObservations(result.version, admission) <= 0) ||
            (snapshot &&
              Object.hasOwn(snapshot.workers, id) &&
              comparePaseoObservations(result.version, snapshot.version) <= 0)
          ) {
            continue;
          }
          this.purge(id, directory, result.version);
        }
      }
    }
  }

  private purge(id: string, directory: string, version: PaseoObservationVersion): void {
    if (this.purging.has(id)) return;
    const fence = { version, cleaned: false };
    this.purged.set(id, fence);
    const clean = async () => {
      const generation = this.active.get(id);
      if (generation) await this.retire(id, generation, "Worker was permanently deleted.");
      await rm(join(directory, `host-${id}`), { recursive: true, force: true });
      this.latestAdmissions.delete(id);
      fence.cleaned = true;
      const snapshot = this.snapshot;
      if (
        snapshot &&
        comparePaseoObservations(snapshot.version, fence.version) >= 0 &&
        !Object.hasOwn(snapshot.workers, id)
      ) {
        this.purged.delete(id);
      }
    };
    const task = clean()
      .catch((err: unknown) => {
        this.retryPurgeOnHeartbeat = true;
        this.logger.error({ id, err }, "Could not purge Worker Host");
      })
      .finally(() => {
        this.purging.delete(id);
      });
    this.purging.set(id, task);
  }

  private assertCurrentAdmission(admission: PaseoAdmission): void {
    const { workerId, version, revision, target } = admission;
    const latest = this.latestAdmissions.get(workerId);
    if (this.purged.has(workerId) || version.epoch < this.observedEpoch) {
      throw new Error("Stale Worker admission");
    }
    if (latest && comparePaseoObservations(version, latest) < 0) {
      const active = this.active.get(workerId);
      if (
        !active ||
        active.closing ||
        active.revision !== revision ||
        !sameWorkerTarget(active.target, admission)
      ) {
        throw new Error("Stale Worker admission");
      }
    }
    const snapshot = this.snapshot;
    if (!snapshot || comparePaseoObservations(version, snapshot.version) > 0) return;
    const state = snapshot.workers[workerId];
    if (
      !state ||
      state.revision !== revision ||
      state.state === "released" ||
      state.state === "unknown" ||
      ("podUid" in state && state.podUid !== target.podUid)
    ) {
      throw new Error("Stale Worker admission");
    }
  }

  async admit(authority: string, password: string, disconnected: AbortSignal) {
    const signal = AbortSignal.any([this.shutdown.signal, disconnected]);
    const admission = await this.client.admit(authority, password, signal);
    const scope = admission.workerId;
    signal.throwIfAborted();
    this.assertCurrentAdmission(admission);
    this.observedEpoch = admission.version.epoch;
    const latest = this.latestAdmissions.get(scope);
    if (!latest || comparePaseoObservations(admission.version, latest) > 0) {
      this.latestAdmissions.set(scope, admission.version);
    }
    for (;;) {
      signal.throwIfAborted();
      this.assertCurrentAdmission(admission);
      const prior = this.active.get(scope);
      if (prior) {
        const sameTarget =
          prior.revision === admission.revision && sameWorkerTarget(prior.target, admission);
        if (!sameTarget || prior.closing) {
          const closing = this.retire(scope, prior);
          if (prior.target.target.podUid !== admission.target.podUid) {
            prior.host.abandonNativeProcesses();
          }
          await closing;
          continue;
        }
        if (comparePaseoObservations(admission.version, prior.version) >= 0) {
          prior.version = admission.version;
          if (!prior.host.terminalAvailable && admission.terminalUrl !== undefined) {
            prior.host.terminalAvailable = true;
            prior.host.restoreCodexActivity();
          }
          prior.host.skillsAvailable = admission.workerSkillsVersion === "1";
          prior.host
            .getWorkerRuntime()
            ?.setConversationsAvailable(admission.agentConversationsVersion === "1");
        }
        const release = prior.host.retainSession();
        try {
          await prior.host.start();
          signal.throwIfAborted();
          this.assertCurrentAdmission(admission);
        } catch (error) {
          release();
          throw error;
        }
        prior.host.getWorkerRuntime()?.conversationDirectory?.reconcile();
        return {
          host: prior.host,
          permissions: admission.permissions,
          release,
        };
      }
      // Keep the scope tied to the AP Worker ID, never to its Pod or the supplied authority.
      const generation: WorkerGeneration = {
        version: admission.version,
        revision: admission.revision,
        target: {
          workerId: scope,
          serverId: admission.serverId,
          target: admission.target,
          workerProviders: admission.workerProviders,
        },
        host: new LogicalHost(
          { scope, serverId: admission.serverId, hostname: authority },
          this.home,
          this.logger,
          {
            target: this.client.bridgeTarget(admission),
            providers: admission.workerProviders,
            modelUsage: this.modelUsage,
            terminalUrl: admission.terminalUrl,
            workerSkillsVersion: admission.workerSkillsVersion,
            conversations: admission.workerProviders.includes("omp")
              ? (suffix, operationSignal, payload) =>
                  this.client.requestAgentConversations(admission, suffix, operationSignal, payload)
              : undefined,
            conversationsAvailable: admission.agentConversationsVersion === "1",
          },
          () => this.retire(scope, generation),
        ),
      };
      this.active.set(scope, generation);
      const release = generation.host.retainSession();
      try {
        await generation.host.start();
        signal.throwIfAborted();
        this.assertCurrentAdmission(admission);
      } catch (error) {
        release();
        throw error;
      }
      generation.host.getWorkerRuntime()?.conversationDirectory?.reconcile();
      return {
        host: generation.host,
        permissions: admission.permissions,
        release,
      };
    }
  }

  getRuntimeCleanupCandidates(): RuntimeCleanupCandidate[] {
    return [...this.active.values()].flatMap(({ host, closing }) =>
      closing ? [] : host.getRuntimeCleanupCandidates(),
    );
  }

  private retire(scope: string, generation: WorkerGeneration, reason?: string): Promise<void> {
    if (generation.closing) return generation.closing;
    generation.closing = workerAdmission.exit(async () => {
      // Publish the fence before aborting sockets or asking the old runtime to close.
      await Promise.resolve();
      await generation.host.close();
      if (this.active.get(scope) === generation) this.active.delete(scope);
    });
    generation.host.stopAccepting(reason);
    void generation.closing.catch(() => {
      this.logger.error({ scope }, "Could not retire Worker Host runtime");
    });
    return generation.closing;
  }

  async close(): Promise<void> {
    this.shutdown.abort();
    this.client.close?.();
    await Promise.allSettled(
      [...this.active.values()].map((generation) =>
        this.retire(generation.host.identity.scope, generation),
      ),
    );
    await this.stateWatch;
    await this.purgeDiscovery;
    await Promise.all(this.purging.values());
  }
}
