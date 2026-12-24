import { readFile, rm } from "node:fs/promises";
import { join } from "node:path";
import type { Logger } from "pino";
import { writeJsonFileAtomic } from "./atomic-file.js";
import { loadAgentHistory } from "./agent/agent-loading.js";
import { AgentManager } from "./agent/agent-manager.js";
import { createManagedAgentMessageDelivery } from "./agent/agent-messages/agent-delivery.js";
import { workerMessageHeld } from "./agent/agent-messages/delivery.js";
import type { AgentClient } from "./agent/agent-sdk-types.js";
import { ApConversationProvider } from "./agent/ap-conversation-provider.js";
import { attachMutableProviderConfigOwner } from "./agent/mutable-provider-config-owner.js";
import { resolvePaseoToolPolicy } from "./agent/paseo-tool-policy.js";
import type { ProviderDefinition } from "./agent/provider-registry.js";
import { ProviderSnapshotManager } from "./agent/provider-snapshot-manager.js";
import { CodexAppServerAgentClient } from "./agent/providers/codex-app-server-agent.js";
import { OmpAgentClient } from "./agent/providers/omp/agent.js";
import { WORKER_IMAGE_PREPROCESS_LIMITS } from "./agent/providers/worker-inline-images.js";
import { createWorkerPaseoToolCatalog } from "./agent/tools/worker-paseo-tools.js";
import { ApConversationDirectory } from "./ap-conversation-directory.js";
import {
  AP_CONVERSATION_PROVIDER,
  ApConversationError,
  ApConversations,
  type ApConversationTransport,
} from "./ap-conversations.js";
import { WorkerBrowserGrants } from "./browser-tools/worker-grants.js";
import { CreationService } from "./creation/index.js";
import type { WorkerBridgeTarget } from "./logical-host-config.js";
import type { LogicalHost } from "./logical-hosts.js";
import { MessageReceipts } from "./message-receipts/index.js";
import type { ModelUsageRegistry } from "./model-usage/registry.js";
import { WorkerAuthority, workerAdmission, type PaseoAdmission } from "./paseo-admission.js";
import { attachAgentStoragePersistence } from "./persistence-hooks.js";
import { resolveDaemonToolsFromMutableConfig } from "./tools-config.js";
import { WorkerBridgeProcess, type WorkerLaunch } from "./worker-bridge-process.js";
import { requireWorkerWorkspacePath } from "./workspace-automation-gate.js";

export type WorkerHostRuntime = ReturnType<typeof createWorkerHostRuntime>;

export function createWorkerHostRuntime(
  host: LogicalHost,
  target: WorkerBridgeTarget,
  installedProviders: PaseoAdmission["workerProviders"],
  logger: Logger,
  conversationTransport?: ApConversationTransport,
  conversationsAvailable = false,
  modelUsage?: ModelUsageRegistry,
) {
  const processes = new Set<WorkerBridgeProcess>();
  const browserGrants = new WorkerBrowserGrants(host);
  const conversations =
    conversationTransport &&
    new ApConversations((suffix, signal, payload) => {
      if (!conversationsAvailable) throw new ApConversationError(404);
      return conversationTransport(suffix, signal, payload);
    });
  const conversationProvider =
    conversations && new ApConversationProvider(conversations, host.signal, logger);
  const conversationDirectory =
    conversations && new ApConversationDirectory(conversations, host, logger);
  const requireAuthority = () => {
    host.signal.throwIfAborted();
    const authority = workerAdmission.getStore();
    if (authority?.host !== host) throw new Error("Worker operation requires a current admission");
    authority.assertAllowed();
    return authority;
  };
  // Scoped strictly to this admitted Host generation (aborts on host.signal) for background
  // delivery of messages restored from SQLite where no live client socket context exists.
  const defaultWorkerAuthority = new WorkerAuthority(host, [
    "daemon.read",
    "workspace.read",
    "workspace.write",
  ]);
  const launch = (input: WorkerLaunch) => {
    const process = new WorkerBridgeProcess(target, input, requireAuthority());
    processes.add(process);
    void process.closed.then(() => processes.delete(process));
    return process;
  };
  const extraProviderDefinitions: Record<string, ProviderDefinition> = {};
  const extraClients: Record<string, AgentClient> = {
    ...(installedProviders.includes("codex") && {
      codex: new CodexAppServerAgentClient(logger, undefined, {
        workerBridge: { launch, startupKey: `worker:${host.home}`, podUid: target.podUid },
        observeModelUsage: modelUsage?.observer(host.identity.scope, "codex"),
      }),
    }),
    ...(installedProviders.includes("omp") && {
      omp: new OmpAgentClient({
        logger,
        launchWorker: launch,
        workerPodUid: target.podUid,
        observeModelUsage: modelUsage?.observer(host.identity.scope, "omp"),
      }),
    }),
  };
  const registerConversationProvider = () => {
    if (conversationProvider && conversationsAvailable) {
      extraProviderDefinitions[AP_CONVERSATION_PROVIDER] = conversationProvider.definition();
      extraClients[AP_CONVERSATION_PROVIDER] = conversationProvider;
    }
  };
  registerConversationProvider();
  const providerSnapshotManager = new ProviderSnapshotManager({
    logger,
    workerProvidersOnly: true,
    catalogCachePath: join(host.home, "provider-catalog-cache.json"),
    providerOverrides: host.configStore.get().providers,
    extraProviderDefinitions,
    extraClients,
  });
  const agentManager = new AgentManager({
    ...providerSnapshotManager.getAgentManagerProviderState(),
    registry: host.agents,
    timeline: host.timeline,
    paseoToolsEnabled: resolveDaemonToolsFromMutableConfig(host.configStore.get()).enabled,
    resolvePaseoToolPolicy: (provider) =>
      resolvePaseoToolPolicy(provider, host.configStore.get().providers),
    appendSystemPrompt: host.configStore.get().appendSystemPrompt,
    resolveWorkerWorkspaceCwd: async (workspaceId, purpose) =>
      requireWorkerWorkspacePath(
        workspaceId ? await host.workspaces.get(workspaceId) : null,
        purpose,
      ),
    logger,
  });
  const receipts = join(host.home, "agent-requests");
  const messageReceipts = new MessageReceipts(receipts);

  const validateWorkerRecipientBinding = (recipientId: string) => {
    requireAuthority();
    const current = host.agents.getCached(recipientId);
    if (!current?.workspaceId) throw new Error("Worker agent requires a registered workspace");
    const currentWorkspace = host.workspaces.getCached(current.workspaceId);
    if (
      !currentWorkspace ||
      requireWorkerWorkspacePath(currentWorkspace, "history") !== current.cwd
    ) {
      throw new Error("Worker agent workspace binding changed");
    }
    if (
      currentWorkspace.archivedAt ||
      host.workspaces.isPublicationDeferred(current.workspaceId) ||
      current.archivedAt
    ) {
      throw workerMessageHeld;
    }
  };

  const holdGuardPath = join(host.home, "unpersisted-holds.json");
  let holdGuardQueue: Promise<void> = Promise.resolve();
  const readHoldGuards = async (): Promise<Record<string, string[]>> => {
    try {
      const raw = JSON.parse(await readFile(holdGuardPath, "utf8")) as unknown;
      if (!raw || typeof raw !== "object" || Array.isArray(raw)) return {};
      const entries: Record<string, string[]> = {};
      for (const [key, value] of Object.entries(raw)) {
        if (Array.isArray(value)) {
          entries[key] = value.filter((item): item is string => typeof item === "string");
        }
      }
      return entries;
    } catch (error) {
      if (error instanceof Error && "code" in error && error.code === "ENOENT") return {};
      throw error;
    }
  };
  const mutateHoldGuards = (
    update: (guards: Record<string, string[]>) => boolean,
  ): Promise<void> => {
    const next = holdGuardQueue
      .catch(() => undefined)
      .then(async () => {
        const guards = await readHoldGuards();
        if (!update(guards)) return;
        if (Object.keys(guards).length === 0) {
          await rm(holdGuardPath, { force: true });
        } else {
          await writeJsonFileAtomic(holdGuardPath, guards);
        }
      });
    holdGuardQueue = next;
    return next;
  };
  const isProtectedByHoldGuard = async (
    recipientId: string,
    messageId: string,
  ): Promise<boolean> => {
    await holdGuardQueue.catch(() => undefined);
    const guards = await readHoldGuards();
    return guards[recipientId]?.includes(messageId) === true;
  };

  const agentMessages = createManagedAgentMessageDelivery({
    agentManager,
    agentStorage: host.agents,
    store: host.agentMessageQueueStore,
    paseoHome: host.home,
    imageLimits: WORKER_IMAGE_PREPROCESS_LIMITS,
    strictUploadedImages: true,
    separateImagePrompts: true,
    reconcileUnknownPolicy: "fail_unknown",
    deferMarkDispatching: true,
    refreshWorkerBinding: (binding) => ({ ...binding, podUid: target.podUid }),
    onActiveDelivery: (dispatched) => {
      if (host.signal.aborted) return;
      let onAbort: (() => void) | undefined;
      const hostAborted = new Promise<void>((resolve) => {
        onAbort = () => resolve();
        host.signal.addEventListener("abort", onAbort, { once: true });
      });
      const cleanup = () => {
        if (onAbort) host.signal.removeEventListener("abort", onAbort);
      };
      host.track(
        Promise.race([
          dispatched.then(
            () => undefined,
            () => undefined,
          ),
          hostAborted,
        ]).finally(cleanup),
      );
    },
    onHoldPersistFailed: async (recipientId, records) => {
      if (!records.length) return;
      await mutateHoldGuards((guards) => {
        const merged = new Set([...(guards[recipientId] ?? []), ...records.map((r) => r.id)]);
        guards[recipientId] = Array.from(merged);
        return true;
      });
    },
    onHoldCleared: async (recipientId, messageIds) => {
      await mutateHoldGuards((guards) => {
        const existing = guards[recipientId];
        if (!existing?.length) return false;
        if (!messageIds) {
          delete guards[recipientId];
          return true;
        }
        const remove = new Set(messageIds);
        const remaining = existing.filter((id) => !remove.has(id));
        if (remaining.length === existing.length) return false;
        if (remaining.length === 0) delete guards[recipientId];
        else guards[recipientId] = remaining;
        return true;
      });
    },
    defaultWorkerAuthority,
    awaitStartSignal: host.signal,
    recipientStatus: async (agentId) => {
      const record = await host.agents.get(agentId);
      if (!record) return { status: "deleted" };
      return {
        status: record.archivedAt ? "archived" : "active",
        ...(record.archivedQueueIds?.length ? { clearedMessageIds: record.archivedQueueIds } : {}),
      };
    },
    onClearedMessageIdsPurged: (agentId, purgedIds) =>
      agentManager.removeArchivedQueueIds(agentId, purgedIds),
    checkPersistedReceipt: async (recipientId, message) => {
      if (!message.fingerprint) return "unknown";
      const state = await messageReceipts.getState(recipientId, message.id, message.fingerprint);
      if (state === "completed") return "completed";
      if (state === "conflict") return "conflict";
      return "unknown";
    },
    onIndeterminateRecovery: async (recipientId, records) => {
      for (const record of records) {
        if (record.fingerprint) {
          await messageReceipts.markPending(recipientId, record.id, record.fingerprint);
        }
      }
    },
    classifyRestoredRecord: async (recipientId, record) => {
      const binding = record.workerBinding;
      if (!binding) return "drop";
      const agent = await host.agents.get(recipientId);
      if (
        !agent ||
        agent.createdAt !== binding.agentCreatedAt ||
        agent.workspaceId !== binding.workspaceId ||
        agent.cwd !== binding.cwd
      ) {
        return "drop";
      }
      const workspace = await host.workspaces.get(binding.workspaceId);
      if (!workspace || workspace.createdAt !== binding.workspaceCreatedAt) {
        return "drop";
      }
      let normalizedCwd: string;
      try {
        normalizedCwd = requireWorkerWorkspacePath(workspace, "history");
      } catch {
        return "drop";
      }
      if (normalizedCwd !== binding.cwd) return "drop";
      if (record.held || (await isProtectedByHoldGuard(recipientId, record.id))) {
        return "restore_held";
      }
      if (
        binding.podUid !== target.podUid ||
        workspace.archivedAt ||
        agent.archivedAt ||
        host.workspaces.isPublicationDeferred(binding.workspaceId)
      ) {
        return "drop";
      }
      return "restore_live";
    },
    readHistory: async (agentId) => {
      await loadAgentHistory(agentId, {
        agentManager,
        agentStorage: host.agents,
        logger,
        purpose: "history",
      });
      return (await agentManager.getTimelineRows(agentId))
        .filter((row) => !row.rejected)
        .map((row) => row.item);
    },
    onDelivered: async ({ recipientId, id, fingerprint }) => {
      if (fingerprint) {
        await messageReceipts.complete({
          agentId: recipientId,
          messageId: id,
          fingerprint,
        });
      }
    },
    validateDispatch: validateWorkerRecipientBinding,
    beforeDispatchBatch: async (recipientId, messageIds) => {
      // Ensure registries are loaded for restored messages before checking cached bindings.
      const agent = await host.agents.get(recipientId);
      if (agent?.workspaceId) await host.workspaces.get(agent.workspaceId);
      validateWorkerRecipientBinding(recipientId);
      const rows = await host.agentMessageQueueStore.listByRecipient(recipientId);
      const byId = new Map(rows.map((row) => [row.id, row]));
      for (const id of messageIds) {
        const row = byId.get(id);
        if (!row) continue;
        if (row.workerBinding) {
          const current = host.agents.getCached(recipientId);
          const currentWorkspace = host.workspaces.getCached(row.workerBinding.workspaceId);
          if (
            !current ||
            current.createdAt !== row.workerBinding.agentCreatedAt ||
            current.workspaceId !== row.workerBinding.workspaceId ||
            current.cwd !== row.workerBinding.cwd ||
            !currentWorkspace ||
            currentWorkspace.createdAt !== row.workerBinding.workspaceCreatedAt ||
            requireWorkerWorkspacePath(currentWorkspace, "history") !== row.workerBinding.cwd
          ) {
            throw new Error("Worker agent workspace binding changed");
          }
        }
        if (row.fingerprint) {
          await messageReceipts.markPending(recipientId, row.id, row.fingerprint);
        }
      }
    },
    logger,
  });

  agentManager.setQueuedFollowUpHook({
    hasReadyFollowUp: (agentId) => agentMessages.hasReadyFollowUp(agentId),
    onForegroundTurnFinalized: (agentId) => {
      agentMessages.notifyTurnEnded(agentId);
      const cwd = agentManager.getAgent(agentId)?.cwd ?? host.agents.getCached(agentId)?.cwd;
      if (cwd) host.workspaceDiffs?.invalidateForCwd(cwd);
    },
  });
  agentManager.setAgentRemovedCallback(async (agentId) => {
    await agentMessages
      .clearRecipient(agentId, "deleted")
      .catch((err) => logger.warn({ err, agentId }, "Could not clear deleted Worker agent queue"));
  });

  agentManager.setPaseoToolCatalogFactory(({ callerAgentId, paseoToolPolicy }) =>
    createWorkerPaseoToolCatalog({
      agentManager,
      agentMessages,
      providerSnapshotManager,
      host,
      browserGrants,
      callerAgentId,
      paseoToolPolicy,
      logger,
    }),
  );
  const detachStorage = attachAgentStoragePersistence(logger, agentManager, host.agents);
  const detachHostPrompt = host.configStore.onFieldChange("appendSystemPrompt", (value) => {
    agentManager.setAppendSystemPrompt(typeof value === "string" ? value : "");
  });
  const detachToolsConfig = host.configStore.onChange((config) => {
    agentManager.setPaseoToolsEnabled(resolveDaemonToolsFromMutableConfig(config).enabled);
  });
  const detachProviderConfig = attachMutableProviderConfigOwner({
    store: host.configStore,
    providerSnapshotManager,
    updateProviderRegistry: (state) => agentManager.updateProviderRegistry(state),
  });
  const creationService = new CreationService(
    join(host.home, "creations"),
    logger,
    async (snapshot) => {
      if (snapshot.workspaceId !== null && !(await host.workspaces.get(snapshot.workspaceId))) {
        throw new Error("Previously created workspace no longer exists");
      }
      if (
        snapshot.agentId !== null &&
        !agentManager.getAgent(snapshot.agentId) &&
        !(await host.agents.get(snapshot.agentId))
      ) {
        throw new Error("Previously created agent no longer exists");
      }
    },
    receipts,
  );

  let startPromise: Promise<void> | undefined;

  return {
    podUid: target.podUid,
    agentManager,
    browserGrants,
    agentMessages,
    get conversationDirectory() {
      return conversationsAvailable ? conversationDirectory : undefined;
    },
    get conversationProvider() {
      return conversationsAvailable ? conversationProvider : undefined;
    },
    setConversationsAvailable(available: boolean) {
      // Capability absence on a reconnect is not a revocation. Pin discovery
      // for this pod generation; the authenticated backend still decides each request.
      if (!conversationProvider || conversationsAvailable || !available) return;
      conversationsAvailable = available;
      registerConversationProvider();
      const prepared = providerSnapshotManager.prepareMutableProviderConfig(
        host.configStore.get().providers,
        { replace: true },
      );
      agentManager.updateProviderRegistry(prepared.agentManagerState);
      prepared.commit();
    },
    creationService,
    messageReceipts,
    providerSnapshotManager,
    start(): Promise<void> {
      startPromise ??= agentMessages.start();
      return startPromise;
    },
    async warmUpNativeProviderCatalogs(): Promise<void> {
      const nativeProviders = (["omp", "codex"] as const).filter((provider) =>
        installedProviders.includes(provider),
      );
      for (const provider of nativeProviders) {
        if (host.signal.aborted) return;
        await providerSnapshotManager.warmUpSnapshotForCwd({ providers: [provider] });
      }
    },
    async resolveTarget(): Promise<WorkerBridgeTarget> {
      requireAuthority();
      return target;
    },
    abandonNativeProcesses(): void {
      for (const process of processes) process.abandon();
    },
    async close(): Promise<void> {
      agentManager.prepareForShutdown();
      detachProviderConfig();
      detachToolsConfig();
      detachHostPrompt();
      const results = await Promise.allSettled([
        startPromise ?? Promise.resolve(),
        agentMessages.close(),
        providerSnapshotManager.shutdown(),
        ...[...processes].map((process) => process.terminate()),
      ]);
      for (const result of results) {
        if (result.status === "rejected") {
          logger.warn({ err: result.reason }, "Failed to shut down Worker Host runtime");
        }
      }
      await Promise.all(
        agentManager.listAgents({ includeInternal: true }).map(async (agent) => {
          try {
            await agentManager.closeAgent(agent.id);
          } catch (err) {
            logger.warn({ err, agentId: agent.id }, "Failed to close Worker agent");
            agentManager.abortShutdownRun(agent.id);
          }
        }),
      );
      await agentManager.flushForShutdown();
      detachStorage();
    },
  };
}
