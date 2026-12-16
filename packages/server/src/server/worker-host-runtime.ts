import { join } from "node:path";
import type { Logger } from "pino";
import { ApConversationProvider } from "./agent/ap-conversation-provider.js";
import { ApConversationDirectory } from "./ap-conversation-directory.js";
import {
  AP_CONVERSATION_PROVIDER,
  ApConversations,
  ApConversationError,
  type ApConversationTransport,
} from "./ap-conversations.js";
import { AgentManager } from "./agent/agent-manager.js";
import { createManagedAgentMessageDelivery } from "./agent/agent-messages/agent-delivery.js";
import { attachMutableProviderConfigOwner } from "./agent/mutable-provider-config-owner.js";
import { ProviderSnapshotManager } from "./agent/provider-snapshot-manager.js";
import { CodexAppServerAgentClient } from "./agent/providers/codex-app-server-agent.js";
import { OmpAgentClient } from "./agent/providers/omp/agent.js";
import { createWorkerPaseoToolCatalog } from "./agent/tools/worker-paseo-tools.js";
import { WorkerBrowserGrants } from "./browser-tools/worker-grants.js";
import { CreationService } from "./creation/index.js";
import type { WorkerBridgeTarget } from "./logical-host-config.js";
import type { LogicalHost } from "./logical-hosts.js";
import type { ModelUsageRegistry } from "./model-usage/registry.js";
import { MessageReceipts } from "./message-receipts/index.js";
import { workerAdmission, type PaseoAdmission } from "./paseo-admission.js";
import { attachAgentStoragePersistence } from "./persistence-hooks.js";
import { WorkerBridgeProcess, type WorkerLaunch } from "./worker-bridge-process.js";
import { requireWorkerWorkspacePath } from "./workspace-automation-gate.js";
import type { AgentClient } from "./agent/agent-sdk-types.js";
import type { ProviderDefinition } from "./agent/provider-registry.js";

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
    appendSystemPrompt: host.configStore.get().appendSystemPrompt,
    resolveWorkerWorkspaceCwd: async (workspaceId, purpose) =>
      requireWorkerWorkspacePath(
        workspaceId ? await host.workspaces.get(workspaceId) : null,
        purpose,
      ),
    logger,
  });
  const agentMessages = createManagedAgentMessageDelivery(agentManager, host.agents, logger, true);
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
  const detachProviderConfig = attachMutableProviderConfigOwner({
    store: host.configStore,
    providerSnapshotManager,
    updateProviderRegistry: (state) => agentManager.updateProviderRegistry(state),
  });
  const receipts = join(host.home, "agent-requests");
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
  return {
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
    messageReceipts: new MessageReceipts(receipts),
    providerSnapshotManager,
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
      detachHostPrompt();
      const results = await Promise.allSettled([
        agentMessages.close(new Error("Worker Host generation retired")),
        providerSnapshotManager.shutdown(),
        ...[...processes].map((process) => process.terminate()),
      ]);
      for (const result of results) {
        if (result.status === "rejected") {
          logger.warn({ err: result.reason }, "Failed to shut down Worker Host runtime");
        }
      }
      await Promise.all(
        agentManager.listAgents().map(async (agent) => {
          try {
            await agentManager.closeAgent(agent.id);
          } catch (err) {
            logger.warn({ err, agentId: agent.id }, "Failed to close Worker agent");
          }
        }),
      );
      await agentManager.flushForShutdown();
      detachStorage();
    },
  };
}
