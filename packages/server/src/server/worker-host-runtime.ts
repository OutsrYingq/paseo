import { join } from "node:path";
import type { Logger } from "pino";
import { isDeepStrictEqual } from "node:util";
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
import { MessageReceipts } from "./message-receipts/index.js";
import { workerAdmission, type PaseoAdmission } from "./paseo-admission.js";
import { attachAgentStoragePersistence } from "./persistence-hooks.js";
import { WorkerBridgeProcess, type WorkerLaunch } from "./worker-bridge-process.js";
import { createWorkerCustomOmp } from "./worker-custom-omp.js";
import { requireWorkerWorkspacePath } from "./workspace-automation-gate.js";

export type WorkerHostRuntime = ReturnType<typeof createWorkerHostRuntime>;

export function createWorkerHostRuntime(
  host: LogicalHost,
  target: WorkerBridgeTarget,
  installedProviders: PaseoAdmission["workerProviders"],
  logger: Logger,
  customOmpAgents?: PaseoAdmission["customOmpAgents"],
) {
  const processes = new Set<WorkerBridgeProcess>();
  const browserGrants = new WorkerBrowserGrants(host);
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
  let catalog = customOmpAgents ?? [];
  const customOmp = installedProviders.includes("omp")
    ? createWorkerCustomOmp(() => catalog, launch)
    : undefined;
  let customOmpRegistered = customOmp !== undefined && catalog.length > 0;
  const providerSnapshotManager = new ProviderSnapshotManager({
    logger,
    workerProvidersOnly: true,
    workerRegistrations: customOmp && customOmpRegistered ? [customOmp] : [],
    providerOverrides: host.configStore.get().providers,
    extraClients: {
      ...(installedProviders.includes("codex") && {
        codex: new CodexAppServerAgentClient(logger, undefined, {
          workerBridge: { launch, startupKey: `worker:${host.home}` },
        }),
      }),
      ...(installedProviders.includes("omp") && {
        omp: new OmpAgentClient({ logger, launchWorker: launch }),
      }),
    },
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
    creationService,
    messageReceipts: new MessageReceipts(receipts),
    providerSnapshotManager,
    updateCustomOmpAgents(next: PaseoAdmission["customOmpAgents"]): void {
      if (!customOmp || !next || isDeepStrictEqual(catalog, next)) return;
      catalog = next;
      if (!customOmpRegistered && catalog.length > 0) {
        agentManager.updateProviderRegistry(
          providerSnapshotManager.replacePluginProviders([customOmp]),
        );
        customOmpRegistered = true;
      } else if (customOmpRegistered) {
        void providerSnapshotManager
          .refreshSettingsSnapshot({ providers: [customOmp.id] })
          .catch((err) => {
            logger.warn({ err }, "Could not refresh the Custom OMP catalog");
          });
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
