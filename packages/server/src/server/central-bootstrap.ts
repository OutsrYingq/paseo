import express from "express";
import { createServer as createHTTPServer, type Server as HTTPServer } from "node:http";
import { createServer as createHTTPSServer, type Server as HTTPSServer } from "node:https";
import { mkdir } from "node:fs/promises";
import type { Logger } from "pino";

import {
  createTerminalWorkerPool,
  NoTerminalWorkerAvailableError,
} from "../terminal/terminal-worker-pool.js";
import { ProjectConfigStore } from "../utils/paseo-config-file.js";
import { ProjectIconStore } from "../utils/project-custom-icon.js";
import { AgentManager } from "./agent/agent-manager.js";
import { AgentStorage } from "./agent/agent-storage.js";
import { createIdleRuntimeCleanup } from "./agent/idle-runtime-cleanup/index.js";
import { ProviderSnapshotManager } from "./agent/provider-snapshot-manager.js";
import type { PaseoDaemon, PaseoDaemonConfig, PaseoDaemonDependencies } from "./bootstrap.js";
import { BrowserToolsBroker } from "./browser-tools/broker.js";
import { CheckoutDiffManager } from "./checkout-diff-manager.js";
import { DaemonConfigStore, type MutableDaemonConfig } from "./daemon-config-store.js";
import { resolveDaemonVersion } from "./daemon-version.js";
import { DownloadTokenStore } from "./file-download/token-store.js";
import { FileObserver } from "./file-explorer/observer.js";
import {
  createDaemonListeners,
  formatListenTarget,
  parseListenString,
  splitListen,
  type ListenTarget,
} from "./listeners.js";
import { CentralWorkerHosts } from "./logical-hosts.js";
import { createModelUsageEndpoint } from "./model-usage/endpoint.js";
import { PaseoAdmissionClient } from "./paseo-admission.js";
import { applyWindowsNoDefaultCurrentDirectoryInExePath } from "./paseo-env.js";
import { loadCentralListenerTLS } from "./paseo-listener-tls.js";
import { ScheduleService } from "./schedule/service.js";
import { getOrCreateServerId } from "./server-id.js";
import { resolveDaemonToolsFromConfigOptions } from "./tools-config.js";
import { TunnelManager } from "./tunnels/index.js";
import { VoiceAssistantWebSocketServer } from "./websocket-server.js";
import { WorkspaceArchiveOperations } from "./workspace-archive-operations.js";
import { WorkspaceAutoName } from "./workspace-auto-name.js";
import { createWorkspaceRuntimeStore } from "./workspace-runtime-store/index.js";
import { WorkspaceSetupRuntime } from "./workspace-setup-runtime.js";
import type { WorkspaceGitService } from "./workspace-git-service.js";
import { WorkspaceScriptRuntimeStore } from "./workspace-script-runtime-store.js";

function resolveBoundTcpListenTarget(
  listenTarget: Extract<ListenTarget, { type: "tcp" }>,
  httpServer: Pick<HTTPServer, "address">,
): Extract<ListenTarget, { type: "tcp" }> {
  const address = httpServer.address();
  if (!address || typeof address === "string") {
    throw new Error("HTTP server did not expose a TCP address after listening");
  }
  return {
    type: "tcp",
    host: listenTarget.host,
    port: address.port,
  };
}

function createCentralInitialMutableConfig(config: PaseoDaemonConfig): MutableDaemonConfig {
  const tools = resolveDaemonToolsFromConfigOptions({
    tools: config.tools,
    mcpEnabled: false,
    mcpInjectIntoAgents: config.mcpInjectIntoAgents,
    browserToolsEnabled: config.browserToolsEnabled,
  });
  return {
    relay: {
      enabled: false,
      requireProtectedSecurity: true,
    },
    tools: {
      enabled: tools.enabled,
      groups: { ...tools.groups },
    },
    mcp: {
      enabled: false,
      injectIntoAgents: tools.enabled,
    },
    ...(config.hostnames !== undefined ? { hostnames: config.hostnames } : {}),
    cors: { allowedOrigins: config.corsAllowedOrigins },
    trustedProxies: config.trustedProxies ?? ["loopback"],
    app: { baseUrl: config.appBaseUrl ?? "https://app.paseo.sh" },
    usage: { enabled: false },
    browserTools: { enabled: tools.groups.browser },
    providers: {},
    metadataGeneration: { providers: [] },
    autoArchiveAfterMerge: false,
    enableTerminalAgentHooks: false,
    idleRuntimeCleanup: config.idleRuntimeCleanup !== false,
    resumeOnStartup: false,
    resumePrompt: config.resumePrompt ?? "Resume working.",
    appendSystemPrompt: "",
    pluginsEnabled: false,
    plugins: {},
    skills: { selection: config.skillSelection },
  };
}

function createUnavailableWorkspaceGitService(): WorkspaceGitService {
  const unavailable = () =>
    Promise.reject(new Error("Local workspace git service is unavailable in logical Host mode"));
  return {
    registerWorkspace: () => ({ unsubscribe: () => {} }),
    observeForge: () => ({ unsubscribe: () => {} }),
    onSnapshotUpdated: () => ({ unsubscribe: () => {} }),
    onSnapshotInvalidated: () => ({ unsubscribe: () => {} }),
    getCheckout: unavailable,
    getGitSnapshot: unavailable,
    getSnapshot: unavailable,
    resolveForge: async () => null,
    getCheckoutDiff: async () => ({ diff: "" }),
    validateBranchRef: async () => ({ kind: "not-found" }),
    hasLocalBranch: async () => false,
    suggestBranchesForCwd: async () => [],
    listStashes: async () => [],
    listWorktrees: async () => [],
    invalidateWorktrees: () => {},
    getProjectSlug: unavailable,
    resolveRepoRoot: unavailable,
    resolveRepoRemoteUrl: async () => null,
    refresh: async () => {},
    requestWorkingTreeWatch: async () => ({ repoRoot: null, unsubscribe: () => {} }),
    scheduleRefreshForCwd: () => {},
    onWorkspaceStateMayHaveChanged: () => {},
    markUnwatchedStateStale: () => {},
    invalidateForge: () => {},
    getMetrics: () => ({
      workspaceTargetCount: 0,
      workspaceListenerCount: 0,
      forgeListenerCount: 0,
      repositoryTargetCount: 0,
      repositoryWorkspaceLinkCount: 0,
      workingTreeWatchTargetCount: 0,
      workingTreeWatchListenerCount: 0,
      workspaceObservationSetupInFlightCount: 0,
      workingTreeWatchSetupInFlightCount: 0,
      workspaceRefreshInFlightCount: 0,
      workspaceRefreshQueuedCount: 0,
      workspaceRefreshAdmissionActiveCount: 0,
      workspaceRefreshAdmissionPendingCount: 0,
      workspaceObservationSetupAdmissionActiveCount: 0,
      workspaceObservationSetupAdmissionPendingCount: 0,
      fetchInFlightCount: 0,
      snapshotUpdatedListenerCount: 0,
      watcherErrorCallbackCount: 0,
      fileObserver: {
        activeObservationCount: 0,
        nativeHandleCount: 0,
        nativeTrackedFileCount: 0,
        pendingEventCount: 0,
        pendingReconciliationWorkCount: 0,
        pendingClassificationCount: 0,
        reconciliationInFlightCount: 0,
        reconciliationCount: 0,
        scopedReconciliationCount: 0,
        fullReconciliationCount: 0,
        reconciliationFailureCount: 0,
        observerFailureCount: 0,
        directoryLimitFailureCount: 0,
        nativeEventCount: 0,
        nativeChangeEventCount: 0,
        nativeRenameEventCount: 0,
        nativePathlessEventCount: 0,
        nativeClassificationCount: 0,
        nativeShallowScanCount: 0,
        lastReconciliationDurationMs: 0,
        maxReconciliationDurationMs: 0,
      },
    }),
    dispose: async () => {},
  };
}

export async function createCentralPaseoDaemon(
  config: PaseoDaemonConfig,
  rootLogger: Logger,
  dependencies: PaseoDaemonDependencies = {},
): Promise<PaseoDaemon> {
  const paseoAdmission = config.paseoAdmission;
  if (!paseoAdmission) {
    throw new Error("Central daemon requires paseoAdmission configuration");
  }

  applyWindowsNoDefaultCurrentDirectoryInExePath(process.env);
  const logger = rootLogger.child({ module: "central-bootstrap" });
  const bootstrapStart = performance.now();
  const elapsed = () => `${(performance.now() - bootstrapStart).toFixed(0)}ms`;

  const listenAddresses = splitListen(config.listen);
  const listenTarget = parseListenString(listenAddresses[0]);
  if (listenTarget.type !== "tcp" || listenAddresses.length !== 1) {
    throw new Error("Logical Host mode requires a single TCP listener");
  }

  await mkdir(config.paseoHome, { recursive: true });
  const daemonVersion = config.daemonVersion ?? resolveDaemonVersion(import.meta.url);
  const serverId = getOrCreateServerId(config.paseoHome, { logger });

  const modelUsage = createModelUsageEndpoint(process.env.PASEO_MODEL_METRICS_PORT);
  const admissionClient = await PaseoAdmissionClient.create(paseoAdmission);
  const logicalHosts = new CentralWorkerHosts(
    admissionClient,
    config.paseoHome,
    logger,
    modelUsage?.registry,
  );

  let httpServer: HTTPServer | HTTPSServer;
  try {
    const app = express();
    app.set("trust proxy", config.trustedProxies ?? ["loopback"]);
    app.get("/api/health", (_req, res) => {
      res.json({ status: "ok", timestamp: new Date().toISOString() });
    });
    app.use((_req, res) => {
      res.status(404).json({ error: "HTTP endpoint unavailable in logical Host mode" });
    });

    const tlsDirectory = paseoAdmission.listenerTLSDirectory;
    httpServer = tlsDirectory
      ? createHTTPSServer(await loadCentralListenerTLS(tlsDirectory), app)
      : createHTTPServer(app);
  } catch (error) {
    await modelUsage?.close().catch(() => undefined);
    await logicalHosts.close().catch(() => undefined);
    throw error;
  }

  const daemonConfigStore = new DaemonConfigStore(
    config.paseoHome,
    createCentralInitialMutableConfig(config),
    logger,
    {
      relayEnabledMutable: false,
      startupPersisted: config.configReload?.startupPersisted,
    },
  );
  const downloadTokenStore = new DownloadTokenStore({
    ttlMs: config.downloadTokenTtlMs ?? 60_000,
  });
  const browserToolsBroker = new BrowserToolsBroker({});
  const tunnelManager = new TunnelManager({ logger });
  const scriptRuntimeStore = new WorkspaceScriptRuntimeStore();
  const terminalManager = createTerminalWorkerPool({
    current: null,
    draining: [],
    incompatible: null,
    closeAll: async () => {
      throw new NoTerminalWorkerAvailableError("Terminals are unavailable in logical Host mode");
    },
  });

  const workspaceFileObserver = new FileObserver();
  const projectConfigStore = new ProjectConfigStore({
    fileObserver: workspaceFileObserver,
    logger: logger.child({ module: "project-config" }),
  });
  const projectIconStore = new ProjectIconStore({
    paseoHome: config.paseoHome,
    worktreesRoot: config.worktreesRoot,
    loadAutomaticIcon: async () => null,
  });
  const workspaceSetupRuntime = new WorkspaceSetupRuntime();
  const workspaceArchiveOperations = new WorkspaceArchiveOperations();
  const workspaceRuntimeStore = createWorkspaceRuntimeStore();
  const workspaceGitService = createUnavailableWorkspaceGitService();
  const checkoutDiffManager = new CheckoutDiffManager({
    logger,
    paseoHome: config.paseoHome,
    workspaceGitService,
    workspaceRuntimeStore,
  });

  const agentStorage = new AgentStorage(config.agentStoragePath, logger);
  const providerSnapshotManager = new ProviderSnapshotManager({ logger });
  const agentManager = new AgentManager({
    clients: {},
    providerDefinitions: {},
    registry: agentStorage,
    logger,
  });

  const unavailableSchedule = () =>
    Promise.reject(new Error("Schedules are unavailable in logical Host mode"));
  const scheduleService = new ScheduleService({
    paseoHome: config.paseoHome,
    logger,
    agentManager,
    agentStorage,
    createAgent: unavailableSchedule,
    createDirectoryWorkspace: unavailableSchedule,
    createPaseoWorktreeWorkspace: unavailableSchedule,
    archiveWorkspace: unavailableSchedule,
  });

  const workspaceAutoName = new WorkspaceAutoName({
    agentManager,
    workspaceRegistry: { update: async () => null },
    workspaceGitService,
    projectConfigStore,
    providerSnapshotManager,
    readDaemonConfig: () => ({ metadataGeneration: { providers: [] } }),
    gitMutation: { notifyGitMutation: async () => {} },
    emitWorkspaceUpdateForCwd: async () => {},
    emitWorkspaceUpdateForWorkspaceId: async () => {},
    logger,
  });

  const idleRuntimeCleanup = createIdleRuntimeCleanup({
    enabled: daemonConfigStore.get().idleRuntimeCleanup !== false,
    runtimes: () => logicalHosts.getRuntimeCleanupCandidates(),
    logger,
  });

  let boundListenTarget: Extract<ListenTarget, { type: "tcp" }> | null = null;
  let wsServer: VoiceAssistantWebSocketServer | null = null;

  const listeners = createDaemonListeners({
    http: httpServer,
    listen: config.listen,
    overridden: true,
    getMain: () => boundListenTarget,
    getTailscaleNetwork: dependencies.getTailscaleNetwork,
  });

  const fixedAllowedOrigins = [
    "paseo://app",
    `http://${listenTarget.host}:${listenTarget.port}`,
    `http://localhost:${listenTarget.port}`,
    `http://127.0.0.1:${listenTarget.port}`,
  ];
  const allowedOrigins = new Set([...config.corsAllowedOrigins, ...fixedAllowedOrigins]);
  const appBaseUrl = config.appBaseUrl ?? "https://app.paseo.sh";

  logger.info({ elapsed: elapsed() }, "Central logical Host bootstrap complete");

  const start = async () => {
    let mainStarted = false;
    try {
      await modelUsage?.start();
      await new Promise<void>((resolve, reject) => {
        const onError = (err: Error) => {
          httpServer.off("listening", onListening);
          reject(err);
        };
        const onListening = () => {
          httpServer.off("error", onError);
          mainStarted = true;
          const logAndResolve = async () => {
            boundListenTarget = resolveBoundTcpListenTarget(listenTarget, httpServer);
            const scheme = paseoAdmission.listenerTLSDirectory ? "https" : "http";
            logger.info(
              {
                host: boundListenTarget.host,
                port: boundListenTarget.port,
                authRequired: true,
                elapsed: elapsed(),
              },
              `Server listening on ${scheme}://${boundListenTarget.host}:${boundListenTarget.port}`,
            );

            wsServer = new VoiceAssistantWebSocketServer(
              httpServer,
              logger,
              serverId,
              agentManager,
              agentStorage,
              downloadTokenStore,
              config.paseoHome,
              daemonConfigStore,
              null,
              {
                getAllowedOrigins: () => allowedOrigins,
                getHostnames: () => true,
                daemonStatusRpc: dependencies.serverFeatureOverrides?.daemonStatusRpc,
                relayConfig: dependencies.serverFeatureOverrides?.relayConfig,
                logicalHosts,
                startPaused: true,
                workspaceFileObserver,
                projectConfigStore,
              },
              workspaceAutoName,
              workspaceRuntimeStore,
              undefined,
              null,
              terminalManager,
              undefined,
              daemonVersion,
              (intent) => {
                try {
                  config.onLifecycleIntent?.(intent);
                } catch (error) {
                  logger.error({ err: error, intent }, "Failed to handle daemon lifecycle intent");
                }
              },
              undefined,
              undefined,
              scheduleService,
              checkoutDiffManager,
              scriptRuntimeStore,
              undefined,
              () => boundListenTarget?.port ?? null,
              () => boundListenTarget?.host ?? null,
              undefined,
              workspaceGitService,
              undefined,
              config.pushNotificationSender,
              providerSnapshotManager,
              {
                listen: formatListenTarget(boundListenTarget),
                getListenStatus: listeners.refreshStatus,
                isTailscaleEndpoint: listeners.isTailscaleEndpoint,
                worktreesRoot: config.worktreesRoot,
                get appBaseUrl() {
                  return appBaseUrl;
                },
                desktopManaged: false,
                getRelayConfig: () => ({
                  enabled: false,
                  endpoint: config.relayEndpoint ?? "relay.paseo.sh:443",
                  publicEndpoint:
                    config.relayPublicEndpoint ?? config.relayEndpoint ?? "relay.paseo.sh:443",
                  useTls: true,
                  publicUseTls: true,
                  requireProtectedSecurity: true,
                }),
              },
              browserToolsBroker,
              null,
              workspaceSetupRuntime,
              undefined,
              undefined,
              undefined,
              workspaceArchiveOperations,
              config.pushNotifications,
              tunnelManager,
              undefined,
              undefined,
              undefined,
              projectIconStore,
            );
            wsServer.beginAcceptingConnections();
          };

          logAndResolve().then(resolve, reject);
        };

        httpServer.once("error", onError);
        httpServer.once("listening", onListening);
        httpServer.listen(listenTarget.port, listenTarget.host);
      });
    } catch (error) {
      wsServer?.prepareForShutdown();
      await modelUsage?.close().catch(() => undefined);
      await logicalHosts.close().catch(() => undefined);
      await idleRuntimeCleanup.close().catch(() => undefined);
      await listeners.stop().catch(() => undefined);
      await wsServer?.close().catch(() => undefined);
      if (mainStarted || httpServer.listening) {
        httpServer.closeAllConnections();
        await new Promise<void>((resolve) => httpServer.close(() => resolve()));
      }
      projectConfigStore.dispose();
      workspaceFileObserver.dispose();
      throw error;
    }
  };

  const stop = async () => {
    try {
      wsServer?.prepareForShutdown();
      await modelUsage?.close();
      await logicalHosts.close();
      await idleRuntimeCleanup.close();
      await listeners.stop();
      if (wsServer) {
        await wsServer.close();
      }
      if (httpServer.listening) {
        httpServer.closeAllConnections();
        await new Promise<void>((resolve) => {
          httpServer.close(() => resolve());
        });
      }
    } finally {
      projectConfigStore.dispose();
      workspaceFileObserver.dispose();
    }
  };

  return {
    config,
    agentManager,
    agentStorage,
    terminalManager,
    tunnelManager,
    scriptRuntimeStore,
    browserToolsBroker,
    start,
    stop,
    getListenTarget: () => boundListenTarget,
    getOwnerEndpoint: () => undefined,
    getServerId: () => serverId,
  };
}
