import { createServer, type Server as HTTPServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { CLIENT_CAPS } from "@getpaseo/protocol/client-capabilities";
import { FrameTransport } from "@getpaseo/protocol/frame-transport";
import type { DaemonPermission, ProjectGithubCloneResponse } from "@getpaseo/protocol/messages";
import { createNodeDeflateRawCodec } from "@getpaseo/protocol/node-frame-codec";
import pino from "pino";
import { expect, test, vi } from "vitest";
import { WebSocket } from "ws";

import { createTempDir, removeTempDir } from "../test-utils/temp-dir.js";

import { ProjectConfigStore } from "../utils/paseo-config-file.js";
import type { AgentManager } from "./agent/agent-manager.js";
import type { AgentStorage } from "./agent/agent-storage.js";
import type { CheckoutDiffManager } from "./checkout-diff-manager.js";
import type { DaemonConfigStore } from "./daemon-config-store.js";
import type { DownloadTokenStore } from "./file-download/token-store.js";
import { FileObserver } from "./file-explorer/observer.js";
import { CentralWorkerHosts } from "./logical-hosts.js";
import {
  AdmissionError,
  workerAdmission,
  type PaseoAdmission,
  type PaseoWorkerSnapshot,
} from "./paseo-admission.js";
import type { ScheduleService } from "./schedule/service.js";
import { createStub } from "./test-utils/class-mocks.js";
import { createProviderSnapshotManagerStub } from "./test-utils/session-stubs.js";
import { VoiceAssistantWebSocketServer } from "./websocket-server.js";
import * as workerWorkspaceReader from "./worker-workspace-reader.js";
import type { WorkspaceAutoName } from "./workspace-auto-name.js";
import { createWorkspaceRuntimeStore } from "./workspace-runtime-store/index.js";

function createTestServer(
  httpServer: HTTPServer,
  logicalHosts: CentralWorkerHosts,
  logger: pino.Logger = pino({ level: "silent" }),
) {
  const workspaceFileObserver = new FileObserver();
  const projectConfigStore = new ProjectConfigStore({
    fileObserver: workspaceFileObserver,
    logger,
  });
  const agentManager = {
    setAgentAttentionCallback() {},
    setQueuedFollowUpHook() {},
    subscribe: () => () => {},
    onStop: () => () => {},
    getMetricsSnapshot: () => ({
      total: 0,
      byLifecycle: {},
      withActiveForegroundTurn: 0,
      timelineStats: { totalItems: 0, maxItemsPerAgent: 0 },
    }),
  };
  const daemonConfigStore = {
    onApply: () => () => {},
    onChange: () => () => {},
  };
  const wsServer = new VoiceAssistantWebSocketServer(
    httpServer,
    logger,
    "srv-central",
    createStub<AgentManager>(agentManager),
    createStub<AgentStorage>({ onRecordChange: () => () => {} }),
    createStub<DownloadTokenStore>({}),
    join(tmpdir(), "paseo-worker-warmup-ws-test"),
    createStub<DaemonConfigStore>(daemonConfigStore),
    null,
    {
      allowedOrigins: new Set(["*"]),
      logicalHosts,
      workspaceFileObserver,
      projectConfigStore,
    },
    createStub<WorkspaceAutoName>({
      scheduleForWorktree: () => {},
      scheduleForDirectory: () => {},
    }),
    createWorkspaceRuntimeStore(),
    undefined,
    undefined,
    undefined,
    undefined,
    "0.22.2-test",
    undefined,
    undefined,
    undefined,
    createStub<ScheduleService>({}),
    createStub<CheckoutDiffManager>({
      subscribe: () => {},
      scheduleRefreshForCwd: () => {},
      getMetrics: () => ({
        checkoutDiffTargetCount: 0,
        checkoutDiffSubscriptionCount: 0,
        checkoutDiffWatcherCount: 0,
        checkoutDiffFallbackRefreshTargetCount: 0,
      }),
      dispose: async () => {},
    }),
    undefined,
    undefined,
    undefined,
    undefined,
    undefined,
    undefined,
    undefined,
    undefined,
    createProviderSnapshotManagerStub().manager,
  );
  return {
    wsServer,
    dispose() {
      projectConfigStore.dispose();
      workspaceFileObserver.dispose();
    },
  };
}

interface ServerInfoPayload {
  status: "server_info";
  serverId: string;
  hostname: string;
  features?: Record<string, unknown>;
}

async function connectAndHello(params: {
  port: number;
  hostHeader: string;
  clientId: string;
  clientType: "browser" | "mobile" | "cli";
  sessionPermissions?: DaemonPermission[];
  capabilities?: Record<string, unknown>;
  password?: string;
}): Promise<{ ws: WebSocket; serverInfo: ServerInfoPayload }> {
  const ws = new WebSocket(`ws://127.0.0.1:${params.port}/ws`, {
    headers: { Host: params.hostHeader },
  });
  await new Promise<void>((resolve, reject) => {
    ws.once("open", () => resolve());
    ws.once("error", reject);
  });
  const serverInfo = new Promise<ServerInfoPayload>((resolve, reject) => {
    const onMessage = (raw: WebSocket.RawData) => {
      const frame = JSON.parse(String(raw)) as {
        type?: string;
        message?: { type?: string; payload?: ServerInfoPayload };
      };
      if (
        frame.type === "session" &&
        frame.message?.type === "status" &&
        frame.message.payload?.status === "server_info"
      ) {
        ws.off("message", onMessage);
        resolve(frame.message.payload);
      } else if (frame.type === "hello.rejected") {
        ws.off("message", onMessage);
        reject(new Error(`Unexpected hello rejection: ${JSON.stringify(frame)}`));
      }
    };
    ws.on("message", onMessage);
    ws.once("close", (code, reason) =>
      reject(new Error(`Socket closed before server_info (${code}: ${reason.toString()})`)),
    );
  });
  let authPayload: { auth: { kind: "password"; password: string } } | Record<string, never> = {};
  if (params.password === undefined) {
    authPayload = { auth: { kind: "password", password: "worker-password" } };
  } else if (params.password !== "") {
    authPayload = { auth: { kind: "password", password: params.password } };
  }
  ws.send(
    JSON.stringify({
      type: "hello",
      protocolVersion: 1,
      clientId: params.clientId,
      clientType: params.clientType,
      ...authPayload,
      ...(params.sessionPermissions ? { sessionPermissions: params.sessionPermissions } : {}),
      ...(params.capabilities ? { capabilities: params.capabilities } : {}),
    }),
  );
  return { ws, serverInfo: await serverInfo };
}

function createFakeAdmissionClient(admit: () => Promise<PaseoAdmission>) {
  let nextState = Promise.withResolvers<PaseoWorkerSnapshot | null | undefined>();
  return {
    requestAgentConversations: async () => {
      throw new Error("unexpected");
    },
    admit,
    bridgeTarget: ({ target }: PaseoAdmission) => ({
      ...target,
      workerCaFile: "unused",
      clientCertFile: "unused",
      clientKeyFile: "unused",
    }),
    async *watchWorkerStates(signal: AbortSignal) {
      const abort = () => nextState.resolve(undefined);
      signal.addEventListener("abort", abort, { once: true });
      try {
        while (!signal.aborted) {
          const state = await nextState.promise;
          if (state === undefined) return;
          nextState = Promise.withResolvers<PaseoWorkerSnapshot | null | undefined>();
          yield state;
        }
      } finally {
        signal.removeEventListener("abort", abort);
      }
    },
    purgedWorkers: async () => ({ version: { epoch: 1, sequence: 1 }, workerIds: [] }),
  };
}

test("worker hello warms native catalogs only for interactive clients with clipped daemon.read and binds authority to host.signal", async () => {
  const root = await createTempDir("paseo-ws-worker-warmup-", { cleanup: "manual" });
  const workerId = "ctr-00000000000a";
  const admissionData: PaseoAdmission = {
    workerId,
    version: { epoch: 1, sequence: 1 },
    revision: 1,
    serverId: "srv_00000000000a",
    target: { url: "wss://worker.test/v1/process", tlsServerName: "worker.test", podUid: "pod-a" },
    workerProviders: ["omp", "codex"],
    permissions: ["daemon.read", "workspace.read"],
  };
  const hosts = new CentralWorkerHosts(
    createFakeAdmissionClient(async () => admissionData),
    root,
    pino({ level: "silent" }),
  );
  const httpServer = createServer();
  const { wsServer, dispose } = createTestServer(httpServer, hosts);
  const sockets: WebSocket[] = [];
  const unhandled: unknown[] = [];
  const onUnhandled = (reason: unknown) => unhandled.push(reason);
  process.on("unhandledRejection", onUnhandled);
  try {
    await new Promise<void>((resolve) => httpServer.listen(0, "127.0.0.1", resolve));
    const { port } = httpServer.address() as AddressInfo;

    // Pre-retain the Host so we can install a spy on its runtime before clients connect.
    const admitted = await hosts.admit("a.test", "worker-password", new AbortController().signal);
    const { host } = admitted;
    const runtime = host.getWorkerRuntime()!;
    const calls: Array<{ hasRead: boolean; signal: AbortSignal }> = [];
    let activeGate = Promise.withResolvers<void>();
    const warmSpy = vi
      .spyOn(runtime, "warmUpNativeProviderCatalogs")
      .mockImplementation(async () => {
        const authority = workerAdmission.getStore();
        expect(authority?.host).toBe(host);
        calls.push({
          hasRead: authority!.hasPermission("daemon.read"),
          signal: authority!.signal,
        });
        await activeGate.promise;
      });

    // 1. CLI client (like ops-runtime) with daemon.read must NOT trigger warmup.
    const cli = await connectAndHello({
      port,
      hostHeader: "a.test",
      clientId: "ops-cli",
      clientType: "cli",
    });
    sockets.push(cli.ws);
    expect(cli.serverInfo.features?.providerSwitching).toBe(true);
    expect(warmSpy).not.toHaveBeenCalled();

    // 2. Interactive browser client whose sessionPermissions clip out daemon.read must NOT trigger warmup.
    const clipped = await connectAndHello({
      port,
      hostHeader: "a.test",
      clientId: "clipped-browser",
      clientType: "browser",
      sessionPermissions: ["workspace.read"],
    });
    sockets.push(clipped.ws);
    expect(warmSpy).not.toHaveBeenCalled();

    // 3. Interactive browser client with daemon.read triggers warmup; immediate disconnect does NOT abort host.signal.
    const browser = await connectAndHello({
      port,
      hostHeader: "a.test",
      clientId: "interactive-browser",
      clientType: "browser",
      sessionPermissions: ["daemon.read"],
    });
    sockets.push(browser.ws);
    await vi.waitFor(() => expect(calls).toHaveLength(1));
    expect(calls[0]!.hasRead).toBe(true);
    expect(calls[0]!.signal).toBe(host.signal);
    browser.ws.close();
    await new Promise<void>((resolve) => browser.ws.once("close", () => resolve()));
    expect(calls[0]!.signal.aborted).toBe(false);
    activeGate.resolve();

    // 4. resumeSession with clipped permissions strips daemon.read -> no warmup.
    const resumedClipped = await connectAndHello({
      port,
      hostHeader: "a.test",
      clientId: "interactive-browser",
      clientType: "browser",
      sessionPermissions: ["workspace.read"],
    });
    sockets.push(resumedClipped.ws);
    expect(calls).toHaveLength(1);

    // 5. resumeSession with daemon.read triggers warmup; Host retirement aborts authority.signal cleanly without unhandled rejection.
    activeGate = Promise.withResolvers<void>();
    warmSpy.mockImplementationOnce(async () => {
      const authority = workerAdmission.getStore()!;
      calls.push({ hasRead: authority.hasPermission("daemon.read"), signal: authority.signal });
      await new Promise<void>((_resolve, reject) => {
        authority.signal.addEventListener("abort", () => reject(new Error("aborted")), {
          once: true,
        });
      });
    });
    const resumedOk = await connectAndHello({
      port,
      hostHeader: "a.test",
      clientId: "interactive-browser",
      clientType: "mobile",
      sessionPermissions: ["daemon.read"],
    });
    sockets.push(resumedOk.ws);
    await vi.waitFor(() => expect(calls).toHaveLength(2));
    expect(calls[1]!.hasRead).toBe(true);
    host.stopAccepting("retired");
    expect(calls[1]!.signal.aborted).toBe(true);
    await new Promise((resolve) => setTimeout(resolve, 25));
    expect(unhandled).toEqual([]);

    admitted.release();
  } finally {
    process.off("unhandledRejection", onUnhandled);
    for (const socket of sockets) {
      socket.terminate();
    }
    await wsServer.close();
    await hosts.close();
    dispose();
    await new Promise<void>((resolve) => httpServer.close(() => resolve()));
    await removeTempDir(root);
  }
});

test("worker server_info enforces exact feature allowlist, negotiates deflate-raw frameCodecs, and supports evolvableHelloRejection", async () => {
  const root = await createTempDir("paseo-ws-worker-features-", { cleanup: "manual" });
  let admissionHandler: () => Promise<PaseoAdmission> = async () => ({
    workerId: "ctr-00000000000b",
    version: { epoch: 1, sequence: 1 },
    revision: 1,
    serverId: "srv_00000000000b",
    target: { url: "wss://worker.test/v1/process", tlsServerName: "worker.test", podUid: "pod-b" },
    workerProviders: ["codex", "omp"],
    terminalUrl: "https://worker.test:4602/v1/terminal",
    workerSkillsVersion: "1",
    permissions: ["daemon.read", "workspace.read", "workspace.write"],
  });
  const hosts = new CentralWorkerHosts(
    createFakeAdmissionClient(() => admissionHandler()),
    root,
    pino({ level: "silent" }),
  );
  const httpServer = createServer();
  const { wsServer, dispose } = createTestServer(httpServer, hosts);
  const sockets: WebSocket[] = [];
  try {
    await new Promise<void>((resolve) => httpServer.listen(0, "127.0.0.1", resolve));
    const { port } = httpServer.address() as AddressInfo;

    // 1. Verify exact Worker feature allowlist & deflate-raw frameCodecs negotiation.
    const { ws, serverInfo } = await connectAndHello({
      port,
      hostHeader: "b.test",
      clientId: "feature-check",
      clientType: "browser",
      capabilities: {
        [CLIENT_CAPS.binaryChunkingV1]: true,
        [CLIENT_CAPS.frameCodecs]: ["deflate-raw"],
      },
    });
    sockets.push(ws);

    const features = serverInfo.features ?? {};
    expect(features).toMatchObject({
      agentProfiles: true,
      binaryChunkingV1: true,
      frameCodecs: ["deflate-raw"],
      ownedSubscriptions: true,
      explicitEventSubscriptions: true,
      stableProjectIdentity: true,
      workspaceSortTimes: true,
      directorySync: true,
      backgroundWorkspaces: true,
      backgroundAgents: true,
      providerShownModels: true,
      uploadedImageAttachments: true,
      creationLifecycle: true,
      agentRequestReceipts: true,
      nonAgentMessageQueue: true,
      agentMessageQueue: true,
      agentActiveTurnBehaviors: true,
      projectAdd: true,
      projectCreateDirectory: true,
      projectList: true,
      projectRemove: true,
      workspaceMultiplicity: true,
      workspacePinning: true,
      workspaceMarkUnread: true,
      workspaceArchiveUndo: true,
      workspaceArchiveList: true,
      archiveHeads: true,
      archivedAgentsFilter: true,
      unarchiveAgent: true,
      workspaceRecovery: true,
      agentHistorySearch: true,
      agentTimelinePromptIndex: true,
      rewind: true,
      timelineRewindOperations: true,
      providerSubagents: true,
      projectedSubagentTimeline: true,
      providerSubagentNesting: true,
      providerSubagentArchive: true,
      agentBackgroundWork: true,
      agentBackgroundWorkStop: true,
      agentConfigApply: true,
      providerOptionControls: true,
      providersSnapshot: true,
      entityMetadata: true,
      networkTunnel: false,
      workspaceTerminals: true,
      terminalCollection: true,
      "terminal-restore-modes": true,
      "terminal-input-mode-replay": true,
      "terminal-size-ownership": true,
      "terminal-palette-ownership": true,
      "terminal-grapheme-widths": true,
      skillManagement: true,
      providerSwitching: true,
    });

    // Retired custom-client flags MUST NOT be emitted.
    for (const retired of ["browserHosting", "workerBrowserHosting", "workerOrchestration"]) {
      expect(features).not.toHaveProperty(retired);
    }

    // Unadapted v0.22.2 features MUST NOT be emitted.
    for (const unadapted of [
      "daemonToolsConfig",
<<<<<<< HEAD
      "providerSwitching",
=======
      "uploadedImageAttachments",
>>>>>>> 954dee9f5 (feat(central): support Codex <-> OMP providerSwitching on Worker Logical Hosts)
      "projectlessWorkspaces",
      "workspaceArchiveWarnings",
      "mcpServer",
      "mcpServerOAuth",
      "daemonPasswordManagement",
      "connectedClients",
      "workspaceScriptTunnels",
      "routedNetworkTunnel",
      "pluginRequired",
      "plugins",
      "pluginManagement",
      "toolPolicyEvaluation",
      "discoveryQuery",
    ]) {
      expect(features).not.toHaveProperty(unadapted);
    }

    // Verify compressed frame round-trip over deflate-raw after server_info.
    const receivedFrames: string[] = [];
    const clientTransport = new FrameTransport({
      frameBytes: 1024 * 1024,
      send: (frame) => {
        ws.send(frame);
      },
      deliver: (frame) => {
        receivedFrames.push(
          typeof frame === "string" ? frame : Buffer.from(frame).toString("utf8"),
        );
      },
    });
    clientTransport.enabled = true;
    clientTransport.codec = createNodeDeflateRawCodec();
    ws.on("message", (raw) => {
      let frame: string | Buffer;
      if (typeof raw === "string" || Buffer.isBuffer(raw)) {
        frame = raw;
      } else {
        frame = Buffer.from(raw as ArrayBuffer);
      }
      clientTransport.receive(frame);
    });
    await clientTransport.send(
      JSON.stringify({
        type: "session",
        message: { type: "get_daemon_config_request", requestId: "cfg-1" },
      }),
    );
    await vi.waitFor(() =>
      expect(
        receivedFrames.some((frame) => {
          const parsed = JSON.parse(frame) as {
            message?: { type?: string; payload?: { requestId?: string } };
          };
          return (
            parsed.message?.type === "get_daemon_config_response" &&
            parsed.message.payload?.requestId === "cfg-1"
          );
        }),
      ).toBe(true),
    );
    clientTransport.close();

    // 2. Verify evolvableHelloRejection for missing password and wrong password.
    const expectHelloRejection = async (helloPayload: Record<string, unknown>) => {
      const sock = new WebSocket(`ws://127.0.0.1:${port}/ws`, {
        headers: { Host: "b.test" },
      });
      sockets.push(sock);
      await new Promise<void>((resolve, reject) => {
        sock.once("open", () => resolve());
        sock.once("error", reject);
      });
      const frames: unknown[] = [];
      sock.on("message", (raw) => frames.push(JSON.parse(String(raw))));
      const closed = new Promise<{ code: number; reason: string }>((resolve) => {
        sock.once("close", (code, reason) => resolve({ code, reason: reason.toString() }));
      });
      sock.send(JSON.stringify(helloPayload));
      return { frames, closed: await closed };
    };

    const missingPassword = await expectHelloRejection({
      type: "hello",
      protocolVersion: 1,
      clientId: "no-pass",
      clientType: "browser",
      capabilities: { [CLIENT_CAPS.evolvableHelloRejection]: true },
    });
    expect(missingPassword.frames).toContainEqual({
      type: "hello.rejected",
      reason: "password_required",
      accepts: ["password"],
    });
    expect(missingPassword.closed.code).toBe(4401);

    admissionHandler = async () => {
      throw new AdmissionError("invalid_credentials", "bad password");
    };
    const badPassword = await expectHelloRejection({
      type: "hello",
      protocolVersion: 1,
      clientId: "bad-pass",
      clientType: "browser",
      auth: { kind: "password", password: "wrong" },
      capabilities: { [CLIENT_CAPS.evolvableHelloRejection]: true },
    });
    expect(badPassword.frames).toContainEqual({
      type: "hello.rejected",
      reason: "incorrect_password",
      accepts: ["password"],
    });
    expect(badPassword.closed.code).toBe(4401);

    // 3. Verify 1013 close reasons for worker_released, target_changed, incompatible_admission_protocol, unavailable.
    for (const [code, expectedReason] of [
      ["worker_released", /Worker is released/],
      ["target_changed", /Worker connection changed/],
      ["incompatible_admission_protocol", /admission protocol is incompatible/],
      ["service_unavailable", /Worker is unavailable/],
    ] as const) {
      admissionHandler = async () => {
        throw new AdmissionError(code, "admission failure");
      };
      const result = await expectHelloRejection({
        type: "hello",
        protocolVersion: 1,
        clientId: `err-${code}`,
        clientType: "browser",
        auth: { kind: "password", password: "pw" },
        capabilities: { [CLIENT_CAPS.evolvableHelloRejection]: true },
      });
      expect(result.frames).toEqual([]);
      expect(result.closed.code).toBe(1013);
      expect(result.closed.reason).toMatch(expectedReason);
    }
  } finally {
    for (const socket of sockets) {
      socket.terminate();
    }
    await wsServer.close();
    await hosts.close();
    dispose();
    await new Promise<void>((resolve) => httpServer.close(() => resolve()));
    await removeTempDir(root);
  }
});

test("logs unexpected Worker hello admission failures without leaking credentials", async () => {
  const root = await createTempDir("paseo-worker-hello-error-log-");
  const errorLogs: Array<{ bindings: Record<string, unknown>; msg: string }> = [];
  const baseLogger = pino({ level: "silent" });
  const captureLogger = {
    child(bindings: Record<string, unknown>) {
      const child = baseLogger.child(bindings);
      const origError = child.error.bind(child);
      child.error = ((obj: unknown, msg?: string, ...args: unknown[]) => {
        errorLogs.push({
          bindings: typeof obj === "object" && obj !== null ? (obj as Record<string, unknown>) : {},
          msg: typeof msg === "string" ? msg : String(obj),
        });
        return origError(obj as never, msg as never, ...(args as never[]));
      }) as typeof child.error;
      return child;
    },
  };
  const logger = Object.assign(Object.create(baseLogger), captureLogger) as pino.Logger;

  const hosts = new CentralWorkerHosts(
    createFakeAdmissionClient(async () => {
      throw new Error('Invalid persisted config: providers: Unrecognized key: "omp"');
    }),
    root,
    baseLogger,
  );
  const httpServer = createServer();
  const { wsServer, dispose } = createTestServer(httpServer, hosts, logger);
  const sockets: WebSocket[] = [];
  try {
    await new Promise<void>((resolve) => httpServer.listen(0, "127.0.0.1", () => resolve()));
    const { port } = httpServer.address() as AddressInfo;

    const sock = new WebSocket(`ws://127.0.0.1:${port}/ws`, {
      headers: { Host: "worker-bad-cfg.test" },
    });
    sockets.push(sock);
    await new Promise<void>((resolve, reject) => {
      sock.once("open", () => resolve());
      sock.once("error", reject);
    });
    const closed = new Promise<{ code: number; reason: string }>((resolve) => {
      sock.once("close", (code, reason) => resolve({ code, reason: reason.toString() }));
    });
    sock.send(
      JSON.stringify({
        type: "hello",
        protocolVersion: 1,
        clientId: "bad-cfg-client",
        clientType: "browser",
        auth: { kind: "password", password: "super-secret-password" },
        capabilities: { [CLIENT_CAPS.evolvableHelloRejection]: true },
      }),
    );

    const result = await closed;
    expect(result.code).toBe(1013);
    expect(result.reason).toBe("Worker is unavailable. Try again shortly.");
    expect(errorLogs).toHaveLength(1);
    expect(errorLogs[0]?.msg).toBe("Failed to admit Worker hello");
    expect(errorLogs[0]?.bindings.host).toBe("worker-bad-cfg.test");
    expect(String((errorLogs[0]?.bindings.err as Error | undefined)?.message)).toContain(
      "Unrecognized key",
    );
    expect(JSON.stringify(errorLogs)).not.toContain("super-secret-password");
  } finally {
    for (const socket of sockets) {
      socket.terminate();
    }
    await wsServer.close();
    await hosts.close();
    dispose();
    await new Promise<void>((resolve) => httpServer.close(() => resolve()));
    await removeTempDir(root);
  }
});

test("Worker Clone RPC uses its admitted Pod and registers only successful GitHub clones", async () => {
  const root = await createTempDir("paseo-ws-worker-clone-", { cleanup: "manual" });
  const admissionData: PaseoAdmission = {
    workerId: "ctr-00000000000d",
    version: { epoch: 1, sequence: 1 },
    revision: 1,
    serverId: "srv_00000000000d",
    target: { url: "wss://worker.test/v1/process", tlsServerName: "worker.test", podUid: "pod-d" },
    workerProviders: ["codex"],
    permissions: ["daemon.read", "workspace.read", "workspace.manage"],
  };
  const hosts = new CentralWorkerHosts(
    createFakeAdmissionClient(async () => admissionData),
    root,
    pino({ level: "silent" }),
  );
  const httpServer = createServer();
  const { wsServer, dispose } = createTestServer(httpServer, hosts);
  const sockets: WebSocket[] = [];
  const probe = vi
    .spyOn(workerWorkspaceReader, "probeWorkerWorkspaceGitCapabilities")
    .mockResolvedValue({ worktrees: false, diff: false, switchBranch: false, clone: true });
  const transport = vi
    .spyOn(workerWorkspaceReader, "requestWorkerWorkspaceGit")
    .mockRejectedValue(new Error("unexpected Git operation"));
  try {
    await new Promise<void>((resolve) => httpServer.listen(0, "127.0.0.1", resolve));
    const { port } = httpServer.address() as AddressInfo;
    const admitted = await hosts.admit("d.test", "worker-password", new AbortController().signal);
    try {
      const { ws, serverInfo } = await connectAndHello({
        port,
        hostHeader: "d.test",
        clientId: "clone-client",
        clientType: "cli",
      });
      sockets.push(ws);
      expect(serverInfo.features?.projectGithubClone).toBe(true);
      expect(serverInfo.features).not.toHaveProperty("workspaceGithubRepositorySearch");
      expect(probe).toHaveBeenCalledWith(
        expect.objectContaining({ podUid: "pod-d" }),
        expect.any(AbortSignal),
      );

      let sequence = 0;
      const clone = (repo: string, targetDirectory = "~", cloneProtocol?: "https" | "ssh") => {
        const { promise, resolve, reject } =
          Promise.withResolvers<ProjectGithubCloneResponse["payload"]>();
        const requestId = `clone-${++sequence}`;
        const listener = (raw: WebSocket.RawData) => {
          const { message } = JSON.parse(String(raw));
          if (message?.payload?.requestId !== requestId) return;
          ws.off("message", listener);
          if (message.type !== "project.github.clone.response")
            reject(new Error(JSON.stringify(message)));
          else resolve(message.payload);
        };
        ws.on("message", listener);
        ws.send(
          JSON.stringify({
            type: "session",
            message: {
              type: "project.github.clone.request",
              requestId,
              repo,
              targetDirectory,
              cloneProtocol,
            },
          }),
        );
        return promise;
      };

      for (const [repo, cwd, protocol] of [
        ["https://fake-secret@github.com/example/repo.git", "~", undefined],
        ["https://example.invalid/example/repo.git", "~", undefined],
        ["example/.git.git", "~", undefined],
        ["example/.paseo-worktrees.git", "~", undefined],
        ["example/repo", "~/../outside", undefined],
        ["example/repo", "~", "ssh"],
      ] as const) {
        const rejected = await clone(repo, cwd, protocol);
        expect(rejected.project).toBeNull();
        expect(rejected.error).toBeTruthy();
        expect(JSON.stringify(rejected)).not.toContain("fake-secret");
      }
      expect(transport).not.toHaveBeenCalled();
      expect(await admitted.host.projects.list()).toEqual([]);

      transport.mockRejectedValueOnce(
        new workerWorkspaceReader.WorkerWorkspaceReadError(400, undefined, {
          gitErrorCode: "destination_exists",
        }),
      );
      const conflict = await clone("example/repo");
      expect(conflict.project).toBeNull();
      expect(conflict.error).toContain("/workspace/repo");
      transport.mockResolvedValueOnce({ isGit: true, repoRoot: "/workspace/unexpected" });
      expect((await clone("example/repo")).project).toBeNull();
      expect(await admitted.host.projects.list()).toEqual([]);

      transport.mockResolvedValueOnce({ isGit: true, repoRoot: "/workspace/team/.github" });
      const cloned = await clone("git@github.com:example/.github.git", "~/team");
      expect(cloned).toMatchObject({
        repo: "example/.github",
        checkoutPath: "/workspace/team/.github",
        error: null,
        project: { projectRootPath: "/workspace/team/.github", projectKind: "git" },
      });
      expect(transport).toHaveBeenLastCalledWith(
        expect.objectContaining({ podUid: "pod-d" }),
        {
          operation: "clone",
          cwd: "/workspace/team",
          url: "https://github.com/example/.github.git",
        },
        admitted.host.signal,
      );

      transport.mockResolvedValueOnce({ isGit: true, repoRoot: "/workspace/repo" });
      expect(await clone("example/repo", "~", "https")).toMatchObject({
        error: null,
        project: { projectRootPath: "/workspace/repo", projectKind: "git" },
      });
      transport.mockResolvedValueOnce({ isGit: true, repoRoot: "/workspace/other" });
      expect(await clone("https://github.com/example/other/")).toMatchObject({
        error: null,
        project: { projectRootPath: "/workspace/other", projectKind: "git" },
      });
      expect(transport.mock.lastCall?.[1]).toMatchObject({
        url: "https://github.com/example/other.git",
      });
      expect(await admitted.host.projects.list()).toEqual(
        expect.arrayContaining([
          expect.objectContaining({ rootPath: "/workspace/repo", kind: "git" }),
          expect.objectContaining({ rootPath: "/workspace/team/.github", kind: "git" }),
          expect.objectContaining({ rootPath: "/workspace/other", kind: "git" }),
        ]),
      );

      const organization = admitted.host.workspaceOrganization!;
      const withProjectRecords = organization.withProjectRecords;
      const registration = Promise.withResolvers<unknown>();
      const queued = vi
        .spyOn(organization, "withProjectRecords")
        .mockImplementationOnce((operation, ...args) => {
          const pending = withProjectRecords(operation, ...args);
          admitted.host.stopAccepting("test retirement before registration");
          void pending.then(registration.resolve, registration.resolve);
          return pending;
        });
      try {
        transport.mockResolvedValueOnce({ isGit: true, repoRoot: "/workspace/retired" });
        ws.send(
          JSON.stringify({
            type: "session",
            message: {
              type: "project.github.clone.request",
              requestId: "clone-retired",
              repo: "example/retired",
              targetDirectory: "~",
            },
          }),
        );
        expect(await registration.promise).toMatchObject({
          message: "Worker generation was retired",
        });
        expect(
          (await admitted.host.projects.list()).some((p) => p.rootPath === "/workspace/retired"),
        ).toBe(false);
      } finally {
        queued.mockRestore();
      }
    } finally {
      admitted.release();
    }
  } finally {
    probe.mockRestore();
    transport.mockRestore();
    for (const socket of sockets) socket.terminate();
    await wsServer.close();
    await hosts.close();
    dispose();
    await new Promise<void>((resolve) => httpServer.close(() => resolve()));
    await removeTempDir(root);
  }
});

test("worker server_info advertises diffSubscription, checkoutDiffAll, and checkoutRefresh only when diffAvailable is true", async () => {
  const root = await createTempDir("paseo-ws-worker-diff-features-", { cleanup: "manual" });
  const admissionData: PaseoAdmission = {
    workerId: "ctr-00000000000c",
    version: { epoch: 1, sequence: 1 },
    revision: 1,
    serverId: "srv_00000000000c",
    target: { url: "wss://worker.test/v1/process", tlsServerName: "worker.test", podUid: "pod-c" },
    workerProviders: ["codex"],
    permissions: ["daemon.read", "workspace.read", "workspace.write"],
  };
  const hosts = new CentralWorkerHosts(
    createFakeAdmissionClient(async () => admissionData),
    root,
    pino({ level: "silent" }),
  );
  const httpServer = createServer();
  const { wsServer, dispose } = createTestServer(httpServer, hosts);
  const sockets: WebSocket[] = [];
  try {
    await new Promise<void>((resolve) => httpServer.listen(0, "127.0.0.1", resolve));
    const { port } = httpServer.address() as AddressInfo;

    const admitted = await hosts.admit("c.test", "worker-password", new AbortController().signal);
    const workspaceGit = admitted.host.workspaceGit!;
    const probeSpy = vi.spyOn(workspaceGit, "probeCapabilities").mockImplementation(async () => {
      workspaceGit.existingWorktreesAvailable = true;
      workspaceGit.diffAvailable = false;
      workspaceGit.switchBranchAvailable = false;
    });

    // Legacy Worker: worktrees=true, diff=false -> omit diffSubscription, checkoutDiffAll, checkoutRefresh.
    const legacyClient = await connectAndHello({
      port,
      hostHeader: "c.test",
      clientId: "legacy-check",
      clientType: "browser",
    });
    sockets.push(legacyClient.ws);
    expect(legacyClient.serverInfo.features?.checkoutWorktreeList).toBe(true);
    expect(legacyClient.serverInfo.features).not.toHaveProperty("diffSubscription");
    expect(legacyClient.serverInfo.features).not.toHaveProperty("checkoutDiffAll");
    expect(legacyClient.serverInfo.features).not.toHaveProperty("checkoutRefresh");
    expect(legacyClient.serverInfo.features).not.toHaveProperty("projectGithubClone");

    // Modern Worker advertises only its supported Git capabilities.
    probeSpy.mockImplementation(async () => {
      workspaceGit.existingWorktreesAvailable = true;
      workspaceGit.diffAvailable = true;
      workspaceGit.switchBranchAvailable = true;
      workspaceGit.cloneAvailable = true;
    });
    const modernClient = await connectAndHello({
      port,
      hostHeader: "c.test",
      clientId: "modern-check",
      clientType: "browser",
    });
    sockets.push(modernClient.ws);
    expect(modernClient.serverInfo.features).toMatchObject({
      checkoutWorktreeList: true,
      diffSubscription: true,
      checkoutDiffAll: true,
      checkoutRefresh: true,
      projectGithubClone: true,
    });

    admitted.release();
  } finally {
    for (const socket of sockets) {
      socket.terminate();
    }
    await wsServer.close();
    await hosts.close();
    dispose();
    await new Promise<void>((resolve) => httpServer.close(() => resolve()));
    await removeTempDir(root);
  }
});

test("omits uploadedImageAttachments when Worker Host has no image-capable native provider", async () => {
  const root = await createTempDir("paseo-ws-worker-no-image-provider-", { cleanup: "manual" });
  const admissionData: PaseoAdmission = {
    workerId: "ctr-00000000000e",
    version: { epoch: 1, sequence: 1 },
    revision: 1,
    serverId: "srv_00000000000e",
    target: { url: "wss://worker.test/v1/process", tlsServerName: "worker.test", podUid: "pod-e" },
    workerProviders: [] as unknown as PaseoAdmission["workerProviders"],
    permissions: ["daemon.read", "workspace.read", "workspace.write"],
  };
  const hosts = new CentralWorkerHosts(
    createFakeAdmissionClient(async () => admissionData),
    root,
    pino({ level: "silent" }),
  );
  const httpServer = createServer();
  const { wsServer, dispose } = createTestServer(httpServer, hosts);
  const sockets: WebSocket[] = [];
  try {
    await new Promise<void>((resolve) => httpServer.listen(0, "127.0.0.1", resolve));
    const { port } = httpServer.address() as AddressInfo;
    const { ws, serverInfo } = await connectAndHello({
      port,
      hostHeader: "e.test",
      clientId: "no-image-provider-client",
      clientType: "browser",
    });
    sockets.push(ws);
    expect(serverInfo.features).not.toHaveProperty("uploadedImageAttachments");
  } finally {
    for (const socket of sockets) {
      socket.terminate();
    }
    await wsServer.close();
    await hosts.close();
    dispose();
    await new Promise<void>((resolve) => httpServer.close(() => resolve()));
    await removeTempDir(root);
  }
});

test("worker server_info advertises providerSwitching only when both codex and omp are installed", async () => {
  const root = await createTempDir("paseo-ws-worker-provider-switch-flag-", { cleanup: "manual" });
  const admissionsByHost: Record<string, PaseoAdmission> = {
    "both.test": {
      workerId: "ctr-00000000001a",
      version: { epoch: 1, sequence: 1 },
      revision: 1,
      serverId: "srv_00000000001a",
      target: { url: "wss://both.test/v1/process", tlsServerName: "both.test", podUid: "pod-both" },
      workerProviders: ["codex", "omp"],
      permissions: ["daemon.read", "workspace.read", "workspace.write"],
    },
    "codex-only.test": {
      workerId: "ctr-00000000001b",
      version: { epoch: 1, sequence: 1 },
      revision: 1,
      serverId: "srv_00000000001b",
      target: {
        url: "wss://codex-only.test/v1/process",
        tlsServerName: "codex-only.test",
        podUid: "pod-codex",
      },
      workerProviders: ["codex"],
      permissions: ["daemon.read", "workspace.read", "workspace.write"],
    },
    "omp-only.test": {
      workerId: "ctr-00000000001c",
      version: { epoch: 1, sequence: 1 },
      revision: 1,
      serverId: "srv_00000000001c",
      target: {
        url: "wss://omp-only.test/v1/process",
        tlsServerName: "omp-only.test",
        podUid: "pod-omp",
      },
      workerProviders: ["omp"],
      conversationsAvailable: true,
      permissions: ["daemon.read", "workspace.read", "workspace.write"],
    },
  };
  let nextHost = "both.test";
  const hosts = new CentralWorkerHosts(
    createFakeAdmissionClient(async () => admissionsByHost[nextHost]!),
    root,
    pino({ level: "silent" }),
  );
  const httpServer = createServer();
  const { wsServer, dispose } = createTestServer(httpServer, hosts);
  const sockets: WebSocket[] = [];
  try {
    await new Promise<void>((resolve) => httpServer.listen(0, "127.0.0.1", resolve));
    const { port } = httpServer.address() as AddressInfo;

    nextHost = "both.test";
    const both = await connectAndHello({
      port,
      hostHeader: "both.test",
      clientId: "client-both",
      clientType: "cli",
    });
    sockets.push(both.ws);
    expect(both.serverInfo.features?.providerSwitching).toBe(true);
    expect(both.serverInfo.features?.uploadedImageAttachments).toBe(true);

    nextHost = "codex-only.test";
    const codexOnly = await connectAndHello({
      port,
      hostHeader: "codex-only.test",
      clientId: "client-codex",
      clientType: "cli",
    });
    sockets.push(codexOnly.ws);
    expect(codexOnly.serverInfo.features).not.toHaveProperty("providerSwitching");
    expect(codexOnly.serverInfo.features?.uploadedImageAttachments).toBe(true);

    nextHost = "omp-only.test";
    const ompOnly = await connectAndHello({
      port,
      hostHeader: "omp-only.test",
      clientId: "client-omp",
      clientType: "cli",
    });
    sockets.push(ompOnly.ws);
    expect(ompOnly.serverInfo.features).not.toHaveProperty("providerSwitching");
    expect(ompOnly.serverInfo.features?.uploadedImageAttachments).toBe(true);
  } finally {
    for (const socket of sockets) socket.terminate();
    await wsServer.close();
    await hosts.close();
    dispose();
    await new Promise<void>((resolve) => httpServer.close(() => resolve()));
    await removeTempDir(root);
  }
});
