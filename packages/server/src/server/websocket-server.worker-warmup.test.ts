import { createServer, type Server as HTTPServer } from "node:http";
import type { AddressInfo } from "node:net";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

import type { DaemonPermission } from "@getpaseo/protocol/messages";
import pino from "pino";
import { expect, test, vi } from "vitest";
import { WebSocket } from "ws";

import type { AgentManager } from "./agent/agent-manager.js";
import type { AgentStorage } from "./agent/agent-storage.js";
import type { CheckoutDiffManager } from "./checkout-diff-manager.js";
import type { DaemonConfigStore } from "./daemon-config-store.js";
import type { DownloadTokenStore } from "./file-download/token-store.js";
import { CentralWorkerHosts } from "./logical-hosts.js";
import {
  workerAdmission,
  type PaseoAdmission,
  type PaseoWorkerSnapshot,
} from "./paseo-admission.js";
import type { ScheduleService } from "./schedule/service.js";
import { createStub } from "./test-utils/class-mocks.js";
import { createProviderSnapshotManagerStub } from "./test-utils/session-stubs.js";
import { VoiceAssistantWebSocketServer } from "./websocket-server.js";
import type { WorkspaceAutoName } from "./workspace-auto-name.js";
import { createWorkspaceRuntimeStore } from "./workspace-runtime-store/index.js";

function createTestServer(httpServer: HTTPServer, logicalHosts: CentralWorkerHosts) {
  const logger = pino({ level: "silent" });
  const agentManager = {
    setAgentAttentionCallback() {},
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
  return new VoiceAssistantWebSocketServer(
    httpServer,
    logger,
    "srv-central",
    createStub<AgentManager>(agentManager),
    createStub<AgentStorage>({}),
    createStub<DownloadTokenStore>({}),
    "/tmp/paseo-worker-warmup-ws-test",
    createStub<DaemonConfigStore>(daemonConfigStore),
    null,
    { allowedOrigins: new Set(["*"]), logicalHosts },
    createStub<WorkspaceAutoName>({
      scheduleForWorktree: () => {},
      scheduleForDirectory: () => {},
    }),
    createWorkspaceRuntimeStore(),
    undefined,
    undefined,
    undefined,
    undefined,
    "0.18.2-test",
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
      dispose: () => {},
    }),
    undefined,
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
}

async function connectAndHello(params: {
  port: number;
  hostHeader: string;
  clientId: string;
  clientType: "browser" | "mobile" | "cli";
  sessionPermissions?: DaemonPermission[];
}): Promise<WebSocket> {
  const ws = new WebSocket(`ws://127.0.0.1:${params.port}/ws`, {
    headers: { Host: params.hostHeader },
  });
  await new Promise<void>((resolve, reject) => {
    ws.once("open", () => resolve());
    ws.once("error", reject);
  });
  const serverInfo = new Promise<void>((resolve, reject) => {
    const onMessage = (raw: WebSocket.RawData) => {
      const frame = JSON.parse(String(raw)) as {
        type?: string;
        message?: { type?: string; payload?: { status?: string } };
      };
      if (
        frame.type === "session" &&
        frame.message?.type === "status" &&
        frame.message.payload?.status === "server_info"
      ) {
        ws.off("message", onMessage);
        resolve();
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
  ws.send(
    JSON.stringify({
      type: "hello",
      protocolVersion: 1,
      clientId: params.clientId,
      clientType: params.clientType,
      auth: { kind: "password", password: "worker-password" },
      ...(params.sessionPermissions ? { sessionPermissions: params.sessionPermissions } : {}),
    }),
  );
  await serverInfo;
  return ws;
}

test("worker hello warms native catalogs only for interactive clients with clipped daemon.read and binds authority to host.signal", async () => {
  const root = await mkdtemp(join(tmpdir(), "paseo-ws-worker-warmup-"));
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
  let nextState = Promise.withResolvers<PaseoWorkerSnapshot | null | undefined>();
  const hosts = new CentralWorkerHosts(
    {
      requestAgentConversations: async () => {
        throw new Error("unexpected");
      },
      admit: async () => admissionData,
      bridgeTarget: ({ target }) => ({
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
    },
    root,
    pino({ level: "silent" }),
  );
  const httpServer = createServer();
  const wsServer = createTestServer(httpServer, hosts);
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
    const cliWs = await connectAndHello({
      port,
      hostHeader: "a.test",
      clientId: "ops-cli",
      clientType: "cli",
    });
    sockets.push(cliWs);
    expect(warmSpy).not.toHaveBeenCalled();

    // 2. Interactive browser client whose sessionPermissions clip out daemon.read must NOT trigger warmup.
    const clippedWs = await connectAndHello({
      port,
      hostHeader: "a.test",
      clientId: "clipped-browser",
      clientType: "browser",
      sessionPermissions: ["workspace.read"],
    });
    sockets.push(clippedWs);
    expect(warmSpy).not.toHaveBeenCalled();

    // 3. Interactive browser client with daemon.read triggers warmup; immediate disconnect does NOT abort host.signal.
    const browserWs = await connectAndHello({
      port,
      hostHeader: "a.test",
      clientId: "interactive-browser",
      clientType: "browser",
      sessionPermissions: ["daemon.read"],
    });
    sockets.push(browserWs);
    await vi.waitFor(() => expect(calls).toHaveLength(1));
    expect(calls[0]!.hasRead).toBe(true);
    expect(calls[0]!.signal).toBe(host.signal);
    browserWs.close();
    await new Promise<void>((resolve) => browserWs.once("close", () => resolve()));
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
    sockets.push(resumedClipped);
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
    sockets.push(resumedOk);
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
    wsServer.close();
    await hosts.close();
    await new Promise<void>((resolve) => httpServer.close(() => resolve()));
    await rm(root, { recursive: true, force: true });
  }
});
