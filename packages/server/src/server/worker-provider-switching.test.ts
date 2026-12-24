import { randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { CLIENT_CAPS } from "@getpaseo/protocol/client-capabilities";
import type { SessionInboundMessage, SessionOutboundMessage } from "@getpaseo/protocol/messages";
import pino from "pino";
import { describe, expect, test, vi } from "vitest";
import { createTempDir, removeTempDir } from "../test-utils/temp-dir.js";
import { WorkerRefreshScopeChangedError } from "./agent/agent-manager.js";
import type {
  AgentClient,
  AgentPersistenceHandle,
  AgentPromptInput,
  AgentProvider,
  AgentRunOptions,
  AgentRunResult,
  AgentSession,
  AgentSessionConfig,
  AgentSessionLaunchContext,
  AgentStreamEvent,
  ConversationRewindResult,
} from "./agent/agent-sdk-types.js";
import { renderProviderPromptText } from "./agent/provider-switch/index.js";
import { TimelineRewindSegmentBoundaryError } from "./agent/timeline/index.js";
import { AP_CONVERSATION_PROVIDER } from "./ap-conversations.js";
import { LogicalHost } from "./logical-hosts.js";
import { WorkerAuthority, workerAdmission, type PaseoAdmission } from "./paseo-admission.js";
import { Session } from "./session.js";
import { createPersistedWorkspaceRecord } from "./workspace-registry.js";
import {
  createTestCreationService,
  createTestProjectConfigResources,
} from "./test-utils/session-stubs.js";
import { WorkerBridgeStartError } from "./worker-bridge-process.js";
import { createWorkspaceRuntimeStore } from "./workspace-runtime-store/index.js";

const noPendingDelivery = () => false;

const WORKER_CAPABILITIES = {
  supportsStreaming: true,
  supportsSessionPersistence: true,
  supportsDynamicModes: false,
  supportsMcpServers: true,
  supportsReasoningStream: false,
  supportsToolInvocations: true,
  supportsNativePaseoTools: true,
  supportsRewindConversation: true,
  supportsRewindFiles: false,
  supportsRewindBoth: false,
} as const;

interface RecordedTurn {
  prompt: AgentPromptInput;
  renderedText: string;
  options?: AgentRunOptions;
  authority?: WorkerAuthority;
}

class FakeWorkerSession implements AgentSession {
  readonly id: string;
  readonly provider: AgentProvider;
  readonly capabilities = WORKER_CAPABILITIES;
  readonly receivedTurns: RecordedTurn[] = [];
  readonly launchContext: AgentSessionLaunchContext | undefined;
  closed = false;
  private readonly listeners = new Set<(event: AgentStreamEvent) => void>();
  private readonly persistence: AgentPersistenceHandle;
  private turnCount = 0;
  private activeTurnGate: PromiseWithResolvers<void> | null = null;
  private readonly onStartTurn?: (
    session: FakeWorkerSession,
    prompt: AgentPromptInput,
    options?: AgentRunOptions,
  ) => Promise<void> | void;

  constructor(params: {
    id: string;
    provider: AgentProvider;
    persistence: AgentPersistenceHandle;
    launchContext?: AgentSessionLaunchContext;
    onStartTurn?: (
      session: FakeWorkerSession,
      prompt: AgentPromptInput,
      options?: AgentRunOptions,
    ) => Promise<void> | void;
  }) {
    this.id = params.id;
    this.provider = params.provider;
    this.persistence = params.persistence;
    this.launchContext = params.launchContext;
    this.onStartTurn = params.onStartTurn;
  }

  emit(event: AgentStreamEvent): void {
    for (const listener of this.listeners) listener(event);
  }

  subscribe(listener: (event: AgentStreamEvent) => void): () => void {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }

  holdNextTurn(): PromiseWithResolvers<void> {
    this.activeTurnGate = Promise.withResolvers<void>();
    return this.activeTurnGate;
  }

  async startTurn(
    prompt: AgentPromptInput,
    options?: AgentRunOptions,
  ): Promise<{ turnId: string }> {
    this.receivedTurns.push({
      prompt,
      renderedText: renderProviderPromptText(prompt),
      options,
      authority: workerAdmission.getStore(),
    });
    if (this.onStartTurn) {
      await this.onStartTurn(this, prompt, options);
    }
    this.turnCount += 1;
    const turnId = `${this.provider}-turn-${this.turnCount}`;
    const providerMessageId = `${this.provider}-msg-${this.turnCount}`;
    const rendered = renderProviderPromptText(prompt);
    const gate = this.activeTurnGate;
    this.activeTurnGate = null;

    const finish = () => {
      if (options?.clientMessageId) {
        this.emit({
          type: "timeline",
          provider: this.provider,
          turnId,
          item: {
            type: "user_message",
            text: rendered,
            messageId: providerMessageId,
            clientMessageId: options.clientMessageId,
          },
        });
      }
      this.emit({
        type: "timeline",
        provider: this.provider,
        turnId,
        item: {
          type: "assistant_message",
          text: `${this.provider} reply ${this.turnCount}`,
        },
      });
      this.emit({
        type: "turn_completed",
        provider: this.provider,
        turnId,
      });
    };

    if (gate) {
      void gate.promise.then(finish);
    } else {
      queueMicrotask(finish);
    }
    return { turnId };
  }

  async run(prompt: AgentPromptInput, options?: AgentRunOptions): Promise<AgentRunResult> {
    await this.startTurn(prompt, options);
    return { sessionId: this.id, finalText: "", timeline: [] };
  }

  async *stream(
    prompt: AgentPromptInput,
    options?: AgentRunOptions,
  ): AsyncGenerator<AgentStreamEvent> {
    await this.startTurn(prompt, options);
    yield* [];
  }

  async *streamHistory(): AsyncGenerator<AgentStreamEvent> {}

  async getRuntimeInfo() {
    return { provider: this.provider, sessionId: this.id, model: `${this.provider}-model` };
  }

  async getAvailableModes() {
    return [];
  }

  async getCurrentMode() {
    return null;
  }

  async setMode() {}

  getPendingPermissions() {
    return [];
  }

  async respondToPermission() {}

  async interrupt() {
    this.activeTurnGate?.resolve();
  }

  async revertConversation(): Promise<ConversationRewindResult> {
    return { kind: "at_target" };
  }

  describePersistence(): AgentPersistenceHandle {
    return this.persistence;
  }

  async close(): Promise<void> {
    this.closed = true;
    this.activeTurnGate?.resolve();
  }
}

class FakeWorkerClient implements AgentClient {
  readonly provider: AgentProvider;
  readonly capabilities = WORKER_CAPABILITIES;
  readonly createdSessions: FakeWorkerSession[] = [];
  readonly resumedSessions: FakeWorkerSession[] = [];
  resumeCalls = 0;
  createCalls = 0;
  onCreateSession?: (
    config: AgentSessionConfig,
    launchContext?: AgentSessionLaunchContext,
  ) => Promise<void> | void;
  onResumeSession?: (
    handle: AgentPersistenceHandle,
    overrides?: Partial<AgentSessionConfig>,
  ) => Promise<void> | void;
  onStartTurn?: (
    session: FakeWorkerSession,
    prompt: AgentPromptInput,
    options?: AgentRunOptions,
  ) => Promise<void> | void;

  constructor(provider: AgentProvider) {
    this.provider = provider;
  }

  async isAvailable(): Promise<boolean> {
    return true;
  }

  async createSession(
    config: AgentSessionConfig,
    launchContext?: AgentSessionLaunchContext,
  ): Promise<AgentSession> {
    this.createCalls += 1;
    await this.onCreateSession?.(config, launchContext);
    const id = `${this.provider}-session-${this.createCalls}`;
    const persistence: AgentPersistenceHandle =
      this.provider === "omp"
        ? {
            provider: "omp",
            sessionId: id,
            nativeHandle: `/home/worker/.omp/agent/sessions/${id}.jsonl`,
          }
        : { provider: "codex", sessionId: id };
    const session = new FakeWorkerSession({
      id,
      provider: this.provider,
      persistence,
      launchContext,
      onStartTurn: (s, prompt, options) => this.onStartTurn?.(s, prompt, options),
    });
    this.createdSessions.push(session);
    return session;
  }

  async resumeSession(
    handle: AgentPersistenceHandle,
    overrides?: Partial<AgentSessionConfig>,
    launchContext?: AgentSessionLaunchContext,
  ): Promise<AgentSession> {
    this.resumeCalls += 1;
    await this.onResumeSession?.(handle, overrides);
    const session = new FakeWorkerSession({
      id: handle.sessionId,
      provider: this.provider,
      persistence: handle,
      launchContext,
      onStartTurn: (s, prompt, options) => this.onStartTurn?.(s, prompt, options),
    });
    this.resumedSessions.push(session);
    return session;
  }

  async listModels() {
    return [];
  }
}

interface WorkerHarnessOptions {
  root: string;
  providers?: PaseoAdmission["workerProviders"];
  podUid?: string;
  scope?: string;
  conversationsAvailable?: boolean;
}

async function createWorkerHarness(options: WorkerHarnessOptions) {
  const logger = pino({ level: "silent" });
  const scope = options.scope ?? "worker-switch-test";
  const providers = options.providers ?? ["codex", "omp"];
  const podUid = options.podUid ?? "pod-1";
  const host = new LogicalHost(
    { workerId: scope, scope, serverId: `srv_${scope}`, hostname: scope },
    options.root,
    logger,
    {
      providers,
      conversationsAvailable: options.conversationsAvailable,
      target: {
        url: "wss://worker.example.internal/v1/process",
        tlsServerName: "worker.example.internal",
        podUid,
        workerCaFile: "unused",
        clientCertFile: "unused",
        clientKeyFile: "unused",
      },
    },
  );
  const runtime = host.getWorkerRuntime()!;
  const codexClient = new FakeWorkerClient("codex");
  const ompClient = new FakeWorkerClient("omp");
  if (providers.includes("codex")) {
    runtime.agentManager.registerClient("codex", codexClient);
  }
  if (providers.includes("omp")) {
    runtime.agentManager.registerClient("omp", ompClient);
  }
  await host.start();

  const now = new Date().toISOString();
  const workspaceId = "wks_0000000000000099";
  const cwd = "/workspace/app";
  const existingWorkspace = await host.workspaces.get(workspaceId);
  if (!existingWorkspace) {
    await host.workspaces.upsert(
      createPersistedWorkspaceRecord({
        workspaceId,
        serverId: host.identity.serverId,
        projectId: "proj-worker",
        displayName: "Worker App",
        cwd,
        kind: "directory",
        createdAt: now,
        updatedAt: now,
      }),
    );
  }

  const authority = new WorkerAuthority(host, ["daemon.read", "workspace.read", "workspace.write"]);
  const messages: SessionOutboundMessage[] = [];
  const session = new Session({
    logicalHost: host,
    paseoHome: host.home,
    agentManager: runtime.agentManager,
    agentStorage: host.agents,
    agentMessages: runtime.agentMessages,
    messageReceipts: runtime.messageReceipts,
    providerSnapshotManager: runtime.providerSnapshotManager,
    projectRegistry: host.projects,
    workspaceRegistry: host.workspaces,
    directorySync: host.directorySync,
    daemonConfigStore: host.configStore,
    browserToolsBroker: null,
    serverId: host.identity.serverId,
    workspaceRuntimeStore: createWorkspaceRuntimeStore(),
    creationService: createTestCreationService(),
    ...createTestProjectConfigResources(),
    clientId: "desktop-1",
    clientCapabilities: { [CLIENT_CAPS.allProviders]: true },
    permissions: ["daemon.read", "workspace.read", "workspace.write"],
    onMessage: (message) => messages.push(message),
    logger,
  });

  const sendRequest = async (msg: SessionInboundMessage, auth: WorkerAuthority = authority) => {
    const startIndex = messages.length;
    await workerAdmission.run(auth, () => session.handleMessage(msg));
    return messages.slice(startIndex);
  };

  return {
    host,
    runtime,
    codexClient,
    ompClient,
    workspaceId,
    cwd,
    authority,
    session,
    messages,
    sendRequest,
    async dispose() {
      await session.cleanup();
      await host.close();
    },
  };
}

async function seedWorkerAgent(
  harness: Awaited<ReturnType<typeof createWorkerHarness>>,
  params: {
    agentId?: string;
    provider: "codex" | "omp";
    title?: string;
  },
): Promise<string> {
  const agentId = params.agentId ?? randomUUID();
  await workerAdmission.run(harness.authority, () =>
    harness.runtime.agentManager.createAgent(
      {
        provider: params.provider,
        cwd: harness.cwd,
        ...(params.title ? { title: params.title } : {}),
      },
      agentId,
      { workspaceId: harness.workspaceId },
    ),
  );
  await harness.host.agents.flush();
  return agentId;
}

describe("Worker LogicalHost providerSwitching (Codex <-> OMP)", () => {
  test("direct Codex -> OMP and OMP -> Codex switches deliver handoff context, record previousSessions, and run follow-up turns on target", async () => {
    const root = await createTempDir("paseo-worker-switch-e2e-", { cleanup: "manual" });
    const harness = await createWorkerHarness({ root });
    try {
      const agentId = await seedWorkerAgent(harness, { provider: "codex", title: "Feature Work" });

      // Turn 1 on Codex
      const send1 = await harness.sendRequest({
        type: "send_agent_message_request",
        requestId: "req-1",
        agentId,
        text: "Investigate auth bug on Codex",
        messageId: "msg-codex-1",
      });
      expect(send1.find((m) => m.type === "send_agent_message_response")).toMatchObject({
        payload: { requestId: "req-1", accepted: true, error: null },
      });
      await vi.waitFor(() =>
        expect(harness.runtime.agentManager.hasInFlightRun(agentId)).toBe(false),
      );
      const codexSessionId = harness.codexClient.createdSessions[0]!.id;

      // Switch Codex -> OMP
      const sw1 = await harness.sendRequest({
        type: "agent.provider.switch.request",
        requestId: "req-sw-1",
        agentId,
        provider: "omp",
        text: "Continue fixing auth bug on OMP",
        messageId: "msg-sw-1",
      });
      expect(sw1.find((m) => m.type === "agent.provider.switch.response")).toMatchObject({
        payload: {
          requestId: "req-sw-1",
          agentId,
          accepted: true,
          agent: { id: agentId, provider: "omp" },
          error: null,
        },
      });
      await vi.waitFor(() =>
        expect(harness.runtime.agentManager.hasInFlightRun(agentId)).toBe(false),
      );

      expect(harness.ompClient.createdSessions).toHaveLength(1);
      const ompTurn1 = harness.ompClient.createdSessions[0]!.receivedTurns[0]!;
      expect(ompTurn1.renderedText).toContain("<chat-history-summary>");
      expect(ompTurn1.renderedText).toContain("Investigate auth bug on Codex");
      expect(ompTurn1.renderedText).toContain("Continue fixing auth bug on OMP");

      await harness.host.agents.flush();
      const storedAfterOmp = await harness.host.agents.get(agentId);
      expect(storedAfterOmp?.provider).toBe("omp");
      expect(storedAfterOmp?.previousSessions).toMatchObject([
        { provider: "codex", sessionId: codexSessionId },
      ]);

      // Follow-up normal turn runs on OMP
      const send2 = await harness.sendRequest({
        type: "send_agent_message_request",
        requestId: "req-2",
        agentId,
        text: "Run tests on OMP",
        messageId: "msg-omp-2",
      });
      expect(send2.find((m) => m.type === "send_agent_message_response")).toMatchObject({
        payload: { requestId: "req-2", accepted: true, error: null },
      });
      await vi.waitFor(() =>
        expect(harness.runtime.agentManager.hasInFlightRun(agentId)).toBe(false),
      );
      expect(harness.ompClient.createdSessions[0]!.receivedTurns).toHaveLength(2);
      const ompSessionId = harness.ompClient.createdSessions[0]!.id;

      // Switch back OMP -> Codex
      const sw2 = await harness.sendRequest({
        type: "agent.provider.switch.request",
        requestId: "req-sw-2",
        agentId,
        provider: "codex",
        text: "Final review on Codex",
        messageId: "msg-sw-2",
      });
      expect(sw2.find((m) => m.type === "agent.provider.switch.response")).toMatchObject({
        payload: {
          requestId: "req-sw-2",
          agentId,
          accepted: true,
          agent: { id: agentId, provider: "codex" },
          error: null,
        },
      });
      await vi.waitFor(() =>
        expect(harness.runtime.agentManager.hasInFlightRun(agentId)).toBe(false),
      );

      expect(harness.codexClient.createdSessions).toHaveLength(2);
      const codexTurnBack = harness.codexClient.createdSessions[1]!.receivedTurns[0]!;
      expect(codexTurnBack.renderedText).toContain("<chat-history-summary>");
      expect(codexTurnBack.renderedText).toContain("Run tests on OMP");
      expect(codexTurnBack.renderedText).toContain("Final review on Codex");

      await harness.host.agents.flush();
      const storedAfterBack = await harness.host.agents.get(agentId);
      expect(storedAfterBack?.provider).toBe("codex");
      expect(storedAfterBack?.previousSessions?.map((s) => `${s.provider}:${s.sessionId}`)).toEqual(
        [`codex:${codexSessionId}`, `omp:${ompSessionId}`],
      );
    } finally {
      await harness.dispose();
      await removeTempDir(root);
    }
  });

  test("rejects uninstalled target provider, ap-custom target/source, and archived agents", async () => {
    const root = await createTempDir("paseo-worker-switch-guards-", { cleanup: "manual" });
    const ompOnly = await createWorkerHarness({
      root,
      scope: "omp-only",
      providers: ["omp"],
      conversationsAvailable: true,
    });
    const dual = await createWorkerHarness({
      root,
      scope: "dual-guards",
      providers: ["codex", "omp"],
      conversationsAvailable: true,
    });
    try {
      // 1. OMP-only rejects switching to uninstalled codex
      const ompAgentId = await seedWorkerAgent(ompOnly, { provider: "omp" });
      const uninstalledRes = await ompOnly.sendRequest({
        type: "agent.provider.switch.request",
        requestId: "req-uninstalled",
        agentId: ompAgentId,
        provider: "codex",
        text: "try codex",
        messageId: "sw-uninstalled",
      });
      expect(uninstalledRes.find((m) => m.type === "agent.provider.switch.response")).toMatchObject(
        {
          payload: {
            requestId: "req-uninstalled",
            accepted: false,
            error: expect.stringContaining("not installed"),
          },
        },
      );

      // 2. Dual Worker rejects switching to ap-custom
      const codexAgentId = await seedWorkerAgent(dual, { provider: "codex" });
      const apTargetRes = await dual.sendRequest({
        type: "agent.provider.switch.request",
        requestId: "req-ap-target",
        agentId: codexAgentId,
        provider: AP_CONVERSATION_PROVIDER,
        text: "try ap custom",
        messageId: "sw-ap-target",
      });
      expect(apTargetRes.find((m) => m.type === "agent.provider.switch.response")).toMatchObject({
        payload: {
          requestId: "req-ap-target",
          accepted: false,
          error: expect.stringContaining("AP conversations"),
        },
      });

      // 3. Dual Worker rejects switching an ap-custom source agent
      const apAgentId = randomUUID();
      const now = new Date().toISOString();
      await dual.host.agents.upsert({
        id: apAgentId,
        provider: AP_CONVERSATION_PROVIDER,
        cwd: dual.cwd,
        workspaceId: dual.workspaceId,
        config: {},
        createdAt: now,
        updatedAt: now,
        persistence: { provider: AP_CONVERSATION_PROVIDER, sessionId: "conv-1" },
      });
      await dual.host.agents.flush();
      const apSourceRes = await dual.sendRequest({
        type: "agent.provider.switch.request",
        requestId: "req-ap-source",
        agentId: apAgentId,
        provider: "omp",
        text: "leave ap custom",
        messageId: "sw-ap-source",
      });
      expect(apSourceRes.find((m) => m.type === "agent.provider.switch.response")).toMatchObject({
        payload: {
          requestId: "req-ap-source",
          accepted: false,
          error: expect.stringContaining("AP conversations"),
        },
      });

      // 4. Archived agent is rejected and NOT silently unarchived
      await dual.host.agents.update(codexAgentId, (rec) => ({
        ...rec,
        archivedAt: new Date().toISOString(),
      }));
      await dual.host.agents.flush();
      const archivedRes = await dual.sendRequest({
        type: "agent.provider.switch.request",
        requestId: "req-archived",
        agentId: codexAgentId,
        provider: "omp",
        text: "switch archived",
        messageId: "sw-archived",
      });
      expect(archivedRes.find((m) => m.type === "agent.provider.switch.response")).toMatchObject({
        payload: {
          requestId: "req-archived",
          accepted: false,
          error: expect.stringContaining("archived"),
        },
      });
      expect((await dual.host.agents.get(codexAgentId))?.archivedAt).toBeTruthy();
    } finally {
      await ompOnly.dispose();
      await dual.dispose();
      await removeTempDir(root);
    }
  });

  test("queued switch and sendDirect->enqueueDirect switch via agent-delivery, preserve Desktop WorkerAuthority, enforce idempotency, and reopen held messages", async () => {
    const root = await createTempDir("paseo-worker-switch-queue-", { cleanup: "manual" });
    const harness = await createWorkerHarness({ root });
    try {
      const agentId = await seedWorkerAgent(harness, { provider: "codex" });
      const codexSession = harness.codexClient.createdSessions[0]!;
      const desktopA = new WorkerAuthority(harness.host, [
        "daemon.read",
        "workspace.read",
        "workspace.write",
      ]);

      // Hold turn 1 on Codex
      const gate1 = codexSession.holdNextTurn();
      await harness.sendRequest(
        {
          type: "send_agent_message_request",
          requestId: "req-busy-1",
          agentId,
          text: "Long Codex turn",
          messageId: "msg-busy-1",
        },
        desktopA,
      );
      expect(harness.runtime.agentManager.hasInFlightRun(agentId)).toBe(true);

      // 1. Explicit activeTurnBehavior: "queue" switch
      const queuedRes = await harness.sendRequest(
        {
          type: "agent.provider.switch.request",
          requestId: "req-q-sw-1",
          agentId,
          provider: "omp",
          text: "Queued switch to OMP",
          messageId: "sw-queued-1",
          activeTurnBehavior: "queue",
        },
        desktopA,
      );
      expect(queuedRes.find((m) => m.type === "agent.provider.switch.response")).toMatchObject({
        payload: {
          requestId: "req-q-sw-1",
          accepted: true,
          deliveryStatus: "queued",
          messageId: "sw-queued-1",
          error: null,
        },
      });

      // Idempotent retry with same messageId + same payload returns queued
      const retrySame = await harness.sendRequest(
        {
          type: "agent.provider.switch.request",
          requestId: "req-q-sw-1-retry",
          agentId,
          provider: "omp",
          text: "Queued switch to OMP",
          messageId: "sw-queued-1",
          activeTurnBehavior: "queue",
        },
        desktopA,
      );
      expect(retrySame.find((m) => m.type === "agent.provider.switch.response")).toMatchObject({
        payload: {
          requestId: "req-q-sw-1-retry",
          accepted: true,
          deliveryStatus: "queued",
          error: null,
        },
      });

      // Conflict on same messageId + different payload
      const retryConflict = await harness.sendRequest(
        {
          type: "agent.provider.switch.request",
          requestId: "req-q-sw-1-conflict",
          agentId,
          provider: "omp",
          text: "Different payload",
          messageId: "sw-queued-1",
          activeTurnBehavior: "queue",
        },
        desktopA,
      );
      expect(retryConflict.find((m) => m.type === "agent.provider.switch.response")).toMatchObject({
        payload: {
          requestId: "req-q-sw-1-conflict",
          accepted: false,
          error: expect.stringContaining("agent_request_key_conflict"),
        },
      });

      // Finish Codex turn -> queued switch MUST actually switch to OMP under desktopA authority
      gate1.resolve();
      await vi.waitFor(() => {
        expect(harness.ompClient.createdSessions).toHaveLength(1);
        expect(harness.ompClient.createdSessions[0]!.receivedTurns).toHaveLength(1);
      });
      await vi.waitFor(() =>
        expect(harness.runtime.agentManager.hasInFlightRun(agentId)).toBe(false),
      );
      expect(harness.ompClient.createdSessions[0]!.receivedTurns[0]!.authority).toBe(desktopA);
      expect(harness.runtime.agentManager.getAgent(agentId)?.provider).toBe("omp");

      // 2. sendDirect -> enqueueDirect behind a held queued message on OMP
      const ompSession = harness.ompClient.createdSessions[0]!;
      const desktopB = new WorkerAuthority(harness.host, [
        "daemon.read",
        "workspace.read",
        "workspace.write",
      ]);
      const gate2 = ompSession.holdNextTurn();
      await harness.sendRequest(
        {
          type: "send_agent_message_request",
          requestId: "req-omp-busy",
          agentId,
          text: "Busy OMP turn",
          messageId: "msg-omp-busy",
        },
        desktopB,
      );

      // Queue a follow-up meant for OMP, then simulate Stop so it becomes held
      await harness.sendRequest(
        {
          type: "send_agent_message_request",
          requestId: "req-omp-queued",
          agentId,
          text: "Finish this on OMP first",
          messageId: "msg-omp-queued",
          activeTurnBehavior: "queue",
        },
        desktopB,
      );
      await workerAdmission.run(desktopB, () =>
        harness.runtime.agentManager.cancelAgentRun(agentId),
      );
      gate2.resolve();
      await vi.waitFor(async () => {
        const list = await harness.runtime.agentMessages.list(agentId);
        expect(list.held).toBe(true);
      });

      // Direct switch OMP -> Codex MUST reopen held OMP message, run it on OMP first,
      // then switch to Codex preserving desktopB's WorkerAuthority!
      const directBehind = await harness.sendRequest(
        {
          type: "agent.provider.switch.request",
          requestId: "req-direct-behind",
          agentId,
          provider: "codex",
          text: "Now switch back to Codex",
          messageId: "sw-direct-behind",
        },
        desktopB,
      );
      expect(directBehind.find((m) => m.type === "agent.provider.switch.response")).toMatchObject({
        payload: {
          requestId: "req-direct-behind",
          accepted: true,
          deliveryStatus: "queued",
          messageId: "sw-direct-behind",
          error: null,
        },
      });

      await vi.waitFor(() => {
        expect(harness.codexClient.createdSessions).toHaveLength(2);
        expect(harness.codexClient.createdSessions[1]!.receivedTurns).toHaveLength(1);
      });
      await vi.waitFor(() =>
        expect(harness.runtime.agentManager.hasInFlightRun(agentId)).toBe(false),
      );
      expect(
        ompSession.receivedTurns.some((t) => t.renderedText.includes("Finish this on OMP first")),
      ).toBe(true);
      expect(harness.codexClient.createdSessions[1]!.receivedTurns[0]!.authority).toBe(desktopB);
    } finally {
      await harness.dispose();
      await removeTempDir(root);
    }
  });

  test("Central restart restores live queued switch on same Pod UID, drops live switch on Pod UID change (must-not-replay), and keeps Stop-held switch held", async () => {
    const root = await createTempDir("paseo-worker-switch-restart-", { cleanup: "manual" });

    // --- Part A: Same Pod UID restores & executes queued switch ---
    const h1 = await createWorkerHarness({ root, scope: "same-pod", podUid: "pod-same" });
    let agentSamePod: string;
    try {
      agentSamePod = await seedWorkerAgent(h1, { provider: "codex" });
      const gate = h1.codexClient.createdSessions[0]!.holdNextTurn();
      await h1.sendRequest({
        type: "send_agent_message_request",
        requestId: "req-same-1",
        agentId: agentSamePod,
        text: "Running before restart",
        messageId: "msg-same-1",
      });
      await h1.sendRequest({
        type: "agent.provider.switch.request",
        requestId: "req-same-sw",
        agentId: agentSamePod,
        provider: "omp",
        text: "Switch after restart",
        messageId: "sw-same-1",
        activeTurnBehavior: "queue",
      });
      // Close host before gate resolves so queued switch remains persisted in SQLite
      await h1.dispose();
      gate.resolve();
    } catch (error) {
      await h1.dispose();
      throw error;
    }

    const h1Restarted = await createWorkerHarness({ root, scope: "same-pod", podUid: "pod-same" });
    try {
      await vi.waitFor(() => {
        expect(h1Restarted.ompClient.createdSessions).toHaveLength(1);
        expect(h1Restarted.ompClient.createdSessions[0]!.receivedTurns).toHaveLength(1);
      });
      expect(h1Restarted.runtime.agentManager.getAgent(agentSamePod)?.provider).toBe("omp");
    } finally {
      await h1Restarted.dispose();
    }

    // --- Part B: Pod UID change drops live queued switch (must-not-replay) & preserves Stop-held switch ---
    const h2 = await createWorkerHarness({ root, scope: "pod-change", podUid: "pod-old" });
    let agentLiveDrop: string;
    let agentDirectDrop: string;
    let agentHeldKeep: string;
    try {
      agentLiveDrop = await seedWorkerAgent(h2, { provider: "codex" });
      const gateLive = h2.codexClient.createdSessions[0]!.holdNextTurn();
      await h2.sendRequest({
        type: "send_agent_message_request",
        requestId: "req-live-busy",
        agentId: agentLiveDrop,
        text: "Running on old pod",
        messageId: "msg-live-busy",
      });
      await h2.sendRequest({
        type: "agent.provider.switch.request",
        requestId: "req-live-sw",
        agentId: agentLiveDrop,
        provider: "omp",
        text: "Must not replay on new pod",
        messageId: "sw-live-drop",
        activeTurnBehavior: "queue",
      });

      // Also test sendDirect -> enqueueDirect (direct switch converted to queued behind a queued Codex message)
      agentDirectDrop = await seedWorkerAgent(h2, { provider: "codex" });
      const directCodexSession = h2.codexClient.createdSessions[1]!;
      const gateDirect = directCodexSession.holdNextTurn();
      await h2.sendRequest({
        type: "send_agent_message_request",
        requestId: "req-direct-busy",
        agentId: agentDirectDrop,
        text: "Running before direct->queued switch",
        messageId: "msg-direct-busy",
      });
      await h2.sendRequest({
        type: "send_agent_message_request",
        requestId: "req-direct-ahead",
        agentId: agentDirectDrop,
        text: "Queued Codex message ahead of direct switch",
        messageId: "msg-direct-ahead",
        activeTurnBehavior: "queue",
      });
      // Hold the queued Codex message's turn too so sw-direct-drop stays queued until h2.dispose()
      const gateDirectAhead = directCodexSession.holdNextTurn();
      const directDropRes = await h2.sendRequest({
        type: "agent.provider.switch.request",
        requestId: "req-direct-sw",
        agentId: agentDirectDrop,
        provider: "omp",
        text: "Direct switch converted to queued",
        messageId: "sw-direct-drop",
      });
      expect(directDropRes.find((m) => m.type === "agent.provider.switch.response")).toMatchObject({
        payload: {
          requestId: "req-direct-sw",
          accepted: true,
          deliveryStatus: "queued",
          messageId: "sw-direct-drop",
          error: null,
        },
      });

      agentHeldKeep = await seedWorkerAgent(h2, { provider: "codex" });
      const gateHeld = h2.codexClient.createdSessions[2]!.holdNextTurn();
      await h2.sendRequest({
        type: "send_agent_message_request",
        requestId: "req-held-busy",
        agentId: agentHeldKeep,
        text: "Running before Stop",
        messageId: "msg-held-busy",
      });
      await h2.sendRequest({
        type: "agent.provider.switch.request",
        requestId: "req-held-sw",
        agentId: agentHeldKeep,
        provider: "omp",
        text: "Keep held across Pod change",
        messageId: "sw-held-keep",
        activeTurnBehavior: "queue",
      });
      await workerAdmission.run(h2.authority, () =>
        h2.runtime.agentManager.cancelAgentRun(agentHeldKeep),
      );
      gateHeld.resolve();
      await vi.waitFor(async () => {
        const list = await h2.runtime.agentMessages.list(agentHeldKeep);
        expect(list.held).toBe(true);
      });

      await h2.dispose();
      gateLive.resolve();
      gateDirect.resolve();
      gateDirectAhead.resolve();
    } catch (error) {
      await h2.dispose();
      throw error;
    }

    const h2NewPod = await createWorkerHarness({ root, scope: "pod-change", podUid: "pod-new" });
    try {
      // Live queued switch was dropped on Pod UID change and did NOT auto-replay
      const liveQueue = await h2NewPod.runtime.agentMessages.list(agentLiveDrop);
      expect(liveQueue.items).toHaveLength(0);
      expect(h2NewPod.ompClient.createdSessions).toHaveLength(0);
      // Retrying the same messageId hits durable pending receipt -> outcome unknown
      const retryDropped = await h2NewPod.sendRequest({
        type: "agent.provider.switch.request",
        requestId: "req-retry-dropped",
        agentId: agentLiveDrop,
        provider: "omp",
        text: "Must not replay on new pod",
        messageId: "sw-live-drop",
        activeTurnBehavior: "queue",
      });
      expect(retryDropped.find((m) => m.type === "agent.provider.switch.response")).toMatchObject({
        payload: {
          requestId: "req-retry-dropped",
          accepted: false,
          error: expect.stringContaining("agent_request_outcome_unknown"),
        },
      });

      // sendDirect -> enqueueDirect switch was ALSO dropped on Pod UID change and MUST NOT replay on retry
      const directDropQueue = await h2NewPod.runtime.agentMessages.list(agentDirectDrop);
      expect(directDropQueue.items).toHaveLength(0);
      const retryDirectDropped = await h2NewPod.sendRequest({
        type: "agent.provider.switch.request",
        requestId: "req-retry-direct-dropped",
        agentId: agentDirectDrop,
        provider: "omp",
        text: "Direct switch converted to queued",
        messageId: "sw-direct-drop",
      });
      expect(
        retryDirectDropped.find((m) => m.type === "agent.provider.switch.response"),
      ).toMatchObject({
        payload: {
          requestId: "req-retry-direct-dropped",
          accepted: false,
          error: expect.stringContaining("agent_request_outcome_unknown"),
        },
      });
      expect(h2NewPod.ompClient.createdSessions).toHaveLength(0);

      // Stop-held queued switch stays held across Pod change until explicit release
      const heldQueue = await h2NewPod.runtime.agentMessages.list(agentHeldKeep);
      expect(heldQueue.held).toBe(true);
      expect(heldQueue.items.map((item) => item.id)).toEqual(["sw-held-keep"]);
      expect(h2NewPod.ompClient.createdSessions).toHaveLength(0);

      // Explicitly releasing held switch runs it on the new Pod
      await workerAdmission.run(h2NewPod.authority, () =>
        h2NewPod.runtime.agentMessages.releaseHeld(agentHeldKeep),
      );
      await vi.waitFor(() => {
        expect(h2NewPod.ompClient.createdSessions).toHaveLength(1);
        expect(h2NewPod.ompClient.createdSessions[0]!.receivedTurns).toHaveLength(1);
      });
      expect(h2NewPod.runtime.agentManager.getAgent(agentHeldKeep)?.provider).toBe("omp");
    } finally {
      await h2NewPod.dispose();
      await removeTempDir(root);
    }
  });

  test("repairs marker_committed crash locally on Worker history/load/restore/refresh without premature remote contact", async () => {
    const root = await createTempDir("paseo-worker-switch-crash-", { cleanup: "manual" });
    const harness = await createWorkerHarness({ root });
    try {
      const agentId = randomUUID();
      const now = new Date().toISOString();
      const fromPersistence: AgentPersistenceHandle = { provider: "codex", sessionId: "codex-old" };
      const targetPersistence: AgentPersistenceHandle = {
        provider: "omp",
        sessionId: "omp-new",
        nativeHandle: "/home/worker/.omp/agent/sessions/omp-new.jsonl",
      };
      await harness.host.agents.upsert({
        id: agentId,
        provider: "codex",
        cwd: harness.cwd,
        workspaceId: harness.workspaceId,
        config: { provider: "codex", cwd: harness.cwd },
        createdAt: now,
        updatedAt: now,
        lastStatus: "closed",
        persistence: fromPersistence,
      });
      await harness.host.agents.flush();

      // Simulate crash right after timeline.commitProviderSwitch (marker_committed) before registerSession
      const scope = { agentId };
      await harness.host.timeline.open(scope);
      const intent = await harness.host.timeline.beginProviderSwitch(scope, {
        messageId: "sw-crash-1",
        fromProvider: "codex",
        fromPersistence,
        fromModel: "codex-model",
        toProvider: "omp",
        toConfig: { provider: "omp", cwd: harness.cwd },
        targetPersistence,
        context: {
          summaryText: "prior summary",
          turnCount: 1,
          truncated: false,
          charCount: 13,
        },
      });
      await harness.host.timeline.commitProviderSwitch(scope, intent.id, {
        markerEntry: {
          provider: "omp",
          item: {
            type: "provider_switch",
            fromProvider: "codex",
            toProvider: "omp",
            fromModel: "codex-model",
            toModel: "omp-model",
            fromSessionId: "codex-old",
            toSessionId: "omp-new",
            context: intent.context,
          },
        },
        targetPersistence,
      });

      // 1. tryReadStoredWorkerHistory repairs locally and NEVER contacts remote providers
      const storedHistory = await harness.runtime.agentManager.tryReadStoredWorkerHistory(agentId);
      expect(storedHistory?.provider).toBe("omp");
      expect(storedHistory?.persistence).toEqual(targetPersistence);
      expect(storedHistory?.previousSessions).toEqual([fromPersistence]);
      expect(harness.codexClient.resumeCalls).toBe(0);
      expect(harness.ompClient.resumeCalls).toBe(0);
      expect((await harness.host.timeline.describe(scope))?.providerSwitch).toBeNull();

      // 2. Repeat crash scenario on refreshWorkerAgentSession -> repairs before scope check
      await harness.host.agents.update(agentId, (rec) => ({
        ...rec,
        provider: "codex",
        persistence: fromPersistence,
        lastStatus: "closed",
      }));
      await harness.host.agents.flush();
      const intent2 = await harness.host.timeline.beginProviderSwitch(scope, {
        messageId: "sw-crash-2",
        fromProvider: "codex",
        fromPersistence,
        toProvider: "omp",
        toConfig: { provider: "omp", cwd: harness.cwd },
        targetPersistence,
        context: intent.context,
      });
      await harness.host.timeline.commitProviderSwitch(scope, intent2.id, {
        markerEntry: {
          provider: "omp",
          item: {
            type: "provider_switch",
            fromProvider: "codex",
            toProvider: "omp",
            fromSessionId: "codex-old",
            toSessionId: "omp-new",
            context: intent.context,
          },
        },
        targetPersistence,
      });
      await expect(
        workerAdmission.run(harness.authority, () =>
          harness.runtime.agentManager.refreshWorkerAgentSession(
            agentId,
            noPendingDelivery,
            false,
            {
              provider: "codex",
              workspaceId: harness.workspaceId,
              cwd: harness.cwd,
            },
          ),
        ),
      ).rejects.toBeInstanceOf(WorkerRefreshScopeChangedError);
      expect((await harness.host.agents.get(agentId))?.provider).toBe("omp");
      expect(harness.ompClient.resumeCalls).toBe(0);
    } finally {
      await harness.dispose();
      await removeTempDir(root);
    }
  });

  test("retrying a committed empty-segment switch on a historySession does NOT deadlock", async () => {
    const root = await createTempDir("paseo-worker-switch-history-retry-", { cleanup: "manual" });
    const harness = await createWorkerHarness({ root });
    try {
      const agentId = await seedWorkerAgent(harness, { provider: "codex", title: "Retry Chat" });
      await harness.sendRequest({
        type: "send_agent_message_request",
        requestId: "req-init",
        agentId,
        text: "Turn before switch",
        messageId: "msg-init",
      });
      await vi.waitFor(() =>
        expect(harness.runtime.agentManager.hasInFlightRun(agentId)).toBe(false),
      );

      // Fail OMP turn 1 once so switch commits with an empty post-switch segment
      let failOnce = true;
      harness.ompClient.onStartTurn = () => {
        if (failOnce) {
          failOnce = false;
          throw new Error("transient omp start error");
        }
      };

      const failedSw = await harness.sendRequest({
        type: "agent.provider.switch.request",
        requestId: "req-fail-first",
        agentId,
        provider: "omp",
        text: "First attempt on OMP",
        messageId: "sw-attempt-1",
      });
      expect(failedSw.find((m) => m.type === "agent.provider.switch.response")).toMatchObject({
        payload: {
          requestId: "req-fail-first",
          accepted: false,
          agent: { id: agentId, provider: "omp" },
        },
      });

      // Close live runtime and reopen as a read-only historySession
      await workerAdmission.run(harness.authority, () =>
        harness.runtime.agentManager.closeAgent(agentId),
      );
      await workerAdmission.run(harness.authority, () =>
        harness.runtime.agentManager.loadWorkerAgentSession(agentId, { purpose: "history" }),
      );

      // Retry switch to OMP on the historySession -> must upgrade without deadlocking
      const retrySw = await harness.sendRequest({
        type: "agent.provider.switch.request",
        requestId: "req-retry-history",
        agentId,
        provider: "omp",
        text: "Retry attempt on OMP",
        messageId: "sw-attempt-2",
      });
      expect(retrySw.find((m) => m.type === "agent.provider.switch.response")).toMatchObject({
        payload: {
          requestId: "req-retry-history",
          accepted: true,
          agent: { id: agentId, provider: "omp" },
          error: null,
        },
      });
      await vi.waitFor(() =>
        expect(harness.runtime.agentManager.hasInFlightRun(agentId)).toBe(false),
      );
      const latestOmp = harness.ompClient.resumedSessions.at(-1)!;
      expect(latestOmp.receivedTurns[0]!.renderedText).toContain("<chat-history-summary>");
      expect(latestOmp.receivedTurns[0]!.renderedText).toContain("Retry attempt on OMP");
    } finally {
      await harness.dispose();
      await removeTempDir(root);
    }
  });

  test("handles unmaterialized Worker OMP sessions on dormant 0-turn OMP->Codex switch and empty post-switch Codex->OMP retry/reload", async () => {
    const root = await createTempDir("paseo-worker-switch-omp-unmaterialized-", {
      cleanup: "manual",
    });
    const harness = await createWorkerHarness({ root });
    try {
      // 1. Dormant 0-turn Worker OMP agent whose session file was never materialized
      const dormantOmpId = randomUUID();
      const now = new Date().toISOString();
      await harness.host.agents.upsert({
        id: dormantOmpId,
        provider: "omp",
        cwd: harness.cwd,
        workspaceId: harness.workspaceId,
        title: "Fresh OMP Chat",
        config: { provider: "omp", cwd: harness.cwd },
        createdAt: now,
        updatedAt: now,
        lastStatus: "closed",
        persistence: {
          provider: "omp",
          sessionId: "omp-never-written",
          nativeHandle: "/home/worker/.omp/agent/sessions/never-written.jsonl",
        },
      });
      await harness.host.agents.flush();

      harness.ompClient.onResumeSession = () => {
        throw new WorkerBridgeStartError("invalid_launch", "OMP session file missing");
      };

      const dormantSwitch = await harness.sendRequest({
        type: "agent.provider.switch.request",
        requestId: "req-dormant-omp-sw",
        agentId: dormantOmpId,
        provider: "codex",
        text: "Start on Codex instead",
        messageId: "sw-dormant-omp",
      });
      expect(dormantSwitch.find((m) => m.type === "agent.provider.switch.response")).toMatchObject({
        payload: {
          requestId: "req-dormant-omp-sw",
          accepted: true,
          agent: { id: dormantOmpId, provider: "codex" },
          error: null,
        },
      });
      await vi.waitFor(() =>
        expect(harness.runtime.agentManager.hasInFlightRun(dormantOmpId)).toBe(false),
      );

      // 2. Empty post-switch Codex -> OMP segment where OMP session file is unmaterialized
      const postSwitchId = await seedWorkerAgent(harness, {
        provider: "codex",
        title: "Preserved Switch Title",
      });
      await harness.sendRequest({
        type: "send_agent_message_request",
        requestId: "req-codex-before",
        agentId: postSwitchId,
        text: "Prior Codex turn",
        messageId: "msg-codex-before",
      });
      await vi.waitFor(() =>
        expect(harness.runtime.agentManager.hasInFlightRun(postSwitchId)).toBe(false),
      );

      let failOmpTurn = true;
      harness.ompClient.onStartTurn = () => {
        if (failOmpTurn) {
          failOmpTurn = false;
          throw new Error("omp died before writing session file");
        }
      };
      await harness.sendRequest({
        type: "agent.provider.switch.request",
        requestId: "req-codex-to-omp-fail",
        agentId: postSwitchId,
        provider: "omp",
        text: "Attempt 1",
        messageId: "sw-omp-unmat-1",
      });
      await workerAdmission.run(harness.authority, () =>
        harness.runtime.agentManager.closeAgent(postSwitchId),
      );
      await harness.host.agents.flush();
      const beforeReloadLastUserMessageAt = (await harness.host.agents.get(postSwitchId))
        ?.lastUserMessageAt;
      expect(beforeReloadLastUserMessageAt).toBeTruthy();

      // A. loadWorkerAgentSession recreates unmaterialized empty post-switch OMP session & preserves title + lastUserMessageAt
      const reloaded = await workerAdmission.run(harness.authority, () =>
        harness.runtime.agentManager.loadWorkerAgentSession(postSwitchId),
      );
      expect(reloaded.provider).toBe("omp");
      expect(reloaded.lastUserMessageAt?.toISOString()).toBe(beforeReloadLastUserMessageAt);
      await harness.host.agents.flush();
      const storedAfterReload = await harness.host.agents.get(postSwitchId);
      expect(storedAfterReload?.title).toBe("Preserved Switch Title");
      expect(storedAfterReload?.lastUserMessageAt).toBe(beforeReloadLastUserMessageAt);

      // B. Close again and retry switch directly from dormant state -> recreates & runs turn 1
      await workerAdmission.run(harness.authority, () =>
        harness.runtime.agentManager.closeAgent(postSwitchId),
      );
      const retryPostSwitch = await harness.sendRequest({
        type: "agent.provider.switch.request",
        requestId: "req-codex-to-omp-retry",
        agentId: postSwitchId,
        provider: "omp",
        text: "Attempt 2 succeeds",
        messageId: "sw-omp-unmat-2",
      });
      expect(
        retryPostSwitch.find((m) => m.type === "agent.provider.switch.response"),
      ).toMatchObject({
        payload: {
          requestId: "req-codex-to-omp-retry",
          accepted: true,
          agent: { id: postSwitchId, provider: "omp" },
          error: null,
        },
      });
      await vi.waitFor(() =>
        expect(harness.runtime.agentManager.hasInFlightRun(postSwitchId)).toBe(false),
      );
      expect((await harness.host.agents.get(postSwitchId))?.title).toBe("Preserved Switch Title");
    } finally {
      await harness.dispose();
      await removeTempDir(root);
    }
  });

  test("re-applies per-provider browser tool policy in both directions (Codex workerBrowser:false <-> OMP browser enabled)", async () => {
    const root = await createTempDir("paseo-worker-switch-tool-policy-", { cleanup: "manual" });
    const scope = "worker-tool-policy";
    const hostHome = join(root, "logical-hosts", `host-${scope}`);
    await mkdir(hostHome, { recursive: true });
    await writeFile(
      join(hostHome, "config.json"),
      JSON.stringify({
        daemon: { tools: { enabled: true, groups: { orchestration: true, browser: true } } },
        agents: {
          providers: {
            codex: { paseoTools: { workerBrowser: false } },
            omp: {},
          },
        },
      }),
    );
    const harness = await createWorkerHarness({ root, scope });
    try {
      const agentId = await seedWorkerAgent(harness, { provider: "codex" });
      const codexTools1 = harness.codexClient.createdSessions[0]!.launchContext?.paseoTools;
      expect(codexTools1).toBeDefined();
      expect([...codexTools1!.tools.keys()].some((name) => name.startsWith("browser_"))).toBe(
        false,
      );

      // Switch Codex (browser disabled) -> OMP (browser enabled)
      await harness.sendRequest({
        type: "agent.provider.switch.request",
        requestId: "req-policy-to-omp",
        agentId,
        provider: "omp",
        text: "Use browser on OMP",
        messageId: "sw-policy-1",
      });
      await vi.waitFor(() =>
        expect(harness.runtime.agentManager.hasInFlightRun(agentId)).toBe(false),
      );
      const ompTools = harness.ompClient.createdSessions[0]!.launchContext?.paseoTools;
      expect(ompTools).toBeDefined();
      expect([...ompTools!.tools.keys()].some((name) => name.startsWith("browser_"))).toBe(true);

      // Switch OMP (browser enabled) -> Codex (browser disabled)
      await harness.sendRequest({
        type: "agent.provider.switch.request",
        requestId: "req-policy-to-codex",
        agentId,
        provider: "codex",
        text: "Back to Codex without browser",
        messageId: "sw-policy-2",
      });
      await vi.waitFor(() =>
        expect(harness.runtime.agentManager.hasInFlightRun(agentId)).toBe(false),
      );
      const codexTools2 = harness.codexClient.createdSessions[1]!.launchContext?.paseoTools;
      expect(codexTools2).toBeDefined();
      expect([...codexTools2!.tools.keys()].some((name) => name.startsWith("browser_"))).toBe(
        false,
      );
    } finally {
      await harness.dispose();
      await removeTempDir(root);
    }
  });

  test("rewind after switch is bounded to active segment and scoped CP refreshActiveAgent reports scope-changed for old provider", async () => {
    const root = await createTempDir("paseo-worker-switch-rewind-refresh-", { cleanup: "manual" });
    const harness = await createWorkerHarness({ root });
    try {
      const agentId = await seedWorkerAgent(harness, { provider: "codex" });

      // Turn 1 on Codex
      await harness.sendRequest({
        type: "send_agent_message_request",
        requestId: "req-rw-1",
        agentId,
        text: "Codex prompt 1",
        messageId: "msg-rw-codex-1",
      });
      await vi.waitFor(() =>
        expect(harness.runtime.agentManager.hasInFlightRun(agentId)).toBe(false),
      );

      // Switch to OMP
      await harness.sendRequest({
        type: "agent.provider.switch.request",
        requestId: "req-rw-sw",
        agentId,
        provider: "omp",
        text: "OMP prompt 1",
        messageId: "msg-rw-omp-1",
      });
      await vi.waitFor(() =>
        expect(harness.runtime.agentManager.hasInFlightRun(agentId)).toBe(false),
      );

      // Turn 2 on OMP
      await harness.sendRequest({
        type: "send_agent_message_request",
        requestId: "req-rw-2",
        agentId,
        text: "OMP prompt 2",
        messageId: "msg-rw-omp-2",
      });
      await vi.waitFor(() =>
        expect(harness.runtime.agentManager.hasInFlightRun(agentId)).toBe(false),
      );

      // Rewinding to pre-switch Codex prompt is blocked by segment boundary
      await expect(
        workerAdmission.run(harness.authority, () =>
          harness.runtime.agentManager.rewind(agentId, "msg-rw-codex-1", "conversation"),
        ),
      ).rejects.toBeInstanceOf(TimelineRewindSegmentBoundaryError);

      // Rewinding to post-switch OMP prompt succeeds
      await workerAdmission.run(harness.authority, () =>
        harness.runtime.agentManager.rewind(agentId, "msg-rw-omp-2", "conversation"),
      );

      // Scoped CP refreshActiveAgent with old provider reports scope-changed
      await expect(
        workerAdmission.run(harness.authority, () =>
          harness.runtime.agentManager.refreshWorkerAgentSession(
            agentId,
            noPendingDelivery,
            false,
            {
              provider: "codex",
              workspaceId: harness.workspaceId,
              cwd: harness.cwd,
            },
          ),
        ),
      ).rejects.toBeInstanceOf(WorkerRefreshScopeChangedError);
    } finally {
      await harness.dispose();
      await removeTempDir(root);
    }
  });

  test("rejected direct provider switch behind Stop-held messages leaves prior messages held in memory and SQLite", async () => {
    const root = await createTempDir("paseo-worker-switch-held-atomic-", { cleanup: "manual" });
    const harness = await createWorkerHarness({ root });
    try {
      const agentId = await seedWorkerAgent(harness, { provider: "codex" });
      const codexSession = harness.codexClient.createdSessions[0]!;
      const gate = codexSession.holdNextTurn();

      await harness.sendRequest({
        type: "send_agent_message_request",
        requestId: "req-held-base",
        agentId,
        text: "Running turn",
        messageId: "msg-held-base",
      });
      await harness.sendRequest({
        type: "send_agent_message_request",
        requestId: "req-held-item",
        agentId,
        text: "Stay held if switch fails",
        messageId: "msg-stay-held",
        activeTurnBehavior: "queue",
      });
      await workerAdmission.run(harness.authority, () =>
        harness.runtime.agentManager.cancelAgentRun(agentId),
      );
      gate.resolve();
      await vi.waitFor(async () => {
        const list = await harness.runtime.agentMessages.list(agentId);
        expect(list.held).toBe(true);
      });

      const turnsBefore = codexSession.receivedTurns.length;
      const enqueueSpy = vi
        .spyOn(harness.host.agentMessageQueueStore, "enqueue")
        .mockResolvedValueOnce({ status: "full", limit: 1 });
      try {
        const rejected = await harness.sendRequest({
          type: "agent.provider.switch.request",
          requestId: "req-sw-full",
          agentId,
          provider: "omp",
          text: "Rejected due to full queue",
          messageId: "sw-full-1",
        });
        expect(rejected.find((m) => m.type === "agent.provider.switch.response")).toMatchObject({
          payload: {
            requestId: "req-sw-full",
            accepted: false,
            error: expect.stringContaining("queued messages"),
          },
        });
      } finally {
        enqueueSpy.mockRestore();
      }

      // Prior Stop-held message MUST remain held in both memory and SQLite, and must NOT dispatch
      const memQueue = await harness.runtime.agentMessages.list(agentId);
      expect(memQueue.held).toBe(true);
      expect(memQueue.items).toHaveLength(1);
      expect(memQueue.items[0]!.id).toBe("msg-stay-held");
      expect(memQueue.items[0]!.held).toBe(true);

      const persistedRows = await harness.host.agentMessageQueueStore.listByRecipient(agentId);
      expect(persistedRows).toHaveLength(1);
      expect(persistedRows[0]!.id).toBe("msg-stay-held");
      expect(persistedRows[0]!.held).toBe(true);
      expect(codexSession.receivedTurns).toHaveLength(turnsBefore);
      expect(harness.ompClient.createdSessions).toHaveLength(0);
    } finally {
      await harness.dispose();
      await removeTempDir(root);
    }
  });
});
