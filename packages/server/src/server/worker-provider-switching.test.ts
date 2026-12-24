import { randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import photon from "@silvia-odwyer/photon-node";
import { CLIENT_CAPS } from "@getpaseo/protocol/client-capabilities";
import type {
  SessionInboundMessage,
  SessionOutboundMessage,
  UploadedFileAttachment,
} from "@getpaseo/protocol/messages";
import pino from "pino";
import { afterEach, describe, expect, test, vi } from "vitest";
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
import { validateWorkerImage } from "./agent/providers/worker-inline-images.js";
import { TimelineRewindSegmentBoundaryError } from "./agent/timeline/index.js";
import { AP_CONVERSATION_PROVIDER } from "./ap-conversations.js";
import { LogicalHost } from "./logical-hosts.js";
import { WorkerAuthority, workerAdmission, type PaseoAdmission } from "./paseo-admission.js";
import { Session } from "./session.js";
import {
  createTestCreationService,
  createTestProjectConfigResources,
} from "./test-utils/session-stubs.js";
import { WorkerBridgeStartError } from "./worker-bridge-process.js";
import { createPersistedWorkspaceRecord } from "./workspace-registry.js";
import { createWorkspaceRuntimeStore } from "./workspace-runtime-store/index.js";

const noPendingDelivery = () => false;
const WORKER_PERMS = ["daemon.read", "workspace.read", "workspace.write"] as const;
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

const cleanups: Array<() => Promise<void>> = [];

afterEach(async () => {
  for (const fn of cleanups.splice(0).toReversed()) await fn();
});

async function makeTempRoot(prefix: string): Promise<string> {
  const dir = await createTempDir(prefix, { cleanup: "manual" });
  cleanups.push(() => removeTempDir(dir));
  return dir;
}

function makeNoisyPngBytes(width: number, height: number): Buffer {
  const pixels = new Uint8Array(width * height * 4);
  let seed = 0x9e3779b9;
  for (let i = 0; i < pixels.length; i += 4) {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    pixels[i] = seed & 0xff;
    pixels[i + 1] = (seed >>> 8) & 0xff;
    pixels[i + 2] = (seed >>> 16) & 0xff;
    pixels[i + 3] = 255;
  }
  const image = new photon.PhotonImage(pixels, width, height);
  try {
    return Buffer.from(image.get_bytes());
  } finally {
    image.free();
  }
}

async function seedUpload(
  home: string,
  fileName: string,
  bytes: Buffer | string,
  mimeType: string,
  role?: "image",
): Promise<UploadedFileAttachment & { role?: "image" }> {
  const id = `upload_${randomUUID()}`;
  const dir = join(home, "uploads", id);
  await mkdir(dir, { recursive: true });
  const path = join(dir, fileName);
  const data = typeof bytes === "string" ? Buffer.from(bytes) : bytes;
  await writeFile(path, data);
  return {
    type: "uploaded_file",
    ...(role ? { role } : {}),
    id,
    fileName,
    mimeType,
    size: data.byteLength,
    path,
  };
}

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
  private runningTurnGate: { gate: PromiseWithResolvers<void>; ignoreInterrupt: boolean } | null =
    null;
  private readonly upcomingTurnGates: Array<{
    gate: PromiseWithResolvers<void>;
    ignoreInterrupt: boolean;
  }> = [];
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

  holdNextTurn(options?: { ignoreInterrupt?: boolean }): PromiseWithResolvers<void> {
    const gate = Promise.withResolvers<void>();
    this.upcomingTurnGates.push({ gate, ignoreInterrupt: options?.ignoreInterrupt === true });
    return gate;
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
    if (this.onStartTurn) await this.onStartTurn(this, prompt, options);
    this.turnCount += 1;
    const turnId = `${this.provider}-turn-${this.turnCount}`;
    const providerMessageId = `${this.provider}-msg-${this.turnCount}`;
    const rendered = renderProviderPromptText(prompt);
    const held = this.upcomingTurnGates.shift() ?? null;
    if (held) this.runningTurnGate = held;

    const finish = () => {
      if (this.runningTurnGate === held) this.runningTurnGate = null;
      if (this.closed) return;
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
        item: { type: "assistant_message", text: `${this.provider} reply ${this.turnCount}` },
      });
      this.emit({ type: "turn_completed", provider: this.provider, turnId });
    };

    if (held) void held.gate.promise.then(finish);
    else queueMicrotask(finish);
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
    if (this.runningTurnGate && !this.runningTurnGate.ignoreInterrupt) {
      this.runningTurnGate.gate.resolve();
    }
  }
  async revertConversation(): Promise<ConversationRewindResult> {
    return { kind: "at_target" };
  }
  describePersistence(): AgentPersistenceHandle {
    return this.persistence;
  }
  async close(): Promise<void> {
    this.closed = true;
    this.runningTurnGate?.gate.resolve();
    for (const pending of this.upcomingTurnGates.splice(0)) pending.gate.resolve();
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
  if (providers.includes("codex")) runtime.agentManager.registerClient("codex", codexClient);
  if (providers.includes("omp")) runtime.agentManager.registerClient("omp", ompClient);
  await host.start();

  const now = new Date().toISOString();
  const workspaceId = "wks_0000000000000099";
  const cwd = "/workspace/app";
  if (!(await host.workspaces.get(workspaceId))) {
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

  const authority = new WorkerAuthority(host, [...WORKER_PERMS]);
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
    permissions: [...WORKER_PERMS],
    onMessage: (message) => messages.push(message),
    logger,
  });

  let disposed = false;
  const dispose = async () => {
    if (disposed) return;
    disposed = true;
    await session.cleanup();
    await host.close();
  };
  cleanups.push(dispose);

  const sendRequest = async (msg: SessionInboundMessage, auth: WorkerAuthority = authority) => {
    const startIndex = messages.length;
    await workerAdmission.run(auth, () => session.handleMessage(msg));
    return messages.slice(startIndex);
  };

  const waitIdle = (agentId: string) =>
    vi.waitFor(() => expect(runtime.agentManager.hasInFlightRun(agentId)).toBe(false));

  const switchResponse = async (
    msg: Omit<
      Extract<SessionInboundMessage, { type: "agent.provider.switch.request" }>,
      "type" | "requestId"
    > & { requestId?: string },
    auth: WorkerAuthority = authority,
  ) => {
    const requestId = msg.requestId ?? `req-${randomUUID().slice(0, 8)}`;
    const out = await sendRequest(
      { type: "agent.provider.switch.request", ...msg, requestId },
      auth,
    );
    return out.find((m) => m.type === "agent.provider.switch.response")?.payload;
  };

  const sendText = async (
    agentId: string,
    text: string,
    opts?: {
      messageId?: string;
      activeTurnBehavior?: "queue" | "interrupt" | "steer";
      auth?: WorkerAuthority;
    },
  ) => {
    const requestId = `req-${randomUUID().slice(0, 8)}`;
    const out = await sendRequest(
      {
        type: "send_agent_message_request",
        requestId,
        agentId,
        text,
        messageId: opts?.messageId ?? `msg-${randomUUID().slice(0, 8)}`,
        ...(opts?.activeTurnBehavior ? { activeTurnBehavior: opts.activeTurnBehavior } : {}),
      },
      opts?.auth,
    );
    return out.find((m) => m.type === "send_agent_message_response")?.payload;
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
    sendText,
    switchResponse,
    waitIdle,
    dispose,
  };
}

async function seedWorkerAgent(
  harness: Awaited<ReturnType<typeof createWorkerHarness>>,
  params: { agentId?: string; provider: "codex" | "omp"; title?: string },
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
    const harness = await createWorkerHarness({ root: await makeTempRoot("paseo-sw-e2e-") });
    const agentId = await seedWorkerAgent(harness, { provider: "codex", title: "Feature Work" });

    expect(await harness.sendText(agentId, "Investigate auth bug on Codex")).toMatchObject({
      accepted: true,
      error: null,
    });
    await harness.waitIdle(agentId);
    const codexSessionId = harness.codexClient.createdSessions[0]!.id;

    // Switch Codex -> OMP
    expect(
      await harness.switchResponse({
        agentId,
        provider: "omp",
        text: "Continue fixing auth bug on OMP",
        messageId: "msg-sw-1",
      }),
    ).toMatchObject({ accepted: true, agent: { id: agentId, provider: "omp" }, error: null });
    await harness.waitIdle(agentId);

    const ompTurn1 = harness.ompClient.createdSessions[0]!.receivedTurns[0]!;
    expect(ompTurn1.renderedText).toContain("<chat-history-summary>");
    expect(ompTurn1.renderedText).toContain("Investigate auth bug on Codex");
    expect(ompTurn1.renderedText).toContain("Continue fixing auth bug on OMP");

    await harness.host.agents.flush();
    expect((await harness.host.agents.get(agentId))?.previousSessions).toMatchObject([
      { provider: "codex", sessionId: codexSessionId },
    ]);

    // Follow-up normal turn runs on OMP
    expect(await harness.sendText(agentId, "Run tests on OMP")).toMatchObject({
      accepted: true,
      error: null,
    });
    await harness.waitIdle(agentId);
    expect(harness.ompClient.createdSessions[0]!.receivedTurns).toHaveLength(2);
    const ompSessionId = harness.ompClient.createdSessions[0]!.id;

    // Switch back OMP -> Codex
    expect(
      await harness.switchResponse({
        agentId,
        provider: "codex",
        text: "Final review on Codex",
        messageId: "msg-sw-2",
      }),
    ).toMatchObject({ accepted: true, agent: { id: agentId, provider: "codex" }, error: null });
    await harness.waitIdle(agentId);

    const codexTurnBack = harness.codexClient.createdSessions[1]!.receivedTurns[0]!;
    expect(codexTurnBack.renderedText).toContain("<chat-history-summary>");
    expect(codexTurnBack.renderedText).toContain("Run tests on OMP");
    expect(codexTurnBack.renderedText).toContain("Final review on Codex");

    await harness.host.agents.flush();
    const stored = await harness.host.agents.get(agentId);
    expect(stored?.provider).toBe("codex");
    expect(stored?.previousSessions?.map((s) => `${s.provider}:${s.sessionId}`)).toEqual([
      `codex:${codexSessionId}`,
      `omp:${ompSessionId}`,
    ]);
  });

  test("rejects uninstalled target provider, ap-custom target/source, and archived agents", async () => {
    const root = await makeTempRoot("paseo-sw-guards-");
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

    const ompAgentId = await seedWorkerAgent(ompOnly, { provider: "omp" });
    expect(
      await ompOnly.switchResponse({
        agentId: ompAgentId,
        provider: "codex",
        text: "try codex",
        messageId: "sw-uninstalled",
      }),
    ).toMatchObject({ accepted: false, error: expect.stringContaining("not installed") });

    const codexAgentId = await seedWorkerAgent(dual, { provider: "codex" });
    expect(
      await dual.switchResponse({
        agentId: codexAgentId,
        provider: AP_CONVERSATION_PROVIDER,
        text: "try ap custom",
        messageId: "sw-ap-target",
      }),
    ).toMatchObject({ accepted: false, error: expect.stringContaining("AP conversations") });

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
    expect(
      await dual.switchResponse({
        agentId: apAgentId,
        provider: "omp",
        text: "leave ap custom",
        messageId: "sw-ap-source",
      }),
    ).toMatchObject({ accepted: false, error: expect.stringContaining("AP conversations") });

    await dual.host.agents.update(codexAgentId, (rec) => ({
      ...rec,
      archivedAt: new Date().toISOString(),
    }));
    await dual.host.agents.flush();
    expect(
      await dual.switchResponse({
        agentId: codexAgentId,
        provider: "omp",
        text: "switch archived",
        messageId: "sw-archived",
      }),
    ).toMatchObject({ accepted: false, error: expect.stringContaining("archived") });
    expect((await dual.host.agents.get(codexAgentId))?.archivedAt).toBeTruthy();
  });

  test("queued switch and sendDirect->enqueueDirect switch via agent-delivery, preserve Desktop WorkerAuthority, enforce idempotency, and reopen held messages", async () => {
    const harness = await createWorkerHarness({ root: await makeTempRoot("paseo-sw-queue-") });
    const agentId = await seedWorkerAgent(harness, { provider: "codex" });
    const codexSession = harness.codexClient.createdSessions[0]!;
    const desktopA = new WorkerAuthority(harness.host, [...WORKER_PERMS]);

    const gate1 = codexSession.holdNextTurn();
    await harness.sendText(agentId, "Long Codex turn", { messageId: "msg-busy-1", auth: desktopA });
    expect(harness.runtime.agentManager.hasInFlightRun(agentId)).toBe(true);

    expect(
      await harness.switchResponse(
        {
          agentId,
          provider: "omp",
          text: "Queued switch to OMP",
          messageId: "sw-queued-1",
          activeTurnBehavior: "queue",
        },
        desktopA,
      ),
    ).toMatchObject({ accepted: true, deliveryStatus: "queued", messageId: "sw-queued-1" });

    // Idempotent retry + payload conflict
    expect(
      await harness.switchResponse(
        {
          agentId,
          provider: "omp",
          text: "Queued switch to OMP",
          messageId: "sw-queued-1",
          activeTurnBehavior: "queue",
        },
        desktopA,
      ),
    ).toMatchObject({ accepted: true, deliveryStatus: "queued", error: null });
    expect(
      await harness.switchResponse(
        {
          agentId,
          provider: "omp",
          text: "Different payload",
          messageId: "sw-queued-1",
          activeTurnBehavior: "queue",
        },
        desktopA,
      ),
    ).toMatchObject({
      accepted: false,
      error: expect.stringContaining("agent_request_key_conflict"),
    });

    gate1.resolve();
    await vi.waitFor(() => {
      expect(harness.ompClient.createdSessions).toHaveLength(1);
      expect(harness.ompClient.createdSessions[0]!.receivedTurns).toHaveLength(1);
    });
    await harness.waitIdle(agentId);
    expect(harness.ompClient.createdSessions[0]!.receivedTurns[0]!.authority).toBe(desktopA);
    expect(harness.runtime.agentManager.getAgent(agentId)?.provider).toBe("omp");

    // sendDirect -> enqueueDirect behind a Stop-held queued OMP message
    const ompSession = harness.ompClient.createdSessions[0]!;
    const desktopB = new WorkerAuthority(harness.host, [...WORKER_PERMS]);
    const gate2 = ompSession.holdNextTurn();
    await harness.sendText(agentId, "Busy OMP turn", { auth: desktopB });
    await harness.sendText(agentId, "Finish this on OMP first", {
      activeTurnBehavior: "queue",
      auth: desktopB,
    });
    await workerAdmission.run(desktopB, () => harness.runtime.agentManager.cancelAgentRun(agentId));
    gate2.resolve();
    await vi.waitFor(async () =>
      expect((await harness.runtime.agentMessages.list(agentId)).held).toBe(true),
    );

    expect(
      await harness.switchResponse(
        {
          agentId,
          provider: "codex",
          text: "Now switch back to Codex",
          messageId: "sw-direct-behind",
        },
        desktopB,
      ),
    ).toMatchObject({ accepted: true, deliveryStatus: "queued", messageId: "sw-direct-behind" });

    await vi.waitFor(() => {
      expect(harness.codexClient.createdSessions).toHaveLength(2);
      expect(harness.codexClient.createdSessions[1]!.receivedTurns).toHaveLength(1);
    });
    await harness.waitIdle(agentId);
    expect(
      ompSession.receivedTurns.some((t) => t.renderedText.includes("Finish this on OMP first")),
    ).toBe(true);
    expect(harness.codexClient.createdSessions[1]!.receivedTurns[0]!.authority).toBe(desktopB);
  });

  test("withdrawing a queued provider switch during createSession aborts before commit, while withdrawing after beforeCommit returns already_dispatching", async () => {
    const harness = await createWorkerHarness({ root: await makeTempRoot("paseo-sw-withdraw-") });
    const agentId = await seedWorkerAgent(harness, { provider: "codex" });
    const codexSession = harness.codexClient.createdSessions[0]!;

    // --- Part A: Withdraw while target OMP createSession is in flight ---
    const turn1Gate = codexSession.holdNextTurn();
    await harness.sendText(agentId, "Initial Codex work", { messageId: "msg-w-1" });

    const createStarted = Promise.withResolvers<void>();
    const createRelease = Promise.withResolvers<void>();
    harness.ompClient.onCreateSession = async () => {
      createStarted.resolve();
      await createRelease.promise;
    };

    expect(
      await harness.switchResponse({
        agentId,
        provider: "omp",
        text: "Switch that gets withdrawn",
        messageId: "sw-withdraw-race",
        activeTurnBehavior: "queue",
      }),
    ).toMatchObject({ accepted: true, deliveryStatus: "queued", messageId: "sw-withdraw-race" });

    // End turn 1 so queued switch begins target createSession, then withdraw before commit.
    turn1Gate.resolve();
    await createStarted.promise;

    const withdrawResult = await harness.runtime.agentMessages.withdraw(
      agentId,
      "sw-withdraw-race",
    );
    expect(withdrawResult.status).toBe("withdrawn");

    // Release createSession -> beforeCommit sees withdrawal, aborts before mutating provider, and closes targetSession.
    createRelease.resolve();
    await vi.waitFor(() => {
      expect(harness.ompClient.createdSessions).toHaveLength(1);
      expect(harness.ompClient.createdSessions[0]!.closed).toBe(true);
    });
    expect(harness.ompClient.createdSessions[0]!.receivedTurns).toHaveLength(0);
    expect(harness.runtime.agentManager.getAgent(agentId)?.provider).toBe("codex");
    expect(codexSession.closed).toBe(false);
    await harness.host.agents.flush();
    expect((await harness.host.agents.get(agentId))?.provider).toBe("codex");
    const rowsAfterWithdraw = await harness.runtime.agentManager.getTimelineRows(agentId);
    expect(rowsAfterWithdraw.some((row) => row.item.type === "provider_switch")).toBe(false);

    // --- Part B: Withdraw after beforeCommit transitioned SQLite to dispatching returns already_dispatching ---
    harness.ompClient.onCreateSession = undefined;
    const startTurnEntered = Promise.withResolvers<void>();
    const startTurnRelease = Promise.withResolvers<void>();
    harness.ompClient.onStartTurn = async () => {
      startTurnEntered.resolve();
      await startTurnRelease.promise;
    };

    const turn2Gate = codexSession.holdNextTurn();
    await harness.sendText(agentId, "Second Codex turn", { messageId: "msg-w-2" });
    expect(
      await harness.switchResponse({
        agentId,
        provider: "omp",
        text: "Switch already committed",
        messageId: "sw-withdraw-late",
        activeTurnBehavior: "queue",
      }),
    ).toMatchObject({ accepted: true, deliveryStatus: "queued", messageId: "sw-withdraw-late" });

    turn2Gate.resolve();
    await startTurnEntered.promise;

    const lateWithdraw = await harness.runtime.agentMessages.withdraw(agentId, "sw-withdraw-late");
    expect(lateWithdraw.status).toBe("already_dispatching");

    startTurnRelease.resolve();
    await harness.waitIdle(agentId);
    expect(harness.runtime.agentManager.getAgent(agentId)?.provider).toBe("omp");
    expect(harness.ompClient.createdSessions[1]!.receivedTurns).toHaveLength(1);
  });

  test("Central restart restores live queued switch on same Pod UID, drops live switch on Pod UID change (must-not-replay), and keeps Stop-held switch held", async () => {
    const root = await makeTempRoot("paseo-sw-restart-");

    // Part A: Same Pod UID restores & executes queued switch
    const h1 = await createWorkerHarness({ root, scope: "same-pod", podUid: "pod-same" });
    const agentSamePod = await seedWorkerAgent(h1, { provider: "codex" });
    const gate = h1.codexClient.createdSessions[0]!.holdNextTurn();
    await h1.sendText(agentSamePod, "Running before restart");
    await h1.switchResponse({
      agentId: agentSamePod,
      provider: "omp",
      text: "Switch after restart",
      messageId: "sw-same-1",
      activeTurnBehavior: "queue",
    });
    await h1.dispose();
    gate.resolve();

    const h1Restarted = await createWorkerHarness({ root, scope: "same-pod", podUid: "pod-same" });
    await vi.waitFor(() => {
      expect(h1Restarted.ompClient.createdSessions).toHaveLength(1);
      expect(h1Restarted.ompClient.createdSessions[0]!.receivedTurns).toHaveLength(1);
    });
    expect(h1Restarted.runtime.agentManager.getAgent(agentSamePod)?.provider).toBe("omp");
    await h1Restarted.dispose();

    // Part B: Pod UID change drops live queued & sendDirect->enqueueDirect switches, keeps Stop-held switch
    const h2 = await createWorkerHarness({ root, scope: "pod-change", podUid: "pod-old" });
    const agentLiveDrop = await seedWorkerAgent(h2, { provider: "codex" });
    const gateLive = h2.codexClient.createdSessions[0]!.holdNextTurn();
    await h2.sendText(agentLiveDrop, "Running on old pod");
    await h2.switchResponse({
      agentId: agentLiveDrop,
      provider: "omp",
      text: "Must not replay on new pod",
      messageId: "sw-live-drop",
      activeTurnBehavior: "queue",
    });

    const agentDirectDrop = await seedWorkerAgent(h2, { provider: "codex" });
    const directCodex = h2.codexClient.createdSessions[1]!;
    // Simulate a running turn on the old Pod that does not settle before the Pod is replaced.
    const gateDirect = directCodex.holdNextTurn({ ignoreInterrupt: true });
    await h2.sendText(agentDirectDrop, "Running before direct->queued");
    await h2.sendText(agentDirectDrop, "Queued Codex ahead", { activeTurnBehavior: "queue" });
    expect(
      await h2.switchResponse({
        agentId: agentDirectDrop,
        provider: "omp",
        text: "Direct switch converted to queued",
        messageId: "sw-direct-drop",
      }),
    ).toMatchObject({ accepted: true, deliveryStatus: "queued", messageId: "sw-direct-drop" });
    expect(
      (await h2.runtime.agentMessages.list(agentDirectDrop)).items.map((item) => item.id),
    ).toContain("sw-direct-drop");
    expect(h2.ompClient.createdSessions).toHaveLength(0);

    const agentHeldKeep = await seedWorkerAgent(h2, { provider: "codex" });
    const gateHeld = h2.codexClient.createdSessions[2]!.holdNextTurn();
    await h2.sendText(agentHeldKeep, "Running before Stop");
    await h2.switchResponse({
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
    await vi.waitFor(async () =>
      expect((await h2.runtime.agentMessages.list(agentHeldKeep)).held).toBe(true),
    );
    expect(h2.ompClient.createdSessions).toHaveLength(0);
    await h2.dispose();
    gateLive.resolve();
    gateDirect.resolve();

    const h2NewPod = await createWorkerHarness({ root, scope: "pod-change", podUid: "pod-new" });
    expect((await h2NewPod.runtime.agentMessages.list(agentLiveDrop)).items).toHaveLength(0);
    expect((await h2NewPod.runtime.agentMessages.list(agentDirectDrop)).items).toHaveLength(0);
    expect(h2NewPod.ompClient.createdSessions).toHaveLength(0);

    expect(
      await h2NewPod.switchResponse({
        agentId: agentLiveDrop,
        provider: "omp",
        text: "Must not replay on new pod",
        messageId: "sw-live-drop",
        activeTurnBehavior: "queue",
      }),
    ).toMatchObject({
      accepted: false,
      error: expect.stringContaining("agent_request_outcome_unknown"),
    });
    expect(
      await h2NewPod.switchResponse({
        agentId: agentDirectDrop,
        provider: "omp",
        text: "Direct switch converted to queued",
        messageId: "sw-direct-drop",
      }),
    ).toMatchObject({
      accepted: false,
      error: expect.stringContaining("agent_request_outcome_unknown"),
    });
    expect(h2NewPod.ompClient.createdSessions).toHaveLength(0);

    const heldQueue = await h2NewPod.runtime.agentMessages.list(agentHeldKeep);
    expect(heldQueue.held).toBe(true);
    expect(heldQueue.items.map((item) => item.id)).toEqual(["sw-held-keep"]);

    await workerAdmission.run(h2NewPod.authority, () =>
      h2NewPod.runtime.agentMessages.releaseHeld(agentHeldKeep),
    );
    await vi.waitFor(() => {
      expect(h2NewPod.ompClient.createdSessions).toHaveLength(1);
      expect(h2NewPod.ompClient.createdSessions[0]!.receivedTurns).toHaveLength(1);
    });
    expect(h2NewPod.runtime.agentManager.getAgent(agentHeldKeep)?.provider).toBe("omp");
  });

  test("repairs marker_committed crash locally on Worker history/load/restore/refresh without premature remote contact", async () => {
    const harness = await createWorkerHarness({ root: await makeTempRoot("paseo-sw-crash-") });
    const agentId = randomUUID();
    const now = new Date().toISOString();
    const fromPersistence: AgentPersistenceHandle = { provider: "codex", sessionId: "codex-old" };
    const targetPersistence: AgentPersistenceHandle = {
      provider: "omp",
      sessionId: "omp-new",
      nativeHandle: "/home/worker/.omp/agent/sessions/omp-new.jsonl",
    };
    const context = { summaryText: "prior summary", turnCount: 1, truncated: false, charCount: 13 };
    const commitCrashIntent = async (messageId: string) => {
      const scope = { agentId };
      const intent = await harness.host.timeline.beginProviderSwitch(scope, {
        messageId,
        fromProvider: "codex",
        fromPersistence,
        fromModel: "codex-model",
        toProvider: "omp",
        toConfig: { provider: "omp", cwd: harness.cwd },
        targetPersistence,
        context,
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
            context,
          },
        },
        targetPersistence,
      });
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
    await harness.host.timeline.open({ agentId });
    await commitCrashIntent("sw-crash-1");

    const storedHistory = await harness.runtime.agentManager.tryReadStoredWorkerHistory(agentId);
    expect(storedHistory?.provider).toBe("omp");
    expect(storedHistory?.persistence).toEqual(targetPersistence);
    expect(storedHistory?.previousSessions).toEqual([fromPersistence]);
    expect(harness.codexClient.resumeCalls).toBe(0);
    expect(harness.ompClient.resumeCalls).toBe(0);
    expect((await harness.host.timeline.describe({ agentId }))?.providerSwitch).toBeNull();

    // Repeat on refreshWorkerAgentSession -> repairs before scope check
    await harness.host.agents.update(agentId, (rec) => ({
      ...rec,
      provider: "codex",
      persistence: fromPersistence,
      lastStatus: "closed",
    }));
    await harness.host.agents.flush();
    await commitCrashIntent("sw-crash-2");
    await expect(
      workerAdmission.run(harness.authority, () =>
        harness.runtime.agentManager.refreshWorkerAgentSession(agentId, noPendingDelivery, false, {
          provider: "codex",
          workspaceId: harness.workspaceId,
          cwd: harness.cwd,
        }),
      ),
    ).rejects.toBeInstanceOf(WorkerRefreshScopeChangedError);
    expect((await harness.host.agents.get(agentId))?.provider).toBe("omp");
    expect(harness.ompClient.resumeCalls).toBe(0);
  });

  test("retrying a committed empty-segment switch on a historySession does NOT deadlock", async () => {
    const harness = await createWorkerHarness({ root: await makeTempRoot("paseo-sw-history-") });
    const agentId = await seedWorkerAgent(harness, { provider: "codex", title: "Retry Chat" });
    await harness.sendText(agentId, "Turn before switch");
    await harness.waitIdle(agentId);

    let failOnce = true;
    harness.ompClient.onStartTurn = () => {
      if (failOnce) {
        failOnce = false;
        throw new Error("transient omp start error");
      }
    };

    expect(
      await harness.switchResponse({
        agentId,
        provider: "omp",
        text: "First attempt on OMP",
        messageId: "sw-attempt-1",
      }),
    ).toMatchObject({ accepted: false, agent: { id: agentId, provider: "omp" } });

    await workerAdmission.run(harness.authority, () =>
      harness.runtime.agentManager.closeAgent(agentId),
    );
    await workerAdmission.run(harness.authority, () =>
      harness.runtime.agentManager.loadWorkerAgentSession(agentId, { purpose: "history" }),
    );

    expect(
      await harness.switchResponse({
        agentId,
        provider: "omp",
        text: "Retry attempt on OMP",
        messageId: "sw-attempt-2",
      }),
    ).toMatchObject({ accepted: true, agent: { id: agentId, provider: "omp" }, error: null });
    await harness.waitIdle(agentId);
    const latestOmp = harness.ompClient.resumedSessions.at(-1)!;
    expect(latestOmp.receivedTurns[0]!.renderedText).toContain("<chat-history-summary>");
    expect(latestOmp.receivedTurns[0]!.renderedText).toContain("Retry attempt on OMP");
  });

  test("handles unmaterialized Worker OMP sessions on dormant 0-turn OMP->Codex switch and empty post-switch Codex->OMP retry/reload", async () => {
    const harness = await createWorkerHarness({ root: await makeTempRoot("paseo-sw-omp-unmat-") });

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

    expect(
      await harness.switchResponse({
        agentId: dormantOmpId,
        provider: "codex",
        text: "Start on Codex instead",
        messageId: "sw-dormant-omp",
      }),
    ).toMatchObject({
      accepted: true,
      agent: { id: dormantOmpId, provider: "codex" },
      error: null,
    });
    await harness.waitIdle(dormantOmpId);

    // 2. Empty post-switch Codex -> OMP segment where OMP session file is unmaterialized
    const postSwitchId = await seedWorkerAgent(harness, {
      provider: "codex",
      title: "Preserved Switch Title",
    });
    await harness.sendText(postSwitchId, "Prior Codex turn");
    await harness.waitIdle(postSwitchId);

    let failOmpTurn = true;
    harness.ompClient.onStartTurn = () => {
      if (failOmpTurn) {
        failOmpTurn = false;
        throw new Error("omp died before writing session file");
      }
    };
    await harness.switchResponse({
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
    expect(
      await harness.switchResponse({
        agentId: postSwitchId,
        provider: "omp",
        text: "Attempt 2 succeeds",
        messageId: "sw-omp-unmat-2",
      }),
    ).toMatchObject({ accepted: true, agent: { id: postSwitchId, provider: "omp" }, error: null });
    await harness.waitIdle(postSwitchId);
    expect((await harness.host.agents.get(postSwitchId))?.title).toBe("Preserved Switch Title");
  });

  test("re-applies per-provider browser tool policy in both directions (Codex workerBrowser:false <-> OMP browser enabled)", async () => {
    const root = await makeTempRoot("paseo-sw-policy-");
    const scope = "worker-tool-policy";
    const hostHome = join(root, "logical-hosts", `host-${scope}`);
    await mkdir(hostHome, { recursive: true });
    await writeFile(
      join(hostHome, "config.json"),
      JSON.stringify({
        daemon: { tools: { enabled: true, groups: { orchestration: true, browser: true } } },
        agents: { providers: { codex: { paseoTools: { workerBrowser: false } }, omp: {} } },
      }),
    );
    const harness = await createWorkerHarness({ root, scope });
    const agentId = await seedWorkerAgent(harness, { provider: "codex" });
    const hasBrowser = (s: FakeWorkerSession) =>
      [...(s.launchContext?.paseoTools?.tools.keys() ?? [])].some((name) =>
        name.startsWith("browser_"),
      );

    expect(hasBrowser(harness.codexClient.createdSessions[0]!)).toBe(false);

    await harness.switchResponse({
      agentId,
      provider: "omp",
      text: "Use browser on OMP",
      messageId: "sw-policy-1",
    });
    await harness.waitIdle(agentId);
    expect(hasBrowser(harness.ompClient.createdSessions[0]!)).toBe(true);

    await harness.switchResponse({
      agentId,
      provider: "codex",
      text: "Back to Codex without browser",
      messageId: "sw-policy-2",
    });
    await harness.waitIdle(agentId);
    expect(hasBrowser(harness.codexClient.createdSessions[1]!)).toBe(false);
  });

  test("rewind after switch is bounded to active segment and scoped CP refreshActiveAgent reports scope-changed for old provider", async () => {
    const harness = await createWorkerHarness({ root: await makeTempRoot("paseo-sw-rewind-") });
    const agentId = await seedWorkerAgent(harness, { provider: "codex" });

    await harness.sendText(agentId, "Codex prompt 1", { messageId: "msg-rw-codex-1" });
    await harness.waitIdle(agentId);
    await harness.switchResponse({
      agentId,
      provider: "omp",
      text: "OMP prompt 1",
      messageId: "msg-rw-omp-1",
    });
    await harness.waitIdle(agentId);
    await harness.sendText(agentId, "OMP prompt 2", { messageId: "msg-rw-omp-2" });
    await harness.waitIdle(agentId);

    await expect(
      workerAdmission.run(harness.authority, () =>
        harness.runtime.agentManager.rewind(agentId, "msg-rw-codex-1", "conversation"),
      ),
    ).rejects.toBeInstanceOf(TimelineRewindSegmentBoundaryError);
    await workerAdmission.run(harness.authority, () =>
      harness.runtime.agentManager.rewind(agentId, "msg-rw-omp-2", "conversation"),
    );

    await expect(
      workerAdmission.run(harness.authority, () =>
        harness.runtime.agentManager.refreshWorkerAgentSession(agentId, noPendingDelivery, false, {
          provider: "codex",
          workspaceId: harness.workspaceId,
          cwd: harness.cwd,
        }),
      ),
    ).rejects.toBeInstanceOf(WorkerRefreshScopeChangedError);
  });

  test("rejected direct provider switch behind Stop-held messages leaves prior messages held in memory and SQLite", async () => {
    const harness = await createWorkerHarness({ root: await makeTempRoot("paseo-sw-held-") });
    const agentId = await seedWorkerAgent(harness, { provider: "codex" });
    const codexSession = harness.codexClient.createdSessions[0]!;
    const gate = codexSession.holdNextTurn();

    await harness.sendText(agentId, "Running turn");
    await harness.sendText(agentId, "Stay held if switch fails", {
      messageId: "msg-stay-held",
      activeTurnBehavior: "queue",
    });
    await workerAdmission.run(harness.authority, () =>
      harness.runtime.agentManager.cancelAgentRun(agentId),
    );
    gate.resolve();
    await vi.waitFor(async () =>
      expect((await harness.runtime.agentMessages.list(agentId)).held).toBe(true),
    );

    const turnsBefore = codexSession.receivedTurns.length;
    const enqueueSpy = vi
      .spyOn(harness.host.agentMessageQueueStore, "enqueue")
      .mockResolvedValueOnce({ status: "full", limit: 1 });
    try {
      expect(
        await harness.switchResponse({
          agentId,
          provider: "omp",
          text: "Rejected due to full queue",
          messageId: "sw-full-1",
        }),
      ).toMatchObject({ accepted: false, error: expect.stringContaining("queued messages") });
    } finally {
      enqueueSpy.mockRestore();
    }

    const memQueue = await harness.runtime.agentMessages.list(agentId);
    expect(memQueue.held).toBe(true);
    expect(memQueue.items).toMatchObject([{ id: "msg-stay-held", held: true }]);
    const persistedRows = await harness.host.agentMessageQueueStore.listByRecipient(agentId);
    expect(persistedRows).toMatchObject([{ id: "msg-stay-held", held: true }]);
    expect(codexSession.receivedTurns).toHaveLength(turnsBefore);
    expect(harness.ompClient.createdSessions).toHaveLength(0);
  });

  test("combines uploaded > 1 MiB images and mixed Markdown documents across direct and queued provider switches fail-closed", async () => {
    const harness = await createWorkerHarness({ root: await makeTempRoot("paseo-sw-images-") });
    const agentId = await seedWorkerAgent(harness, { provider: "codex" });
    await harness.sendText(agentId, "Initial Codex context");
    await harness.waitIdle(agentId);

    const largePng = makeNoisyPngBytes(1100, 1100);
    expect(largePng.byteLength).toBeGreaterThan(2 * 1024 * 1024);
    const uploadedImg = await seedUpload(
      harness.host.home,
      "screenshot.png",
      largePng,
      "image/png",
      "image",
    );
    const spoofedImg = await seedUpload(
      harness.host.home,
      "spoof.png",
      "<svg xmlns='http://www.w3.org/2000/svg'/>",
      "image/png",
      "image",
    );

    // 1. Spoofed uploaded image is rejected fail-closed BEFORE switching provider.
    expect(
      await harness.switchResponse({
        agentId,
        provider: "omp",
        text: "Inspect spoofed image",
        messageId: "sw-img-spoof",
        attachments: [spoofedImg],
      }),
    ).toMatchObject({ accepted: false, error: expect.stringMatching(/raster image/i) });
    expect(harness.runtime.agentManager.getAgent(agentId)?.provider).toBe("codex");
    expect(harness.ompClient.createdSessions).toHaveLength(0);

    // 2. X01: Direct Codex -> OMP switch with > 1 MiB uploaded image auto-compresses to <= 1 MiB.
    expect(
      await harness.switchResponse({
        agentId,
        provider: "omp",
        text: "Inspect this large screenshot on OMP",
        messageId: "sw-img-direct",
        attachments: [uploadedImg],
      }),
    ).toMatchObject({ accepted: true, agent: { id: agentId, provider: "omp" }, error: null });
    await harness.waitIdle(agentId);

    const ompTurn = harness.ompClient.createdSessions[0]!.receivedTurns[0]!;
    expect(ompTurn.renderedText).toContain("<chat-history-summary>");
    expect(ompTurn.renderedText).toContain("Inspect this large screenshot on OMP");
    expect(Array.isArray(ompTurn.prompt)).toBe(true);
    const ompImgBlock = (ompTurn.prompt as Exclude<AgentPromptInput, string>).find(
      (b): b is { type: "image"; data: string; mimeType: string } => b.type === "image",
    );
    expect(ompImgBlock).toBeDefined();
    expect(() => validateWorkerImage(ompImgBlock!)).not.toThrow();
    expect(Buffer.from(ompImgBlock!.data, "base64").byteLength).toBeLessThanOrEqual(1024 * 1024);
    const directTimeline = await harness.runtime.agentManager.getTimelineRows(agentId);
    const directUserRow = directTimeline.find(
      (row) => row.item.type === "user_message" && row.item.clientMessageId === "sw-img-direct",
    );
    expect(directUserRow?.item).toMatchObject({
      type: "user_message",
      images: [expect.objectContaining({ id: uploadedImg.id, fileName: "screenshot.png" })],
    });

    // 3. X02: Queued OMP -> Codex switch with both > 1 MiB uploaded image and Markdown document.
    const docUpload = await seedUpload(
      harness.host.home,
      "design.md",
      "# Switch Notes\nKeep all context.\n",
      "text/markdown",
    );
    const ompSession = harness.ompClient.createdSessions[0]!;
    const busyGate = ompSession.holdNextTurn();
    await harness.sendText(agentId, "Finish OMP work first");

    expect(
      await harness.switchResponse({
        agentId,
        provider: "codex",
        text: "Review notes and screenshot on Codex",
        messageId: "sw-img-queued-mixed",
        activeTurnBehavior: "queue",
        attachments: [docUpload, uploadedImg],
      }),
    ).toMatchObject({
      accepted: true,
      deliveryStatus: "queued",
      messageId: "sw-img-queued-mixed",
      error: null,
    });

    busyGate.resolve();
    await vi.waitFor(() => {
      expect(harness.codexClient.createdSessions).toHaveLength(2);
      expect(harness.codexClient.createdSessions[1]!.receivedTurns).toHaveLength(1);
    });
    await harness.waitIdle(agentId);

    const codexTurn = harness.codexClient.createdSessions[1]!.receivedTurns[0]!;
    expect(codexTurn.renderedText).toContain("<chat-history-summary>");
    expect(codexTurn.renderedText).toContain("# Switch Notes\nKeep all context.");
    expect(codexTurn.renderedText).toContain("Review notes and screenshot on Codex");
    const codexImgBlock = (codexTurn.prompt as Exclude<AgentPromptInput, string>).find(
      (b): b is { type: "image"; data: string; mimeType: string } => b.type === "image",
    );
    expect(codexImgBlock).toBeDefined();
    expect(() => validateWorkerImage(codexImgBlock!)).not.toThrow();
    expect(Buffer.from(codexImgBlock!.data, "base64").byteLength).toBeLessThanOrEqual(1024 * 1024);
    const queuedTimeline = await harness.runtime.agentManager.getTimelineRows(agentId);
    const queuedUserRow = queuedTimeline.find(
      (row) =>
        row.item.type === "user_message" && row.item.clientMessageId === "sw-img-queued-mixed",
    );
    expect(queuedUserRow?.item).toMatchObject({
      type: "user_message",
      images: [expect.objectContaining({ id: uploadedImg.id, fileName: "screenshot.png" })],
    });
  }, 30_000);
});
