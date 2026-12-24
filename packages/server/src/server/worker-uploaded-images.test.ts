import { randomUUID } from "node:crypto";
import { mkdir, readdir, realpath, symlink, writeFile } from "node:fs/promises";
import { join } from "node:path";
import photon from "@silvia-odwyer/photon-node";
import {
  decodeFileTransferFrame,
  encodeFileTransferFrame,
  FileTransferOpcode,
  type FileTransferFrame,
} from "@getpaseo/protocol/binary-frames/index";
import type {
  AgentAttachment,
  SessionOutboundMessage,
  UploadedFileAttachment,
} from "@getpaseo/protocol/messages";
import pino from "pino";
import { afterEach, describe, expect, test, vi } from "vitest";
import { createTempDir, removeTempDir } from "../test-utils/temp-dir.js";
import { ProjectConfigStore } from "../utils/paseo-config-file.js";
import type { AgentManager } from "./agent/agent-manager.js";
import type { AgentPromptInput } from "./agent/agent-sdk-types.js";
import { AgentStorage } from "./agent/agent-storage.js";
import { ImageTooLargeError } from "./agent/preprocess-image.js";
import { buildAgentPrompt, resolveAgentPrompt } from "./agent/prompt-attachments.js";
import { codexAppServerTurnInputFromPrompt } from "./agent/providers/codex-app-server-agent.js";
import { OmpAgentClient } from "./agent/providers/omp/agent.js";
import { OmpCliRuntime } from "./agent/providers/omp/cli-runtime.js";
import { FakeOmp } from "./agent/providers/omp/test-utils/fake-omp.js";
import {
  checkWorkerImageUpload,
  MAX_WORKER_UPLOADED_IMAGE_BYTES,
  validateWorkerImage,
  WORKER_IMAGE_PREPROCESS_LIMITS,
} from "./agent/providers/worker-inline-images.js";
import { hasWorkerDocument } from "./agent/worker-text-input.js";
import { AP_CONVERSATION_PROVIDER } from "./ap-conversations.js";
import { CheckoutDiffManager } from "./checkout-diff-manager.js";
import { DaemonConfigStore } from "./daemon-config-store.js";
import { DaemonStateGuard } from "./daemon-state-guard.js";
import { DownloadTokenStore } from "./file-download/token-store.js";
import { FileObserver } from "./file-explorer/observer.js";
import { LogicalHost } from "./logical-hosts.js";
import { fingerprintMessageRequest } from "./message-receipts/index.js";
import { WorkerAuthority, workerAdmission } from "./paseo-admission.js";
import type { ScheduleService } from "./schedule/service.js";
import { Session } from "./session.js";
import { WorkspaceFilesSession } from "./session/files/workspace-files-session.js";
import type { SessionDelivery } from "./session/owned-subscriptions/index.js";
import { ApConversationSession } from "./session/worker/ap-conversation-session.js";
import { prepareWorkerAttachments } from "./session/worker/worker-host-policy.js";
import { createStub } from "./test-utils/class-mocks.js";
import {
  createAgentMessageDeliveryStub,
  createMessageReceiptsStub,
  createProviderSnapshotManagerStub,
} from "./test-utils/session-stubs.js";
import { sendWorkerMessage } from "./worker-message-send.js";
import type { WorkspaceAutoName } from "./workspace-auto-name.js";
import {
  createPersistedProjectRecord,
  createPersistedWorkspaceRecord,
  FileBackedProjectRegistry,
  FileBackedWorkspaceRegistry,
} from "./workspace-registry.js";
import { createWorkspaceRuntimeStore } from "./workspace-runtime-store/index.js";

const logger = pino({ level: "silent" });
const NOW = "2026-06-01T00:00:00.000Z";
const WORKER_PERMS = ["daemon.read", "workspace.read", "workspace.write"] as const;
const TINY_PNG = Buffer.from(
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aRX0AAAAASUVORK5CYII=",
  "base64",
);

const cleanups: Array<() => Promise<void>> = [];

afterEach(async () => {
  for (const fn of cleanups.splice(0).toReversed()) await fn();
});

function admitWorkerSend<T>(
  host: LogicalHost,
  agentId: string,
  authority: WorkerAuthority,
  run: () => Promise<T>,
): Promise<T> {
  return host.admitSend(agentId, () => workerAdmission.run(authority, run));
}

async function makeTempHome(prefix: string): Promise<string> {
  const dir = await realpath(await createTempDir(prefix, { cleanup: "manual" }));
  cleanups.push(() => removeTempDir(dir));
  return dir;
}

async function* emptyAsyncStream() {}

function bindMockTurnStart(
  promptStart: { bind(run: unknown): void } | undefined,
  token: string,
  turnId: string,
): void {
  promptStart?.bind({
    token,
    kind: "foreground",
    notificationOnly: false,
    notificationOnlySources: null,
    holdsRewind: false,
    stagedEvents: [],
    start: { status: "started", turnId },
    turnStartedPromise: Promise.resolve(),
    resolveTurnStarted: () => {},
    settled: false,
    settledPromise: new Promise<void>(() => {}),
    resolveSettled: () => {},
  });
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

function makeOversizedGifBytes(bodyBytes = 1_200_000): Buffer {
  const buf = Buffer.alloc(13 + bodyBytes, 0x2a);
  buf.write("GIF89a", 0, "ascii");
  buf.writeUInt16LE(100, 6);
  buf.writeUInt16LE(100, 8);
  return buf;
}

function makePngHeaderBomb(width: number, height: number): Buffer {
  const header = Buffer.alloc(32, 0xa5);
  Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]).copy(header, 0);
  header.writeUInt32BE(13, 8);
  header.write("IHDR", 12, "ascii");
  header.writeUInt32BE(width, 16);
  header.writeUInt32BE(height, 20);
  return header;
}

function uploadFrame(args: Parameters<typeof encodeFileTransferFrame>[0]): FileTransferFrame {
  const frame = decodeFileTransferFrame(encodeFileTransferFrame(args));
  if (!frame) throw new Error("Expected a file transfer frame");
  return frame;
}

async function seedUpload(
  home: string,
  fileName: string,
  bytes: Buffer | string,
  mimeType = "image/png",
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

function findPayload<T extends SessionOutboundMessage["type"]>(
  messages: readonly SessionOutboundMessage[],
  type: T,
  requestId: string,
): Extract<SessionOutboundMessage, { type: T }>["payload"] | undefined {
  const msg = messages.find(
    (m): m is Extract<SessionOutboundMessage, { type: T }> =>
      m.type === type &&
      "requestId" in m.payload &&
      (m.payload as { requestId?: string }).requestId === requestId,
  );
  return msg?.payload;
}

function createWorkerLogicalHost(
  root: string,
  scope: string,
  podUid: string,
  providers: ("codex" | "omp")[] = ["codex", "omp"],
): LogicalHost {
  const host = new LogicalHost(
    { scope, serverId: `srv_${scope.slice(4)}`, hostname: `${scope}.example.internal` },
    root,
    logger,
    {
      target: {
        url: "wss://worker.example.internal/v1/process",
        tlsServerName: "worker.example.internal",
        podUid,
        workerCaFile: "unused",
        clientCertFile: "unused",
        clientKeyFile: "unused",
      },
      providers,
    },
  );
  cleanups.push(() => host.close());
  return host;
}

function createWorkerSession(input: {
  paseoHome: string;
  logicalHost?: LogicalHost;
  messages?: SessionOutboundMessage[];
}) {
  const messages = input.messages ?? [];
  const fileObserver = new FileObserver();
  const projectConfigStore = new ProjectConfigStore({ fileObserver, logger });
  const host = input.logicalHost;
  const runtime = host?.getWorkerRuntime();
  const session = new Session({
    clientId: `client-${randomUUID()}`,
    permissions: [...WORKER_PERMS, "workspace.manage"],
    onMessage: (msg) => messages.push(msg),
    logger,
    downloadTokenStore: new DownloadTokenStore({ ttlMs: 60_000 }),
    paseoHome: input.paseoHome,
    worktreesRoot: join(input.paseoHome, "worktrees"),
    agentStorage: host?.agents ?? new AgentStorage(join(input.paseoHome, "agents"), logger),
    projectRegistry:
      host?.projects ??
      new FileBackedProjectRegistry(join(input.paseoHome, "projects", "projects.json"), logger),
    workspaceRegistry:
      host?.workspaces ??
      new FileBackedWorkspaceRegistry(join(input.paseoHome, "projects", "workspaces.json"), logger),
    agentManager:
      runtime?.agentManager ??
      createStub<AgentManager>({
        subscribe: () => () => {},
        onStop: () => () => {},
        listAgents: () => [],
        getAgent: () => undefined,
        getPendingPermissions: () => [],
        setQueuedFollowUpHook: () => {},
        releasePendingTurnClaim: () => {},
        getTimelineRows: async () => [],
      }),
    daemonConfigStore:
      host?.configStore ??
      new DaemonConfigStore(
        input.paseoHome,
        {
          relay: { enabled: false },
          mcp: { enabled: false, injectIntoAgents: false },
          usage: { enabled: false },
          browserTools: { enabled: false },
          metadataGeneration: { providers: [] },
          autoArchiveAfterMerge: false,
          enableTerminalAgentHooks: false,
          appendSystemPrompt: "",
          providers: {},
          agentProfiles: [],
        },
        logger,
      ),
    agentMessages: runtime?.agentMessages ?? createAgentMessageDeliveryStub(),
    messageReceipts: runtime?.messageReceipts ?? createMessageReceiptsStub(),
    creationService: runtime?.creationService,
    scheduleService: createStub<ScheduleService>({}),
    checkoutDiffManager: createStub<CheckoutDiffManager>({
      subscribe: () => {},
      scheduleRefreshForCwd: () => {},
    }),
    workspaceRuntimeStore: createWorkspaceRuntimeStore(),
    workspaceAutoName: createStub<WorkspaceAutoName>({
      scheduleForDirectory: () => {},
      scheduleForWorktree: () => {},
    }),
    providerSnapshotManager: createProviderSnapshotManagerStub().manager,
    workspaceFileObserver: fileObserver,
    projectConfigStore,
    logicalHost: host,
    workerHost: true,
  });
  let disposed = false;
  const dispose = async () => {
    if (disposed) return;
    disposed = true;
    await session.cleanup();
    projectConfigStore.dispose();
    fileObserver.dispose();
  };
  cleanups.push(dispose);
  return { session, messages, dispose };
}

function requestUpload(
  session: Session,
  source: object,
  requestId: string,
  fileName: string,
  mimeType: string,
  size: number,
) {
  return session.handleMessage(
    { type: "file.upload.request", requestId, fileName, mimeType, size, modifiedAt: NOW },
    source,
  );
}

async function uploadFileOverSession(input: {
  session: Session;
  messages: SessionOutboundMessage[];
  source: object;
  requestId: string;
  fileName: string;
  mimeType: string;
  bytes: Buffer;
}) {
  await requestUpload(
    input.session,
    input.source,
    input.requestId,
    input.fileName,
    input.mimeType,
    input.bytes.byteLength,
  );
  const early = findPayload(input.messages, "file.upload.response", input.requestId);
  if (early) return early;

  await input.session.handleBinaryFrame(
    {
      kind: "file_transfer",
      frame: uploadFrame({
        opcode: FileTransferOpcode.FileBegin,
        requestId: input.requestId,
        metadata: {
          mime: input.mimeType,
          size: input.bytes.byteLength,
          encoding: "binary",
          modifiedAt: NOW,
          fileName: input.fileName,
        },
      }),
    },
    input.source,
  );
  for (let offset = 0; offset < input.bytes.byteLength; offset += 256 * 1024) {
    await input.session.handleBinaryFrame(
      {
        kind: "file_transfer",
        frame: uploadFrame({
          opcode: FileTransferOpcode.FileChunk,
          requestId: input.requestId,
          payload: input.bytes.subarray(offset, offset + 256 * 1024),
        }),
      },
      input.source,
    );
  }
  await input.session.handleBinaryFrame(
    {
      kind: "file_transfer",
      frame: uploadFrame({ opcode: FileTransferOpcode.FileEnd, requestId: input.requestId }),
    },
    input.source,
  );
  const resp = findPayload(input.messages, "file.upload.response", input.requestId);
  if (!resp) throw new Error(`Missing file.upload.response for ${input.requestId}`);
  return resp;
}

describe("Worker uploadedImageAttachments", () => {
  test("uploads > 1 MiB PNG, auto-compresses to <= 1 MiB, and delivers cleanly to Codex inline and OMP vision", async () => {
    const home = await makeTempHome("paseo-worker-large-img-");
    const { session, messages } = createWorkerSession({ paseoHome: home });
    const largePng = makeNoisyPngBytes(1100, 1100);
    expect(largePng.byteLength).toBeGreaterThan(2 * 1024 * 1024);

    const source = {};
    const upload = await uploadFileOverSession({
      session,
      messages,
      source,
      requestId: "req-large-png",
      fileName: "C:\\Users\\demo\\screenshot.png",
      mimeType: "image/png",
      bytes: largePng,
    });
    expect(upload.error).toBeNull();
    expect(upload.file?.fileName).toBe("screenshot.png");

    // Clipboard `.img` fallback filename with raster MIME is also accepted.
    const clipboardUpload = await uploadFileOverSession({
      session,
      messages,
      source,
      requestId: "req-clipboard-img",
      fileName: "clipboard-item.img",
      mimeType: "image/png",
      bytes: TINY_PNG,
    });
    expect(clipboardUpload.error).toBeNull();
    expect(clipboardUpload.file?.fileName).toBe("clipboard-item.img");

    const imageAttachment: UploadedFileAttachment & { role: "image" } = {
      ...upload.file!,
      role: "image",
    };
    const resolved = await resolveAgentPrompt({
      paseoHome: home,
      text: "Inspect this screenshot",
      attachments: [imageAttachment],
      imageLimits: WORKER_IMAGE_PREPROCESS_LIMITS,
      strictUploadedImages: true,
      logger,
    });

    const imageBlock = (resolved.prompt as Exclude<AgentPromptInput, string>).find(
      (b): b is { type: "image"; data: string; mimeType: string } => b.type === "image",
    );
    expect(imageBlock).toBeDefined();
    expect(() => validateWorkerImage(imageBlock!)).not.toThrow();
    expect(Buffer.from(imageBlock!.data, "base64").byteLength).toBeLessThanOrEqual(1024 * 1024);

    // Fingerprint preserves raw un-preprocessed bytes + canonical path + actual size.
    expect(resolved.fingerprintUploadedImages).toEqual([
      {
        id: imageAttachment.id,
        fileName: "screenshot.png",
        mimeType: "image/png",
        size: largePng.byteLength,
        path: await realpath(imageAttachment.path),
      },
    ]);
    const rawPrompt = buildAgentPrompt("Inspect this screenshot", [
      { data: largePng.toString("base64"), mimeType: "image/png" },
    ]);
    expect(
      fingerprintMessageRequest({
        prompt: resolved.fingerprintPrompt,
        uploadedImages: resolved.fingerprintUploadedImages,
        sessionMode: undefined,
        activeTurnBehavior: "interrupt",
      }),
    ).toBe(
      fingerprintMessageRequest({
        prompt: rawPrompt,
        uploadedImages: resolved.fingerprintUploadedImages,
        sessionMode: undefined,
        activeTurnBehavior: "interrupt",
      }),
    );

    // Deliver to Codex inline transport.
    const codexInput = await codexAppServerTurnInputFromPrompt(resolved.prompt, logger, "inline");
    expect(codexInput).toContainEqual({
      type: "image",
      url: `data:${imageBlock!.mimeType};base64,${imageBlock!.data}`,
    });

    // Deliver to Worker OMP vision model, and verify OMP defense-in-depth rejects over-limit images.
    const fakeOmp = new FakeOmp();
    const startOmpSpy = vi
      .spyOn(OmpCliRuntime.prototype, "startSession")
      .mockImplementation((input) => fakeOmp.startSession(input));
    const setupVision = () =>
      fakeOmp.queueSessionSetup((s) => {
        s.state = {
          ...s.state,
          model: { provider: "openai", id: "vision-1", input: ["text", "image"] },
        };
      });
    setupVision();
    setupVision();
    const ompClient = new OmpAgentClient({
      logger,
      launchWorker: () => {
        throw new Error("unexpected real worker launch");
      },
    });
    const ompSession = await ompClient.createSession(
      { provider: "omp", cwd: "/workspace" },
      { agentId: "worker-omp-vision-1" },
    );
    const ompSession2 = await ompClient.createSession(
      { provider: "omp", cwd: "/workspace" },
      { agentId: "worker-omp-vision-2" },
    );
    try {
      const ompPromptSpy = vi.spyOn(fakeOmp.latestSession(), "prompt");
      // latestSession() points to ompSession2; use sessions[0] for ompSession.
      const firstFake = fakeOmp.sessions[0]!;
      const firstPromptSpy = vi.spyOn(firstFake, "prompt");
      await ompSession.startTurn(resolved.prompt);
      await vi.waitFor(() => expect(firstFake.prompts).toHaveLength(1));
      expect(firstFake.prompts[0]).toMatchObject({
        message: "Inspect this screenshot",
        imageCount: 1,
      });
      expect(firstPromptSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          images: [{ type: "image", data: imageBlock!.data, mimeType: imageBlock!.mimeType }],
        }),
      );
      expect(ompPromptSpy).not.toHaveBeenCalled();

      await expect(
        ompSession2.startTurn([
          { type: "image", data: "A".repeat(1_400_004), mimeType: "image/png" },
        ]),
      ).rejects.toThrow(/exceeds 1 MiB/);
      await expect(
        ompSession2.startTurn(
          Array.from({ length: 5 }, () => ({
            type: "image" as const,
            data: TINY_PNG.toString("base64"),
            mimeType: "image/png",
          })),
        ),
      ).rejects.toThrow(/at most 4/);
    } finally {
      await ompSession2.close();
      await ompSession.close();
      startOmpSpy.mockRestore();
    }
  }, 30_000);

  test("partitions mixed text document and uploaded image without rejecting the image", async () => {
    const home = await makeTempHome("paseo-worker-mixed-");
    const { session, messages } = createWorkerSession({ paseoHome: home });
    const source = {};
    const docUpload = await uploadFileOverSession({
      session,
      messages,
      source,
      requestId: "req-doc",
      fileName: "notes.md",
      mimeType: "text/markdown",
      bytes: Buffer.from("# Architecture\nDetails here.\n"),
    });
    const imgUpload = await uploadFileOverSession({
      session,
      messages,
      source,
      requestId: "req-img",
      fileName: "diagram.png",
      mimeType: "image/png",
      bytes: TINY_PNG,
    });
    expect(docUpload.error).toBeNull();
    expect(imgUpload.error).toBeNull();

    const mixed: AgentAttachment[] = [docUpload.file!, { ...imgUpload.file!, role: "image" }];
    const prepared = await prepareWorkerAttachments({
      paseoHome: home,
      provider: "codex",
      text: "Compare doc and diagram",
      attachments: mixed,
    });
    expect(prepared.text).toBe("");
    expect(prepared.attachments).toHaveLength(2);

    const resolved = await resolveAgentPrompt({
      paseoHome: home,
      text: prepared.text,
      attachments: prepared.attachments,
      imageLimits: WORKER_IMAGE_PREPROCESS_LIMITS,
      strictUploadedImages: true,
      logger,
    });
    expect(hasWorkerDocument(resolved.prompt)).toBe(true);
    const blocks = resolved.prompt as Exclude<AgentPromptInput, string>;
    expect(blocks.some((b) => b.type === "image")).toBe(true);
    expect(
      blocks.some((b) => b.type === "text" && b.text.includes("# Architecture\nDetails here.")),
    ).toBe(true);
  });

  test("queues, persists across LogicalHost restart, compresses, and isolates uploaded image turns", async () => {
    const root = await makeTempHome("paseo-worker-queued-img-");
    const scope = "ctr-000000000011";
    const workspaceId = "wks_0000000000000011";
    const agentId = "agent-queued-img";
    const host1 = createWorkerLogicalHost(root, scope, "pod-1", ["codex"]);
    await host1.start();
    await host1.workspaces.upsert(
      createPersistedWorkspaceRecord({
        workspaceId,
        serverId: host1.identity.serverId,
        projectId: "prj-1",
        displayName: "Workspace",
        cwd: "/workspace",
        kind: "directory",
        createdAt: NOW,
        updatedAt: NOW,
      }),
    );
    await host1.agents.upsert({
      id: agentId,
      provider: "codex",
      cwd: "/workspace",
      workspaceId,
      config: {},
      createdAt: NOW,
      updatedAt: NOW,
      lastUserMessageAt: null,
      title: "Agent",
      persistence: { provider: "codex", sessionId: "thr-1" },
    });
    await host1.agents.flush();

    const runtime1 = host1.getWorkerRuntime()!;
    vi.spyOn(runtime1.agentManager, "hasInFlightRun").mockReturnValue(true);
    vi.spyOn(runtime1.agentManager, "canSteer").mockReturnValue(false);
    vi.spyOn(runtime1.agentManager, "hasPendingPermissions").mockReturnValue(false);
    vi.spyOn(runtime1.agentManager, "tryRunOutOfBand").mockResolvedValue(false);

    const largePng = makeNoisyPngBytes(1100, 1100);
    const imgAttachment = (await seedUpload(
      host1.home,
      "big.png",
      largePng,
      "image/png",
      "image",
    )) as UploadedFileAttachment & { role: "image" };
    const resolved1 = await resolveAgentPrompt({
      paseoHome: host1.home,
      text: "queued screenshot",
      attachments: [imgAttachment],
      imageLimits: WORKER_IMAGE_PREPROCESS_LIMITS,
      strictUploadedImages: true,
      logger,
    });

    const authority1 = new WorkerAuthority(host1, [...WORKER_PERMS]);
    await admitWorkerSend(host1, agentId, authority1, () =>
      sendWorkerMessage({
        host: host1,
        agentId,
        msg: {
          type: "send_agent_message_request",
          requestId: "req-q-img",
          agentId,
          messageId: "m-img-1",
          text: "queued screenshot",
          attachments: [imgAttachment],
          activeTurnBehavior: "queue",
        },
        prompt: resolved1,
        agentManager: runtime1.agentManager,
        agentMessages: runtime1.agentMessages,
        messageReceipts: runtime1.messageReceipts,
        prepare: async () => {},
        logger,
      }),
    );
    const followUpPrompt = await resolveAgentPrompt({
      paseoHome: host1.home,
      text: "follow-up text",
    });
    await admitWorkerSend(host1, agentId, authority1, () =>
      sendWorkerMessage({
        host: host1,
        agentId,
        msg: {
          type: "send_agent_message_request",
          requestId: "req-q-txt",
          agentId,
          messageId: "m-txt-2",
          text: "follow-up text",
          activeTurnBehavior: "queue",
        },
        prompt: followUpPrompt,
        agentManager: runtime1.agentManager,
        agentMessages: runtime1.agentMessages,
        messageReceipts: runtime1.messageReceipts,
        prepare: async () => {},
        logger,
      }),
    );

    const beforeClose = await host1.agentMessageQueueStore.listByRecipient(agentId);
    expect(beforeClose.map((r) => ({ id: r.id, state: r.state, held: r.held }))).toEqual([
      { id: "m-img-1", state: "queued", held: false },
      { id: "m-txt-2", state: "queued", held: false },
    ]);
    await host1.close();

    // Restart with the same Pod UID -> recovers and isolates image turn.
    const host2 = createWorkerLogicalHost(root, scope, "pod-1", ["codex"]);
    const runtime2 = host2.getWorkerRuntime()!;
    const dispatchedPrompts: AgentPromptInput[] = [];
    let turnIndex = 0;
    vi.spyOn(runtime2.agentManager, "hasInFlightRun").mockReturnValue(false);
    vi.spyOn(runtime2.agentManager, "canSteer").mockReturnValue(false);
    vi.spyOn(runtime2.agentManager, "hasPendingPermissions").mockReturnValue(false);
    vi.spyOn(runtime2.agentManager, "tryRunOutOfBand").mockResolvedValue(false);
    vi.spyOn(runtime2.agentManager, "reloadStalePluginSession").mockResolvedValue(undefined);
    vi.spyOn(runtime2.agentManager, "getAgent").mockReturnValue({
      id: agentId,
      provider: "codex",
      cwd: "/workspace",
      workspaceId,
      config: { provider: "codex", cwd: "/workspace" },
    } as never);
    const notifyTurnEnded = () => runtime2.agentMessages.notifyTurnEnded(agentId);
    vi.spyOn(runtime2.agentManager, "streamAgent").mockImplementation(
      (_id: string, prompt: AgentPromptInput, _opts, promptStart) => {
        const idx = ++turnIndex;
        dispatchedPrompts.push(prompt);
        bindMockTurnStart(promptStart, `tok-${idx}`, `turn-${idx}`);
        queueMicrotask(notifyTurnEnded);
        return emptyAsyncStream() as never;
      },
    );

    await host2.start();
    await vi.waitFor(() => expect(dispatchedPrompts).toHaveLength(2), { timeout: 10_000 });

    const imgBlock = (dispatchedPrompts[0] as Exclude<AgentPromptInput, string>).find(
      (b): b is { type: "image"; data: string; mimeType: string } => b.type === "image",
    );
    expect(imgBlock).toBeDefined();
    expect(() => validateWorkerImage(imgBlock!)).not.toThrow();
    expect(Buffer.from(imgBlock!.data, "base64").byteLength).toBeLessThanOrEqual(1024 * 1024);
    expect(dispatchedPrompts[1]).toBe("follow-up text");
  }, 30_000);

  test("serves completed uploaded raster thumbnails on Worker Host and rejects unsafe readback targets", async () => {
    const homeA = await makeTempHome("paseo-worker-readback-a-");
    const homeB = await makeTempHome("paseo-worker-readback-b-");
    const outsideDir = await makeTempHome("paseo-worker-outside-");
    const emitted: SessionOutboundMessage[] = [];
    const binary: Uint8Array[] = [];
    let hasBinary = true;
    const fileObserver = new FileObserver();
    cleanups.push(async () => fileObserver.dispose());
    const subsystem = new WorkspaceFilesSession({
      host: {
        emit: (msg) => emitted.push(msg),
        emitBinary: async (frame) => {
          binary.push(frame);
        },
        hasBinaryChannel: () => hasBinary,
        retainWorkspaceDemand: () => () => {},
      },
      downloadTokenStore: new DownloadTokenStore({ ttlMs: 60_000 }),
      paseoHome: homeA,
      daemonState: new DaemonStateGuard({ paseoHome: homeA }),
      fileObserver,
      workerHost: true,
      logger,
    });
    const workspaces = new FileBackedWorkspaceRegistry(join(homeA, "workspaces.json"), logger);
    const signal = new AbortController().signal;

    const validPng = await seedUpload(homeA, "thumb.png", TINY_PNG);
    const uploadDir = join(homeA, "uploads", validPng.id);
    const validImgPath = join(uploadDir, "clip.img");
    const pendingPath = join(uploadDir, ".pending-upload");
    const textPath = join(uploadDir, "notes.md");
    const spoofedPath = join(uploadDir, "spoofed.png");
    const dbPath = join(homeA, "paseo.db");
    await Promise.all([
      writeFile(validImgPath, TINY_PNG),
      writeFile(pendingPath, TINY_PNG),
      writeFile(textPath, "# secret notes"),
      writeFile(spoofedPath, "<svg xmlns='http://www.w3.org/2000/svg'/>"),
      writeFile(dbPath, "SQLite format 3\0"),
    ]);
    const otherHostPng = await seedUpload(homeB, "other.png", TINY_PNG);
    await writeFile(join(outsideDir, "escaped.png"), TINY_PNG);
    const linkDir = join(homeA, "uploads", `upload_${randomUUID()}`);
    await symlink(outsideDir, linkDir, process.platform === "win32" ? "junction" : "dir");
    const escapedLinkPath = join(linkDir, "escaped.png");

    // 1. Binary stream readback + conditional ifRevision 304 hit.
    await subsystem.handleWorkerFileExplorerRequest(
      {
        type: "file_explorer_request",
        requestId: "thumb-bin",
        cwd: "/",
        path: validPng.path,
        mode: "file",
        acceptBinary: true,
      },
      { target: undefined, workspaces, signal },
    );
    expect(emitted).toEqual([]);
    const frames = binary.map((f) => decodeFileTransferFrame(f));
    expect(frames.map((f) => f?.opcode)).toEqual([
      FileTransferOpcode.FileBegin,
      FileTransferOpcode.FileChunk,
      FileTransferOpcode.FileEnd,
    ]);
    const begin = frames[0]!;
    expect(begin.opcode).toBe(FileTransferOpcode.FileBegin);
    if (begin.opcode === FileTransferOpcode.FileBegin) {
      expect(begin.metadata.mime).toBe("image/png");
      expect(begin.metadata.size).toBe(TINY_PNG.byteLength);
      binary.length = 0;
      await subsystem.handleWorkerFileExplorerRequest(
        {
          type: "file_explorer_request",
          requestId: "thumb-304",
          cwd: "",
          path: validPng.path,
          mode: "file",
          acceptBinary: true,
          ifRevision: begin.metadata.revision,
        },
        { target: undefined, workspaces, signal },
      );
      expect(binary).toEqual([]);
      expect(emitted[0]).toMatchObject({
        type: "file_explorer_response",
        payload: { requestId: "thumb-304", notModified: true, error: null, mimeType: "image/png" },
      });
    }

    // 2. Inline base64 fallback for `.img` raster upload when binary channel is absent.
    hasBinary = false;
    emitted.length = 0;
    await subsystem.handleWorkerFileExplorerRequest(
      {
        type: "file_explorer_request",
        requestId: "thumb-inline",
        cwd: "C:/",
        path: validImgPath,
        mode: "file",
        acceptBinary: true,
      },
      { target: undefined, workspaces, signal },
    );
    expect(emitted).toMatchObject([
      {
        type: "file_explorer_response",
        payload: {
          requestId: "thumb-inline",
          error: null,
          file: {
            kind: "image",
            encoding: "base64",
            mimeType: "image/png",
            content: TINY_PNG.toString("base64"),
            size: TINY_PNG.byteLength,
          },
        },
      },
    ]);

    // 3. All unsafe readback / list targets must fail closed.
    hasBinary = true;
    const forbidden: Array<[string, "list" | "file", string]> = [
      ["list root", "list", "."],
      ["list uploads", "list", join(homeA, "uploads")],
      ["list upload dir", "list", uploadDir],
      ["pending upload", "file", pendingPath],
      ["text upload", "file", textPath],
      ["spoofed png", "file", spoofedPath],
      ["paseo.db", "file", dbPath],
      ["dotdot traversal", "file", join(homeA, "uploads", "..", "paseo.db")],
      ["symlink escape", "file", escapedLinkPath],
      ["cross-host upload", "file", otherHostPng.path],
    ];
    for (const [name, mode, targetPath] of forbidden) {
      emitted.length = 0;
      binary.length = 0;
      await subsystem.handleWorkerFileExplorerRequest(
        {
          type: "file_explorer_request",
          requestId: `forbid-${name}`,
          cwd: "/",
          path: targetPath,
          mode,
          acceptBinary: true,
        },
        { target: undefined, workspaces, signal },
      );
      expect(binary, name).toEqual([]);
      expect(emitted, name).toMatchObject([
        {
          type: "file_explorer_response",
          payload: {
            requestId: `forbid-${name}`,
            file: null,
            directory: null,
            error: expect.any(String),
          },
        },
      ]);
    }
  });

  test("enforces upload admission, concurrency cap across sockets, strict paths, and security limits fail-closed", async () => {
    const root = await makeTempHome("paseo-worker-sec-");
    const host = createWorkerLogicalHost(root, "ctr-000000000022", "pod-sec", ["codex", "omp"]);
    const s1 = createWorkerSession({ paseoHome: host.home, logicalHost: host });
    const s2 = createWorkerSession({ paseoHome: host.home, logicalHost: host });

    // 1. Upload admission rejections (unit edge cases + Session ingress).
    expect(() => checkWorkerImageUpload("empty.png", "image/png", 0)).toThrow(/non-empty/);
    expect(() => checkWorkerImageUpload(".pending-upload", "image/png", 10)).toThrow();
    const src1 = {};
    const src2 = {};
    for (const [id, fileName, mimeType, size] of [
      ["rej-svg", "icon.svg", "image/svg+xml", 128],
      ["rej-bmp", "pic.bmp", "image/bmp", 128],
      ["rej-pdf", "doc.pdf", "application/pdf", 128],
      ["rej-exe", "evil.exe", "image/png", 128],
      ["rej-huge", "huge.png", "image/png", MAX_WORKER_UPLOADED_IMAGE_BYTES + 1],
    ] as const) {
      await requestUpload(s1.session, src1, id, fileName, mimeType, size);
      expect(findPayload(s1.messages, "file.upload.response", id)).toMatchObject({
        file: null,
        error: expect.any(String),
      });
    }

    // 2. Per-LogicalHost 4-slot concurrency cap shared across two sockets.
    for (let i = 1; i <= 4; i++) {
      await requestUpload(
        i <= 2 ? s1.session : s2.session,
        i <= 2 ? src1 : src2,
        `conc-${i}`,
        `img-${i}.png`,
        "image/png",
        TINY_PNG.byteLength,
      );
    }
    await requestUpload(s2.session, src2, "conc-5", "img-5.png", "image/png", TINY_PNG.byteLength);
    expect(findPayload(s2.messages, "file.upload.response", "conc-5")).toMatchObject({
      file: null,
      error: expect.stringMatching(/concurrent uploads/i),
    });

    // Completing one upload frees a slot immediately for the second socket.
    const authority = new WorkerAuthority(host, [...WORKER_PERMS]);
    await workerAdmission.run(authority, async () => {
      for (const frame of [
        uploadFrame({
          opcode: FileTransferOpcode.FileBegin,
          requestId: "conc-1",
          metadata: {
            mime: "image/png",
            size: TINY_PNG.byteLength,
            encoding: "binary",
            modifiedAt: NOW,
            fileName: "img-1.png",
          },
        }),
        uploadFrame({
          opcode: FileTransferOpcode.FileChunk,
          requestId: "conc-1",
          payload: TINY_PNG,
        }),
        uploadFrame({ opcode: FileTransferOpcode.FileEnd, requestId: "conc-1" }),
      ]) {
        await s1.session.handleBinaryFrame({ kind: "file_transfer", frame }, src1);
      }
    });
    const completed = findPayload(s1.messages, "file.upload.response", "conc-1");
    expect(completed?.error).toBeNull();
    const afterFree = await workerAdmission.run(authority, () =>
      uploadFileOverSession({
        session: s2.session,
        messages: s2.messages,
        source: src2,
        requestId: "conc-6",
        fileName: "img-6.png",
        mimeType: "image/png",
        bytes: TINY_PNG,
      }),
    );
    expect(afterFree.error).toBeNull();

    // 3. Strict resolve guards: spoofed bytes, >4 total images, >1 MiB GIF, 25M pixel bomb, .pending-upload, mismatched path.
    const validFile = completed!.file!;
    const spoofed = await seedUpload(
      host.home,
      "fake.png",
      "<svg xmlns='http://www.w3.org/2000/svg'/>",
      "image/png",
      "image",
    );
    const bigGif = await seedUpload(
      host.home,
      "anim.gif",
      makeOversizedGifBytes(),
      "image/gif",
      "image",
    );
    const bomb = await seedUpload(
      host.home,
      "bomb.png",
      makePngHeaderBomb(6000, 6000),
      "image/png",
      "image",
    );
    const strict = {
      paseoHome: host.home,
      imageLimits: WORKER_IMAGE_PREPROCESS_LIMITS,
      strictUploadedImages: true,
    };

    await expect(
      resolveAgentPrompt({ ...strict, text: "spoof", attachments: [spoofed] }),
    ).rejects.toThrow(/raster image/i);
    await expect(
      resolveAgentPrompt({
        ...strict,
        text: "too many",
        images: [
          { data: TINY_PNG.toString("base64"), mimeType: "image/png" },
          { data: TINY_PNG.toString("base64"), mimeType: "image/png" },
        ],
        attachments: [
          { ...validFile, role: "image" },
          { ...validFile, role: "image" },
          { ...validFile, role: "image" },
        ],
      }),
    ).rejects.toThrow(/at most 4/);
    await expect(
      resolveAgentPrompt({ ...strict, text: "gif", attachments: [bigGif] }),
    ).rejects.toThrow(ImageTooLargeError);
    await expect(
      resolveAgentPrompt({ ...strict, text: "bomb", attachments: [bomb] }),
    ).rejects.toThrow(ImageTooLargeError);
    await expect(
      resolveAgentPrompt({
        ...strict,
        text: "pending",
        attachments: [
          {
            ...validFile,
            role: "image",
            path: join(host.home, "uploads", validFile.id, ".pending-upload"),
          },
        ],
      }),
    ).rejects.toThrow(/invalid/i);
    await expect(
      resolveAgentPrompt({
        ...strict,
        text: "mismatch",
        attachments: [{ ...validFile, role: "image", path: afterFree.file!.path }],
      }),
    ).rejects.toThrow(/does not match/i);
  });

  test("rejects image attachments on ap-custom (create & send) and pre-validates workspace.create.request before provisioning", async () => {
    const root = await makeTempHome("paseo-worker-ap-ws-");
    const host = createWorkerLogicalHost(root, "ctr-000000000033", "pod-ap", ["codex", "omp"]);
    const { session, messages } = createWorkerSession({ paseoHome: host.home, logicalHost: host });

    const imgAttachment = (await seedUpload(
      host.home,
      "shot.png",
      TINY_PNG,
      "image/png",
      "image",
    )) as UploadedFileAttachment & { role: "image" };
    const spoof = await seedUpload(host.home, "spoof.png", "not-a-png", "image/png", "image");

    // 1. Direct policy + ApConversationSession defense-in-depth.
    await expect(
      prepareWorkerAttachments({
        paseoHome: host.home,
        provider: AP_CONVERSATION_PROVIDER,
        text: "hi",
        attachments: [imgAttachment],
      }),
    ).rejects.toThrow(/text input only/i);
    await expect(
      new ApConversationSession().sendApConversationMessage({
        host,
        record: {
          id: "agent-ap",
          provider: AP_CONVERSATION_PROVIDER,
          cwd: "/workspace",
          workspaceId: "wks-1",
          createdAt: NOW,
          updatedAt: NOW,
          lastUserMessageAt: null,
          title: null,
          persistence: { provider: AP_CONVERSATION_PROVIDER, sessionId: "conv-1" },
        },
        msg: {
          type: "send_agent_message_request",
          requestId: "req-ap-send",
          agentId: "agent-ap",
          messageId: "m-ap-1",
          text: "hello",
          attachments: [imgAttachment],
        },
        observedRunId: null,
        requestSignal: new AbortController().signal,
        emit: () => {},
      }),
    ).rejects.toThrow(/plain-text message/i);

    // 2. workspace.create.request pre-validates spoofed image and ap-custom image BEFORE provisioning.
    const project = createPersistedProjectRecord({
      projectId: "prj-worker-1",
      rootPath: "/workspace",
      kind: "non_git",
      displayName: "Workspace",
      createdAt: NOW,
      updatedAt: NOW,
    });
    await host.projects.upsert(project);

    await session.handleMessage({
      type: "workspace.create.request",
      requestId: "req-ws-bad-img",
      source: { kind: "directory", projectId: project.projectId, path: "/workspace" },
      agent: {
        config: { provider: "codex", cwd: "/workspace" },
        initialPrompt: "Inspect spoof",
        attachments: [spoof],
      },
    });
    expect(findPayload(messages, "workspace.create.response", "req-ws-bad-img")).toMatchObject({
      workspace: null,
      error: expect.stringMatching(/raster image/i),
    });
    await session.handleMessage({
      type: "workspace.create.request",
      requestId: "req-ws-ap-img",
      source: { kind: "directory", projectId: project.projectId, path: "/workspace" },
      agent: {
        config: {
          provider: AP_CONVERSATION_PROVIDER,
          cwd: "/workspace",
          providerOptions: { definitionId: "def-1" },
        },
        initialPrompt: "Inspect image",
        attachments: [imgAttachment],
      },
    });
    expect(findPayload(messages, "workspace.create.response", "req-ws-ap-img")).toMatchObject({
      workspace: null,
      error: expect.stringMatching(/text input only/i),
    });
    expect(await host.workspaces.listAll()).toEqual([]);

    // 3. Session create_agent_request / send_agent_message_request reject ap-custom + image, and deliver Codex mixed text + image.
    const workspace = createPersistedWorkspaceRecord({
      workspaceId: "wks_0000000000000033",
      serverId: host.identity.serverId,
      projectId: project.projectId,
      displayName: "Workspace",
      cwd: "/workspace",
      kind: "directory",
      createdAt: NOW,
      updatedAt: NOW,
    });
    await host.workspaces.upsert(workspace);
    const codexAgentId = randomUUID();
    await host.agents.upsert({
      id: "agent-ap-session",
      provider: AP_CONVERSATION_PROVIDER,
      cwd: "/workspace",
      workspaceId: workspace.workspaceId,
      config: {},
      createdAt: NOW,
      updatedAt: NOW,
      lastUserMessageAt: null,
      title: "AP",
      persistence: { provider: AP_CONVERSATION_PROVIDER, sessionId: "conv-session" },
    });
    await host.agents.upsert({
      id: codexAgentId,
      provider: "codex",
      cwd: "/workspace",
      workspaceId: workspace.workspaceId,
      config: {},
      createdAt: NOW,
      updatedAt: NOW,
      lastUserMessageAt: null,
      title: "Codex",
      persistence: { provider: "codex", sessionId: "thr-session" },
    });
    await host.agents.flush();

    await session.handleMessage({
      type: "create_agent_request",
      requestId: "req-ap-create-img",
      workspaceId: workspace.workspaceId,
      clientMessageId: "m-ap-create-1",
      config: {
        provider: AP_CONVERSATION_PROVIDER,
        cwd: "/workspace",
        providerOptions: { definitionId: "def-1" },
      },
      initialPrompt: "hello",
      attachments: [imgAttachment],
    });
    expect(
      messages.find(
        (m): m is Extract<SessionOutboundMessage, { type: "status" }> =>
          m.type === "status" &&
          m.payload.status === "agent_create_failed" &&
          m.payload.requestId === "req-ap-create-img",
      )?.payload,
    ).toMatchObject({ error: expect.stringMatching(/text input only/i) });

    await session.handleMessage({
      type: "send_agent_message_request",
      requestId: "req-ap-send-img",
      agentId: "agent-ap-session",
      messageId: "m-ap-send-1",
      text: "hello",
      attachments: [imgAttachment],
    });
    expect(findPayload(messages, "send_agent_message_response", "req-ap-send-img")).toMatchObject({
      accepted: false,
      error: expect.stringMatching(/text input only/i),
    });

    const runtime = host.getWorkerRuntime()!;
    const deliveredPrompts: AgentPromptInput[] = [];
    const mockCodexAgent = {
      id: codexAgentId,
      provider: "codex",
      cwd: "/workspace",
      workspaceId: workspace.workspaceId,
      config: { provider: "codex", cwd: "/workspace" },
    };
    vi.spyOn(runtime.agentManager, "hasInFlightRun").mockReturnValue(false);
    vi.spyOn(runtime.agentManager, "tryRunOutOfBand").mockResolvedValue(false);
    vi.spyOn(runtime.agentManager, "reloadStalePluginSession").mockResolvedValue(undefined);
    vi.spyOn(runtime.agentManager, "getAgent").mockImplementation((id) =>
      id === codexAgentId ? (mockCodexAgent as never) : undefined,
    );
    vi.spyOn(runtime.agentManager, "loadWorkerAgentSession").mockResolvedValue(
      mockCodexAgent as never,
    );
    vi.spyOn(runtime.agentManager, "resumeAgentFromPersistence").mockResolvedValue(
      mockCodexAgent as never,
    );
    vi.spyOn(runtime.agentManager, "streamAgent").mockImplementation(
      (_id: string, prompt: AgentPromptInput, _opts, promptStart) => {
        deliveredPrompts.push(prompt);
        bindMockTurnStart(promptStart, "tok-mix-1", "turn-mix-1");
        return emptyAsyncStream() as never;
      },
    );

    const docUpload = await seedUpload(
      host.home,
      "spec.ts",
      "export const answer = 42;\n",
      "text/plain",
    );
    const authority = new WorkerAuthority(host, [...WORKER_PERMS]);
    await workerAdmission.run(authority, () =>
      session.handleMessage({
        type: "send_agent_message_request",
        requestId: "req-codex-mixed",
        agentId: codexAgentId,
        messageId: "m-codex-mixed-1",
        text: "Review both",
        attachments: [docUpload, imgAttachment],
      }),
    );
    expect(findPayload(messages, "send_agent_message_response", "req-codex-mixed")).toMatchObject({
      accepted: true,
      error: null,
    });
    expect(deliveredPrompts).toHaveLength(1);
    expect(hasWorkerDocument(deliveredPrompts[0]!)).toBe(true);
    const blocks = deliveredPrompts[0] as Exclude<AgentPromptInput, string>;
    expect(blocks.some((b) => b.type === "image")).toBe(true);
    expect(blocks.some((b) => b.type === "text" && b.text.includes("answer = 42"))).toBe(true);

    // 4. Disconnecting a session with in-flight uploads releases its LogicalHost upload slots.
    const temp = createWorkerSession({ paseoHome: host.home, logicalHost: host });
    const tempSrc = {};
    for (let i = 1; i <= 4; i++) {
      await requestUpload(
        temp.session,
        tempSrc,
        `disc-${i}`,
        `disc-${i}.png`,
        "image/png",
        TINY_PNG.byteLength,
      );
    }
    expect(host.tryAcquireUploadSlot()).toBeNull();
    await temp.dispose();
    const afterDisconnect = host.tryAcquireUploadSlot();
    expect(afterDisconnect).not.toBeNull();
    afterDisconnect?.();
  });

  test("releases upload slot if ownership.operation throws, blocks image upload/readback without image providers, and sniffs spoofed inline images at admission", async () => {
    const root = await makeTempHome("paseo-worker-review-fixes-");
    const imageHost = createWorkerLogicalHost(root, "ctr-000000000044", "pod-44", ["codex"]);
    const noImageHost = createWorkerLogicalHost(
      root,
      "ctr-000000000045",
      "pod-45",
      [] as unknown as ("codex" | "omp")[],
    );
    const noImg = createWorkerSession({ paseoHome: noImageHost.home, logicalHost: noImageHost });
    const fileObserver = new FileObserver();
    cleanups.push(async () => fileObserver.dispose());

    // 1. If ownership.operation throws (e.g. closed source), LogicalHost slot is NOT leaked.
    const filesSession = new WorkspaceFilesSession({
      host: {
        emit: () => {},
        emitBinary: async () => {},
        hasBinaryChannel: () => false,
        retainWorkspaceDemand: () => () => {},
      },
      downloadTokenStore: new DownloadTokenStore({ ttlMs: 60_000 }),
      paseoHome: imageHost.home,
      daemonState: new DaemonStateGuard({ paseoHome: imageHost.home }),
      fileObserver,
      workerHost: true,
      logger,
    });
    const throwingOwnership = {
      operation() {
        throw new Error("Operation source is closed");
      },
    } as unknown as SessionDelivery;
    for (let i = 0; i < 6; i++) {
      const release = imageHost.tryAcquireUploadSlot();
      expect(release).not.toBeNull();
      expect(() =>
        filesSession.handleFileUploadRequest(
          {
            type: "file.upload.request",
            requestId: `closed-${i}`,
            fileName: "shot.png",
            mimeType: "image/png",
            size: TINY_PNG.byteLength,
            modifiedAt: NOW,
          },
          throwingOwnership,
          true,
          release!,
        ),
      ).toThrow(/Operation source is closed/);
    }
    const acquired = Array.from({ length: 4 }, () => imageHost.tryAcquireUploadSlot());
    expect(acquired.every((slot) => slot !== null)).toBe(true);
    expect(imageHost.tryAcquireUploadSlot()).toBeNull();
    for (const release of acquired) release?.();

    // 2. Worker Host without codex/omp rejects image uploads & preview readback, keeps text uploads working.
    const src = {};
    await requestUpload(
      noImg.session,
      src,
      "no-img-upload",
      "photo.png",
      "image/png",
      TINY_PNG.byteLength,
    );
    expect(findPayload(noImg.messages, "file.upload.response", "no-img-upload")).toMatchObject({
      file: null,
      error: expect.stringMatching(/Image uploads are unavailable/i),
    });

    const noImgAuthority = new WorkerAuthority(noImageHost, [...WORKER_PERMS]);
    const textUpload = await workerAdmission.run(noImgAuthority, () =>
      uploadFileOverSession({
        session: noImg.session,
        messages: noImg.messages,
        source: src,
        requestId: "no-img-text-ok",
        fileName: "notes.md",
        mimeType: "text/markdown",
        bytes: Buffer.from("# ok\n"),
      }),
    );
    expect(textUpload.error).toBeNull();

    const preSeeded = await seedUpload(noImageHost.home, "shot.png", TINY_PNG);
    await noImg.session.handleMessage(
      {
        type: "file_explorer_request",
        requestId: "no-img-readback",
        cwd: "/",
        path: preSeeded.path,
        mode: "file",
        acceptBinary: true,
      },
      src,
    );
    expect(findPayload(noImg.messages, "file_explorer_response", "no-img-readback")).toMatchObject({
      file: null,
      error: "Worker workspace not found",
    });

    // 3. Spoofed legacy inline msg.images rejected at admission before writing to disk; valid inline succeeds.
    const inlineHome = await makeTempHome("paseo-worker-inline-sniff-");
    await expect(
      resolveAgentPrompt({
        paseoHome: inlineHome,
        text: "spoofed inline",
        images: [{ data: Buffer.from("not-a-png").toString("base64"), mimeType: "image/png" }],
        imageLimits: WORKER_IMAGE_PREPROCESS_LIMITS,
        strictUploadedImages: true,
      }),
    ).rejects.toThrow(/raster image/i);
    expect(await readdir(join(inlineHome, "uploads")).catch(() => [])).toEqual([]);

    const validInline = await resolveAgentPrompt({
      paseoHome: inlineHome,
      text: "valid inline",
      images: [{ data: TINY_PNG.toString("base64"), mimeType: "image/png" }],
      imageLimits: WORKER_IMAGE_PREPROCESS_LIMITS,
      strictUploadedImages: true,
    });
    expect(validInline.uploadedImages).toHaveLength(1);
  });
});
