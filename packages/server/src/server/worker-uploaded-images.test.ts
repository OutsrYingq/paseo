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
const cleanupDirs: string[] = [];

afterEach(async () => {
  for (const dir of cleanupDirs.splice(0)) {
    await removeTempDir(dir);
  }
});

async function makeTempHome(prefix: string): Promise<string> {
  const dir = await realpath(await createTempDir(prefix, { cleanup: "manual" }));
  cleanupDirs.push(dir);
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

function admitWorkerSend<T>(
  host: LogicalHost,
  agentId: string,
  authority: WorkerAuthority,
  run: () => Promise<T>,
): Promise<T> {
  return host.admitSend(agentId, () => workerAdmission.run(authority, run));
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

const TINY_PNG_BYTES = Buffer.from(
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aRX0AAAAASUVORK5CYII=",
  "base64",
);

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

function createWorkerLogicalHost(
  root: string,
  scope: string,
  podUid: string,
  providers: ("codex" | "omp")[] = ["codex", "omp"],
): LogicalHost {
  return new LogicalHost(
    {
      scope,
      serverId: `srv_${scope.slice(4)}`,
      hostname: `${scope}.example.internal`,
    },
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
}

function resolveWorkerSessionDeps(input: { paseoHome: string; logicalHost?: LogicalHost }) {
  const host = input.logicalHost;
  const runtime = host?.getWorkerRuntime();
  return {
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
  };
}

function createWorkerSession(input: {
  paseoHome: string;
  logicalHost?: LogicalHost;
  messages: SessionOutboundMessage[];
}) {
  const fileObserver = new FileObserver();
  const projectConfigStore = new ProjectConfigStore({ fileObserver, logger });
  const deps = resolveWorkerSessionDeps(input);
  const session = new Session({
    clientId: `client-${randomUUID()}`,
    permissions: ["daemon.read", "workspace.read", "workspace.write", "workspace.manage"],
    onMessage: (msg) => input.messages.push(msg),
    logger,
    downloadTokenStore: new DownloadTokenStore({ ttlMs: 60_000 }),
    paseoHome: input.paseoHome,
    worktreesRoot: join(input.paseoHome, "worktrees"),
    ...deps,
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
    logicalHost: input.logicalHost,
    workerHost: true,
  });
  return {
    session,
    async dispose() {
      await session.cleanup();
      projectConfigStore.dispose();
      fileObserver.dispose();
    },
  };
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
  await input.session.handleMessage(
    {
      type: "file.upload.request",
      requestId: input.requestId,
      fileName: input.fileName,
      mimeType: input.mimeType,
      size: input.bytes.byteLength,
      modifiedAt: "2026-06-01T00:00:00.000Z",
    },
    input.source,
  );
  const earlyReject = input.messages.find(
    (m): m is Extract<SessionOutboundMessage, { type: "file.upload.response" }> =>
      m.type === "file.upload.response" && m.payload.requestId === input.requestId,
  );
  if (earlyReject) return earlyReject.payload;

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
          modifiedAt: "2026-06-01T00:00:00.000Z",
          fileName: input.fileName,
        },
      }),
    },
    input.source,
  );
  const chunkSize = 256 * 1024;
  for (let offset = 0; offset < input.bytes.byteLength; offset += chunkSize) {
    await input.session.handleBinaryFrame(
      {
        kind: "file_transfer",
        frame: uploadFrame({
          opcode: FileTransferOpcode.FileChunk,
          requestId: input.requestId,
          payload: input.bytes.subarray(offset, offset + chunkSize),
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
  const response = input.messages.find(
    (m): m is Extract<SessionOutboundMessage, { type: "file.upload.response" }> =>
      m.type === "file.upload.response" && m.payload.requestId === input.requestId,
  );
  if (!response) throw new Error(`Missing file.upload.response for ${input.requestId}`);
  return response.payload;
}

describe("Worker uploadedImageAttachments", () => {
  test("uploads > 1 MiB PNG, auto-compresses to <= 1 MiB, and delivers cleanly to Codex inline and OMP vision", async () => {
    const home = await makeTempHome("paseo-worker-large-img-");
    const messages: SessionOutboundMessage[] = [];
    const { session, dispose } = createWorkerSession({ paseoHome: home, messages });
    try {
      // 1100x1100 noisy PNG exceeds 2 MiB raw, exercising Worker compression into <= 1 MiB.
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
      expect(upload.file).not.toBeNull();
      expect(upload.file!.fileName).toBe("screenshot.png");

      // Clipboard `.img` fallback filename with raster MIME is also accepted.
      const clipboardUpload = await uploadFileOverSession({
        session,
        messages,
        source,
        requestId: "req-clipboard-img",
        fileName: "clipboard-item.img",
        mimeType: "image/png",
        bytes: TINY_PNG_BYTES,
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

      expect(Array.isArray(resolved.prompt)).toBe(true);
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
      fakeOmp.queueSessionSetup((s) => {
        s.state = {
          ...s.state,
          model: { provider: "openai", id: "vision-1", input: ["text", "image"] },
        };
      });
      fakeOmp.queueSessionSetup((s) => {
        s.state = {
          ...s.state,
          model: { provider: "openai", id: "vision-1", input: ["text", "image"] },
        };
      });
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
      try {
        const ompPromptSpy = vi.spyOn(fakeOmp.latestSession(), "prompt");
        await ompSession.startTurn(resolved.prompt);
        await vi.waitFor(() => expect(fakeOmp.latestSession().prompts).toHaveLength(1));
        expect(fakeOmp.latestSession().prompts[0]).toMatchObject({
          message: "Inspect this screenshot",
          imageCount: 1,
        });
        expect(ompPromptSpy).toHaveBeenCalledWith(
          expect.objectContaining({
            images: [{ type: "image", data: imageBlock!.data, mimeType: imageBlock!.mimeType }],
          }),
        );

        // Defense-in-depth on Worker OMP: reject > 1 MiB or > 4 images even if bypassed upstream.
        const ompSession2 = await ompClient.createSession(
          { provider: "omp", cwd: "/workspace" },
          { agentId: "worker-omp-vision-2" },
        );
        try {
          await expect(
            ompSession2.startTurn([
              { type: "image", data: "A".repeat(1_400_004), mimeType: "image/png" },
            ]),
          ).rejects.toThrow(/exceeds 1 MiB/);
          await expect(
            ompSession2.startTurn(
              Array.from({ length: 5 }, () => ({
                type: "image" as const,
                data: TINY_PNG_BYTES.toString("base64"),
                mimeType: "image/png",
              })),
            ),
          ).rejects.toThrow(/at most 4/);
        } finally {
          await ompSession2.close();
        }
      } finally {
        await ompSession.close();
        startOmpSpy.mockRestore();
      }
    } finally {
      await dispose();
    }
  }, 30_000);

  test("partitions mixed text document and uploaded image without rejecting the image", async () => {
    const home = await makeTempHome("paseo-worker-mixed-");
    const messages: SessionOutboundMessage[] = [];
    const { session, dispose } = createWorkerSession({ paseoHome: home, messages });
    try {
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
        bytes: TINY_PNG_BYTES,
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
    } finally {
      await dispose();
    }
  });

  test("queues, persists across LogicalHost restart, compresses, and isolates uploaded image turns", async () => {
    const root = await createTempDir("paseo-worker-queued-img-", { cleanup: "manual" });
    const scope = "ctr-000000000011";
    const workspaceId = "wks_0000000000000011";
    const agentId = "agent-queued-img";
    const now = "2026-06-01T00:00:00.000Z";
    let host = createWorkerLogicalHost(root, scope, "pod-1", ["codex"]);
    try {
      await host.start();
      const workspace = createPersistedWorkspaceRecord({
        workspaceId,
        serverId: host.identity.serverId,
        projectId: "prj-1",
        displayName: "Workspace",
        cwd: "/workspace",
        kind: "directory",
        createdAt: now,
        updatedAt: now,
      });
      await host.workspaces.upsert(workspace);
      await host.agents.upsert({
        id: agentId,
        provider: "codex",
        cwd: "/workspace",
        workspaceId,
        config: {},
        createdAt: now,
        updatedAt: now,
        lastUserMessageAt: null,
        title: "Agent",
        persistence: { provider: "codex", sessionId: "thr-1" },
      });
      await host.agents.flush();

      const runtime1 = host.getWorkerRuntime()!;
      vi.spyOn(runtime1.agentManager, "hasInFlightRun").mockReturnValue(true);
      vi.spyOn(runtime1.agentManager, "canSteer").mockReturnValue(false);
      vi.spyOn(runtime1.agentManager, "hasPendingPermissions").mockReturnValue(false);
      vi.spyOn(runtime1.agentManager, "tryRunOutOfBand").mockResolvedValue(false);

      const largePng = makeNoisyPngBytes(1100, 1100);
      expect(largePng.byteLength).toBeGreaterThan(2 * 1024 * 1024);
      const uploadId = `upload_${randomUUID()}`;
      await mkdir(join(host.home, "uploads", uploadId), { recursive: true });
      const uploadPath = join(host.home, "uploads", uploadId, "big.png");
      await writeFile(uploadPath, largePng);

      const imgAttachment: UploadedFileAttachment & { role: "image" } = {
        type: "uploaded_file",
        role: "image",
        id: uploadId,
        fileName: "big.png",
        mimeType: "image/png",
        size: largePng.byteLength,
        path: uploadPath,
      };
      const resolved1 = await resolveAgentPrompt({
        paseoHome: host.home,
        text: "queued screenshot",
        attachments: [imgAttachment],
        imageLimits: WORKER_IMAGE_PREPROCESS_LIMITS,
        strictUploadedImages: true,
        logger,
      });

      const authority1 = new WorkerAuthority(host, [
        "daemon.read",
        "workspace.read",
        "workspace.write",
      ]);
      await admitWorkerSend(host, agentId, authority1, () =>
        sendWorkerMessage({
          host,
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
        paseoHome: host.home,
        text: "follow-up text",
      });
      await admitWorkerSend(host, agentId, authority1, () =>
        sendWorkerMessage({
          host,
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

      // Simulate Central restart with the same Pod UID.
      const beforeClose = await host.agentMessageQueueStore.listByRecipient(agentId);
      expect(beforeClose.map((r) => ({ id: r.id, state: r.state, held: r.held }))).toEqual([
        { id: "m-img-1", state: "queued", held: false },
        { id: "m-txt-2", state: "queued", held: false },
      ]);
      await host.close();
      host = createWorkerLogicalHost(root, scope, "pod-1", ["codex"]);
      const runtime2 = host.getWorkerRuntime()!;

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

      await host.start();
      await vi.waitFor(() => expect(dispatchedPrompts).toHaveLength(2), { timeout: 10_000 });

      // First turn is the isolated image prompt, compressed to <= 1 MiB.
      const first = dispatchedPrompts[0];
      expect(Array.isArray(first)).toBe(true);
      const imgBlock = (first as Exclude<AgentPromptInput, string>).find(
        (b): b is { type: "image"; data: string; mimeType: string } => b.type === "image",
      );
      expect(imgBlock).toBeDefined();
      expect(() => validateWorkerImage(imgBlock!)).not.toThrow();
      expect(Buffer.from(imgBlock!.data, "base64").byteLength).toBeLessThanOrEqual(1024 * 1024);
      // Second turn is the separate plain-text follow-up (`separateImagePrompts: true`).
      expect(dispatchedPrompts[1]).toBe("follow-up text");
    } finally {
      await host.close();
      await removeTempDir(root);
    }
  }, 30_000);

  test("serves completed uploaded raster thumbnails on Worker Host and rejects unsafe readback targets", async () => {
    const homeA = await makeTempHome("paseo-worker-readback-a-");
    const homeB = await makeTempHome("paseo-worker-readback-b-");
    const outsideDir = await makeTempHome("paseo-worker-outside-");
    const emitted: SessionOutboundMessage[] = [];
    const binary: Uint8Array[] = [];
    let hasBinary = true;
    const fileObserver = new FileObserver();
    try {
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
      const uploadId = `upload_${randomUUID()}`;
      const uploadDir = join(homeA, "uploads", uploadId);
      await mkdir(uploadDir, { recursive: true });
      const validPngPath = join(uploadDir, "thumb.png");
      const validImgPath = join(uploadDir, "clip.img");
      const pendingPath = join(uploadDir, ".pending-upload");
      const textUploadPath = join(uploadDir, "notes.md");
      const spoofedPngPath = join(uploadDir, "spoofed.png");
      const dbPath = join(homeA, "paseo.db");
      await writeFile(validPngPath, TINY_PNG_BYTES);
      await writeFile(validImgPath, TINY_PNG_BYTES);
      await writeFile(pendingPath, TINY_PNG_BYTES);
      await writeFile(textUploadPath, "# secret notes");
      await writeFile(spoofedPngPath, "<svg xmlns='http://www.w3.org/2000/svg'/>");
      await writeFile(dbPath, "SQLite format 3\0");

      const otherUploadId = `upload_${randomUUID()}`;
      await mkdir(join(homeB, "uploads", otherUploadId), { recursive: true });
      const otherHostPngPath = join(homeB, "uploads", otherUploadId, "other.png");
      await writeFile(otherHostPngPath, TINY_PNG_BYTES);

      // Outside directory linked via junction (works unprivileged on Windows & POSIX).
      const outsidePng = join(outsideDir, "escaped.png");
      await writeFile(outsidePng, TINY_PNG_BYTES);
      const linkUploadId = `upload_${randomUUID()}`;
      const linkDir = join(homeA, "uploads", linkUploadId);
      await symlink(outsideDir, linkDir, process.platform === "win32" ? "junction" : "dir");
      const escapedLinkPath = join(linkDir, "escaped.png");

      // 1. Binary stream readback succeeds for completed raster image (cwd "/" and "").
      await subsystem.handleWorkerFileExplorerRequest(
        {
          type: "file_explorer_request",
          requestId: "thumb-bin",
          cwd: "/",
          path: validPngPath,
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
      const begin = frames[0];
      expect(begin?.opcode).toBe(FileTransferOpcode.FileBegin);
      if (begin?.opcode === FileTransferOpcode.FileBegin) {
        expect(begin.metadata.mime).toBe("image/png");
        expect(begin.metadata.size).toBe(TINY_PNG_BYTES.byteLength);
        expect(begin.metadata.revision).toBeTruthy();

        // 2. Conditional ifRevision hit returns notModified without binary frames.
        binary.length = 0;
        await subsystem.handleWorkerFileExplorerRequest(
          {
            type: "file_explorer_request",
            requestId: "thumb-304",
            cwd: "",
            path: validPngPath,
            mode: "file",
            acceptBinary: true,
            ifRevision: begin.metadata.revision,
          },
          { target: undefined, workspaces, signal },
        );
        expect(binary).toEqual([]);
        expect(emitted[0]).toMatchObject({
          type: "file_explorer_response",
          payload: {
            requestId: "thumb-304",
            notModified: true,
            error: null,
            mimeType: "image/png",
          },
        });
      }

      // 3. Inline base64 fallback works for `.img` raster upload when binary channel is absent.
      hasBinary = false;
      emitted.length = 0;
      binary.length = 0;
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
              content: TINY_PNG_BYTES.toString("base64"),
              size: TINY_PNG_BYTES.byteLength,
            },
          },
        },
      ]);

      // 4. Security rejections: list, .pending-upload, text upload, spoofed PNG, paseo.db, symlink escape, cross-host.
      hasBinary = true;
      const forbidden: Array<{ name: string; mode: "list" | "file"; cwd: string; path: string }> = [
        { name: "list root", mode: "list", cwd: "/", path: "." },
        { name: "list uploads", mode: "list", cwd: "/", path: join(homeA, "uploads") },
        { name: "list upload dir", mode: "list", cwd: "/", path: uploadDir },
        { name: "pending upload", mode: "file", cwd: "/", path: pendingPath },
        { name: "text upload", mode: "file", cwd: "/", path: textUploadPath },
        { name: "spoofed png", mode: "file", cwd: "/", path: spoofedPngPath },
        { name: "paseo.db", mode: "file", cwd: "/", path: dbPath },
        {
          name: "dotdot traversal",
          mode: "file",
          cwd: "/",
          path: join(homeA, "uploads", "..", "paseo.db"),
        },
        { name: "symlink escape", mode: "file", cwd: "/", path: escapedLinkPath },
        { name: "cross-host upload", mode: "file", cwd: "/", path: otherHostPngPath },
      ];
      for (const tc of forbidden) {
        emitted.length = 0;
        binary.length = 0;
        await subsystem.handleWorkerFileExplorerRequest(
          {
            type: "file_explorer_request",
            requestId: `forbid-${tc.name}`,
            cwd: tc.cwd,
            path: tc.path,
            mode: tc.mode,
            acceptBinary: true,
          },
          { target: undefined, workspaces, signal },
        );
        expect(binary, `expected no binary frames for ${tc.name}`).toEqual([]);
        expect(emitted, `expected error envelope for ${tc.name}`).toMatchObject([
          {
            type: "file_explorer_response",
            payload: {
              requestId: `forbid-${tc.name}`,
              file: null,
              directory: null,
              error: expect.any(String),
            },
          },
        ]);
      }
    } finally {
      fileObserver.dispose();
    }
  });

  test("enforces upload admission, concurrency cap across sockets, strict paths, and security limits fail-closed", async () => {
    const root = await createTempDir("paseo-worker-sec-", { cleanup: "manual" });
    const host = createWorkerLogicalHost(root, "ctr-000000000022", "pod-sec", ["codex", "omp"]);
    const messages1: SessionOutboundMessage[] = [];
    const messages2: SessionOutboundMessage[] = [];
    const s1 = createWorkerSession({
      paseoHome: host.home,
      logicalHost: host,
      messages: messages1,
    });
    const s2 = createWorkerSession({
      paseoHome: host.home,
      logicalHost: host,
      messages: messages2,
    });
    try {
      // 1. Direct upload admission rejections.
      expect(() => checkWorkerImageUpload("icon.svg", "image/svg+xml", 120)).toThrow();
      expect(() => checkWorkerImageUpload("pic.bmp", "image/bmp", 120)).toThrow();
      expect(() =>
        checkWorkerImageUpload("huge.png", "image/png", MAX_WORKER_UPLOADED_IMAGE_BYTES + 1),
      ).toThrow(/15 MiB/);
      expect(() => checkWorkerImageUpload("empty.png", "image/png", 0)).toThrow(/non-empty/);
      expect(() => checkWorkerImageUpload(".pending-upload", "image/png", 10)).toThrow();

      const source1 = {};
      for (const [id, fileName, mimeType, size] of [
        ["rej-svg", "icon.svg", "image/svg+xml", 128],
        ["rej-bmp", "pic.bmp", "image/bmp", 128],
        ["rej-pdf", "doc.pdf", "application/pdf", 128],
        ["rej-exe", "evil.exe", "image/png", 128],
        ["rej-huge", "huge.png", "image/png", MAX_WORKER_UPLOADED_IMAGE_BYTES + 1],
      ] as const) {
        await s1.session.handleMessage(
          {
            type: "file.upload.request",
            requestId: id,
            fileName,
            mimeType,
            size,
            modifiedAt: "2026-06-01T00:00:00.000Z",
          },
          source1,
        );
        const resp = messages1.find(
          (m): m is Extract<SessionOutboundMessage, { type: "file.upload.response" }> =>
            m.type === "file.upload.response" && m.payload.requestId === id,
        );
        expect(resp?.payload.file).toBeNull();
        expect(resp?.payload.error).toBeTruthy();
      }

      // 2. Per-LogicalHost in-flight upload concurrency cap (4 across multiple sessions).
      const source2 = {};
      for (let i = 1; i <= 4; i++) {
        const target = i <= 2 ? s1.session : s2.session;
        const src = i <= 2 ? source1 : source2;
        await target.handleMessage(
          {
            type: "file.upload.request",
            requestId: `conc-${i}`,
            fileName: `img-${i}.png`,
            mimeType: "image/png",
            size: TINY_PNG_BYTES.byteLength,
            modifiedAt: "2026-06-01T00:00:00.000Z",
          },
          src,
        );
      }
      // 5th concurrent upload on second socket must be rejected.
      await s2.session.handleMessage(
        {
          type: "file.upload.request",
          requestId: "conc-5",
          fileName: "img-5.png",
          mimeType: "image/png",
          size: TINY_PNG_BYTES.byteLength,
          modifiedAt: "2026-06-01T00:00:00.000Z",
        },
        source2,
      );
      expect(
        messages2.find(
          (m): m is Extract<SessionOutboundMessage, { type: "file.upload.response" }> =>
            m.type === "file.upload.response" && m.payload.requestId === "conc-5",
        )?.payload,
      ).toMatchObject({ file: null, error: expect.stringMatching(/concurrent uploads/i) });

      // Completing one upload frees a slot immediately.
      const authority = new WorkerAuthority(host, [
        "daemon.read",
        "workspace.read",
        "workspace.write",
      ]);
      await workerAdmission.run(authority, async () => {
        for (const frame of [
          uploadFrame({
            opcode: FileTransferOpcode.FileBegin,
            requestId: "conc-1",
            metadata: {
              mime: "image/png",
              size: TINY_PNG_BYTES.byteLength,
              encoding: "binary",
              modifiedAt: "2026-06-01T00:00:00.000Z",
              fileName: "img-1.png",
            },
          }),
          uploadFrame({
            opcode: FileTransferOpcode.FileChunk,
            requestId: "conc-1",
            payload: TINY_PNG_BYTES,
          }),
          uploadFrame({ opcode: FileTransferOpcode.FileEnd, requestId: "conc-1" }),
        ]) {
          await s1.session.handleBinaryFrame({ kind: "file_transfer", frame }, source1);
        }
      });
      const completed = messages1.find(
        (m): m is Extract<SessionOutboundMessage, { type: "file.upload.response" }> =>
          m.type === "file.upload.response" && m.payload.requestId === "conc-1",
      );
      expect(completed?.payload.error).toBeNull();
      expect(completed?.payload.file).not.toBeNull();

      // Now a new upload succeeds using the freed slot.
      const afterFree = await workerAdmission.run(authority, () =>
        uploadFileOverSession({
          session: s2.session,
          messages: messages2,
          source: source2,
          requestId: "conc-6",
          fileName: "img-6.png",
          mimeType: "image/png",
          bytes: TINY_PNG_BYTES,
        }),
      );
      expect(afterFree.error).toBeNull();

      // 3. Spoofed non-image bytes, > 4 total images, > 1 MiB animated GIF, 25M pixel bomb, .pending-upload / mismatched path.
      const validFile = completed!.payload.file!;
      const spoofUploadId = `upload_${randomUUID()}`;
      await mkdir(join(host.home, "uploads", spoofUploadId), { recursive: true });
      const spoofPath = join(host.home, "uploads", spoofUploadId, "fake.png");
      await writeFile(spoofPath, Buffer.from("<svg xmlns='http://www.w3.org/2000/svg'/>"));
      await expect(
        resolveAgentPrompt({
          paseoHome: host.home,
          text: "spoof",
          attachments: [
            {
              type: "uploaded_file",
              role: "image",
              id: spoofUploadId,
              fileName: "fake.png",
              mimeType: "image/png",
              size: 40,
              path: spoofPath,
            },
          ],
          imageLimits: WORKER_IMAGE_PREPROCESS_LIMITS,
          strictUploadedImages: true,
        }),
      ).rejects.toThrow(/raster image/i);

      // > 4 total images (2 inline + 3 uploaded = 5) fails before saving/reading.
      await expect(
        resolveAgentPrompt({
          paseoHome: host.home,
          text: "too many",
          images: [
            { data: TINY_PNG_BYTES.toString("base64"), mimeType: "image/png" },
            { data: TINY_PNG_BYTES.toString("base64"), mimeType: "image/png" },
          ],
          attachments: [
            { ...validFile, role: "image" },
            { ...validFile, role: "image" },
            { ...validFile, role: "image" },
          ],
          imageLimits: WORKER_IMAGE_PREPROCESS_LIMITS,
          strictUploadedImages: true,
        }),
      ).rejects.toThrow(/at most 4/);

      // > 1 MiB unshrinkable animated GIF fails closed.
      const gifUploadId = `upload_${randomUUID()}`;
      const gifBytes = makeOversizedGifBytes();
      await mkdir(join(host.home, "uploads", gifUploadId), { recursive: true });
      const gifPath = join(host.home, "uploads", gifUploadId, "anim.gif");
      await writeFile(gifPath, gifBytes);
      await expect(
        resolveAgentPrompt({
          paseoHome: host.home,
          text: "big gif",
          attachments: [
            {
              type: "uploaded_file",
              role: "image",
              id: gifUploadId,
              fileName: "anim.gif",
              mimeType: "image/gif",
              size: gifBytes.byteLength,
              path: gifPath,
            },
          ],
          imageLimits: WORKER_IMAGE_PREPROCESS_LIMITS,
          strictUploadedImages: true,
        }),
      ).rejects.toThrow(ImageTooLargeError);

      // > 25M pixel decompression bomb fails before decode.
      const bombUploadId = `upload_${randomUUID()}`;
      const bombBytes = makePngHeaderBomb(6000, 6000);
      await mkdir(join(host.home, "uploads", bombUploadId), { recursive: true });
      const bombPath = join(host.home, "uploads", bombUploadId, "bomb.png");
      await writeFile(bombPath, bombBytes);
      await expect(
        resolveAgentPrompt({
          paseoHome: host.home,
          text: "bomb",
          attachments: [
            {
              type: "uploaded_file",
              role: "image",
              id: bombUploadId,
              fileName: "bomb.png",
              mimeType: "image/png",
              size: bombBytes.byteLength,
              path: bombPath,
            },
          ],
          imageLimits: WORKER_IMAGE_PREPROCESS_LIMITS,
          strictUploadedImages: true,
        }),
      ).rejects.toThrow(ImageTooLargeError);

      // Client-supplied `.pending-upload` or mismatched `path` is rejected.
      await expect(
        resolveAgentPrompt({
          paseoHome: host.home,
          text: "pending",
          attachments: [
            {
              ...validFile,
              role: "image",
              path: join(host.home, "uploads", validFile.id, ".pending-upload"),
            },
          ],
          imageLimits: WORKER_IMAGE_PREPROCESS_LIMITS,
          strictUploadedImages: true,
        }),
      ).rejects.toThrow(/invalid/i);

      await expect(
        resolveAgentPrompt({
          paseoHome: host.home,
          text: "mismatch",
          attachments: [
            {
              ...validFile,
              role: "image",
              path: afterFree.file!.path,
            },
          ],
          imageLimits: WORKER_IMAGE_PREPROCESS_LIMITS,
          strictUploadedImages: true,
        }),
      ).rejects.toThrow(/does not match/i);
    } finally {
      await s1.dispose();
      await s2.dispose();
      await host.close();
      await removeTempDir(root);
    }
  });

  test("rejects image attachments on ap-custom (create & send) and pre-validates workspace.create.request before provisioning", async () => {
    const root = await createTempDir("paseo-worker-ap-ws-", { cleanup: "manual" });
    const host = createWorkerLogicalHost(root, "ctr-000000000033", "pod-ap", ["codex", "omp"]);
    const messages: SessionOutboundMessage[] = [];
    const { session, dispose } = createWorkerSession({
      paseoHome: host.home,
      logicalHost: host,
      messages,
    });
    try {
      const uploadId = `upload_${randomUUID()}`;
      await mkdir(join(host.home, "uploads", uploadId), { recursive: true });
      const validPngPath = join(host.home, "uploads", uploadId, "shot.png");
      await writeFile(validPngPath, TINY_PNG_BYTES);
      const imgAttachment: UploadedFileAttachment & { role: "image" } = {
        type: "uploaded_file",
        role: "image",
        id: uploadId,
        fileName: "shot.png",
        mimeType: "image/png",
        size: TINY_PNG_BYTES.byteLength,
        path: validPngPath,
      };

      // 1. prepareWorkerAttachments rejects role: "image" for ap-custom.
      await expect(
        prepareWorkerAttachments({
          paseoHome: host.home,
          provider: AP_CONVERSATION_PROVIDER,
          text: "hi",
          attachments: [imgAttachment],
        }),
      ).rejects.toThrow(/text input only/i);

      // 2. Defense-in-depth: sendApConversationMessage directly rejects msg.attachments.
      const apSession = new ApConversationSession();
      await expect(
        apSession.sendApConversationMessage({
          host,
          record: {
            id: "agent-ap",
            provider: AP_CONVERSATION_PROVIDER,
            cwd: "/workspace",
            workspaceId: "wks-1",
            createdAt: "2026-06-01T00:00:00.000Z",
            updatedAt: "2026-06-01T00:00:00.000Z",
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

      // 3. workspace.create.request with invalid uploaded image fails BEFORE creating a workspace.
      const spoofId = `upload_${randomUUID()}`;
      await mkdir(join(host.home, "uploads", spoofId), { recursive: true });
      const spoofPath = join(host.home, "uploads", spoofId, "spoof.png");
      await writeFile(spoofPath, Buffer.from("not-a-png"));

      const project = createPersistedProjectRecord({
        projectId: "prj-worker-1",
        rootPath: "/workspace",
        kind: "non_git",
        displayName: "Workspace",
        createdAt: "2026-06-01T00:00:00.000Z",
        updatedAt: "2026-06-01T00:00:00.000Z",
      });
      await host.projects.upsert(project);

      await session.handleMessage({
        type: "workspace.create.request",
        requestId: "req-ws-bad-img",
        source: { kind: "directory", projectId: project.projectId, path: "/workspace" },
        agent: {
          config: { provider: "codex", cwd: "/workspace" },
          initialPrompt: "Inspect spoof",
          attachments: [
            {
              type: "uploaded_file",
              role: "image",
              id: spoofId,
              fileName: "spoof.png",
              mimeType: "image/png",
              size: 9,
              path: spoofPath,
            },
          ],
        },
      });
      const wsResp = messages.find(
        (m): m is Extract<SessionOutboundMessage, { type: "workspace.create.response" }> =>
          m.type === "workspace.create.response" && m.payload.requestId === "req-ws-bad-img",
      );
      expect(wsResp?.payload.workspace).toBeNull();
      expect(wsResp?.payload.error).toMatch(/raster image/i);
      expect(await host.workspaces.listAll()).toEqual([]);

      // Also reject ap-custom + image on workspace.create.request before provisioning.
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
      const wsApResp = messages.find(
        (m): m is Extract<SessionOutboundMessage, { type: "workspace.create.response" }> =>
          m.type === "workspace.create.response" && m.payload.requestId === "req-ws-ap-img",
      );
      expect(wsApResp?.payload.workspace).toBeNull();
      expect(wsApResp?.payload.error).toMatch(/text input only/i);
      expect(await host.workspaces.listAll()).toEqual([]);

      // Also verify direct create_agent_request and send_agent_message_request through Session
      // reject image attachments on ap-custom and deliver mixed text + image on native codex.
      const workspace = createPersistedWorkspaceRecord({
        workspaceId: "wks_0000000000000033",
        serverId: host.identity.serverId,
        projectId: project.projectId,
        displayName: "Workspace",
        cwd: "/workspace",
        kind: "directory",
        createdAt: "2026-06-01T00:00:00.000Z",
        updatedAt: "2026-06-01T00:00:00.000Z",
      });
      await host.workspaces.upsert(workspace);
      await host.agents.upsert({
        id: "agent-ap-session",
        provider: AP_CONVERSATION_PROVIDER,
        cwd: "/workspace",
        workspaceId: workspace.workspaceId,
        config: {},
        createdAt: "2026-06-01T00:00:00.000Z",
        updatedAt: "2026-06-01T00:00:00.000Z",
        lastUserMessageAt: null,
        title: "AP",
        persistence: { provider: AP_CONVERSATION_PROVIDER, sessionId: "conv-session" },
      });
      const codexAgentId = randomUUID();
      await host.agents.upsert({
        id: codexAgentId,
        provider: "codex",
        cwd: "/workspace",
        workspaceId: workspace.workspaceId,
        config: {},
        createdAt: "2026-06-01T00:00:00.000Z",
        updatedAt: "2026-06-01T00:00:00.000Z",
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
      expect(
        messages.find(
          (m): m is Extract<SessionOutboundMessage, { type: "send_agent_message_response" }> =>
            m.type === "send_agent_message_response" && m.payload.requestId === "req-ap-send-img",
        )?.payload,
      ).toMatchObject({ accepted: false, error: expect.stringMatching(/text input only/i) });

      // Mixed text doc + uploaded image through Session.handleMessage send_agent_message_request.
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

      const docUploadId = `upload_${randomUUID()}`;
      await mkdir(join(host.home, "uploads", docUploadId), { recursive: true });
      const docPath = join(host.home, "uploads", docUploadId, "spec.ts");
      const docContent = "export const answer = 42;\n";
      await writeFile(docPath, docContent);
      const authority = new WorkerAuthority(host, [
        "daemon.read",
        "workspace.read",
        "workspace.write",
      ]);
      await workerAdmission.run(authority, () =>
        session.handleMessage({
          type: "send_agent_message_request",
          requestId: "req-codex-mixed",
          agentId: codexAgentId,
          messageId: "m-codex-mixed-1",
          text: "Review both",
          attachments: [
            {
              type: "uploaded_file",
              id: docUploadId,
              fileName: "spec.ts",
              mimeType: "text/plain",
              size: Buffer.byteLength(docContent),
              path: docPath,
            },
            imgAttachment,
          ],
        }),
      );
      expect(
        messages.find(
          (m): m is Extract<SessionOutboundMessage, { type: "send_agent_message_response" }> =>
            m.type === "send_agent_message_response" && m.payload.requestId === "req-codex-mixed",
        )?.payload,
      ).toMatchObject({ accepted: true, error: null });
      expect(deliveredPrompts).toHaveLength(1);
      expect(hasWorkerDocument(deliveredPrompts[0]!)).toBe(true);
      const deliveredBlocks = deliveredPrompts[0] as Exclude<AgentPromptInput, string>;
      expect(deliveredBlocks.some((b) => b.type === "image")).toBe(true);
      expect(
        deliveredBlocks.some(
          (b) => b.type === "text" && b.text.includes("export const answer = 42;"),
        ),
      ).toBe(true);

      // Disconnecting a session with in-flight uploads releases its LogicalHost upload slots.
      const extraMsgs: SessionOutboundMessage[] = [];
      const tempSession = createWorkerSession({
        paseoHome: host.home,
        logicalHost: host,
        messages: extraMsgs,
      });
      const tempSrc = {};
      for (let i = 1; i <= 4; i++) {
        await tempSession.session.handleMessage(
          {
            type: "file.upload.request",
            requestId: `disc-${i}`,
            fileName: `disc-${i}.png`,
            mimeType: "image/png",
            size: TINY_PNG_BYTES.byteLength,
            modifiedAt: "2026-06-01T00:00:00.000Z",
          },
          tempSrc,
        );
      }
      expect(host.tryAcquireUploadSlot()).toBeNull();
      await tempSession.dispose();
      const slotAfterDisconnect = host.tryAcquireUploadSlot();
      expect(slotAfterDisconnect).not.toBeNull();
      slotAfterDisconnect?.();
    } finally {
      await dispose();
      await host.close();
      await removeTempDir(root);
    }
  });

  test("releases upload slot if ownership.operation throws, blocks image upload/readback without image providers, and sniffs spoofed inline images at admission", async () => {
    const root = await createTempDir("paseo-worker-review-fixes-", { cleanup: "manual" });
    const imageHost = createWorkerLogicalHost(root, "ctr-000000000044", "pod-44", ["codex"]);
    const noImageHost = createWorkerLogicalHost(
      root,
      "ctr-000000000045",
      "pod-45",
      [] as unknown as ("codex" | "omp")[],
    );
    const noImgMessages: SessionOutboundMessage[] = [];
    const noImgSession = createWorkerSession({
      paseoHome: noImageHost.home,
      logicalHost: noImageHost,
      messages: noImgMessages,
    });
    const fileObserver = new FileObserver();
    try {
      // 1. P0: If ownership.operation throws (e.g. detached/closed source), LogicalHost slot is NOT leaked.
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
              size: TINY_PNG_BYTES.byteLength,
              modifiedAt: "2026-06-01T00:00:00.000Z",
            },
            throwingOwnership,
            true,
            release!,
          ),
        ).toThrow(/Operation source is closed/);
      }
      // All 4 slots remain available (none leaked).
      const acquired = Array.from({ length: 4 }, () => imageHost.tryAcquireUploadSlot());
      expect(acquired.every((slot) => slot !== null)).toBe(true);
      expect(imageHost.tryAcquireUploadSlot()).toBeNull();
      for (const release of acquired) release?.();

      // 2. P1: Worker Host without codex/omp rejects image uploads and preview readback, while keeping text uploads working.
      const src = {};
      await noImgSession.session.handleMessage(
        {
          type: "file.upload.request",
          requestId: "no-img-upload",
          fileName: "photo.png",
          mimeType: "image/png",
          size: TINY_PNG_BYTES.byteLength,
          modifiedAt: "2026-06-01T00:00:00.000Z",
        },
        src,
      );
      expect(
        noImgMessages.find(
          (m): m is Extract<SessionOutboundMessage, { type: "file.upload.response" }> =>
            m.type === "file.upload.response" && m.payload.requestId === "no-img-upload",
        )?.payload,
      ).toMatchObject({
        file: null,
        error: expect.stringMatching(/Image uploads are unavailable/i),
      });

      const noImgAuthority = new WorkerAuthority(noImageHost, [
        "daemon.read",
        "workspace.read",
        "workspace.write",
      ]);
      const textUpload = await workerAdmission.run(noImgAuthority, () =>
        uploadFileOverSession({
          session: noImgSession.session,
          messages: noImgMessages,
          source: src,
          requestId: "no-img-text-ok",
          fileName: "notes.md",
          mimeType: "text/markdown",
          bytes: Buffer.from("# ok\n"),
        }),
      );
      expect(textUpload.error).toBeNull();

      const preSeededId = `upload_${randomUUID()}`;
      await mkdir(join(noImageHost.home, "uploads", preSeededId), { recursive: true });
      const preSeededPath = join(noImageHost.home, "uploads", preSeededId, "shot.png");
      await writeFile(preSeededPath, TINY_PNG_BYTES);
      await noImgSession.session.handleMessage(
        {
          type: "file_explorer_request",
          requestId: "no-img-readback",
          cwd: "/",
          path: preSeededPath,
          mode: "file",
          acceptBinary: true,
        },
        src,
      );
      expect(
        noImgMessages.find(
          (m): m is Extract<SessionOutboundMessage, { type: "file_explorer_response" }> =>
            m.type === "file_explorer_response" && m.payload.requestId === "no-img-readback",
        )?.payload,
      ).toMatchObject({
        file: null,
        error: "Worker workspace not found",
      });

      // 3. P1: Spoofed legacy inline msg.images are rejected at admission before writing to disk.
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
      const createdUploads = await readdir(join(inlineHome, "uploads")).catch(() => []);
      expect(createdUploads).toEqual([]);

      // Valid inline PNG passes admission and strict Worker resolution cleanly.
      const validInline = await resolveAgentPrompt({
        paseoHome: inlineHome,
        text: "valid inline",
        images: [{ data: TINY_PNG_BYTES.toString("base64"), mimeType: "image/png" }],
        imageLimits: WORKER_IMAGE_PREPROCESS_LIMITS,
        strictUploadedImages: true,
      });
      expect(validInline.uploadedImages).toHaveLength(1);
    } finally {
      fileObserver.dispose();
      await noImgSession.dispose();
      await imageHost.close();
      await noImageHost.close();
      await removeTempDir(root);
    }
  });
});
