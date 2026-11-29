import { createServer, type ServerOptions } from "node:https";
import type { IncomingMessage } from "node:http";
import { readFile } from "node:fs/promises";
import path from "node:path";
import { TLSSocket } from "node:tls";
import type { AddressInfo } from "node:net";
import { WebSocket, WebSocketServer } from "ws";
import {
  acquirePidLock,
  PidLockError,
  releasePidLock,
  startPidLockHeartbeat,
} from "../pid-lock.js";
import {
  AGENT_SETTINGS_HEADER,
  AGENT_SETTINGS_VERSION,
  EXECUTION_FEATURES_HEADER,
  EXECUTION_MAX_CALLS,
  EXECUTION_MAX_FRAME,
  EXECUTION_PATH,
  EXECUTION_PROTOCOL,
  RUNTIME_RESTART_FEATURE,
  WORKSPACE_OPERATIONS_HEADER,
  SCHEDULE_STORAGE_HEADER,
  SCHEDULE_STORAGE_VERSION,
  isScheduleOperation,
  PUSH_HEADER,
  PUSH_VERSION,
  PUSH_OPERATION_KINDS,
  WORKSPACE_OPERATIONS_VERSION,
  ExecutionRequestSchema,
  WorkerOperationError,
  decodeJson,
  type ExecutionResponse,
  type WorkerEvent,
  type WorkerOperation,
} from "./execution-protocol.js";
import { WorkerBindingSchema, sameWorkerBinding, type WorkerBinding } from "./leases.js";
import { DICTATION_HEADER, DICTATION_VERSION } from "./remote-dictation-protocol.js";
import { NATIVE_VOICE_HEADER, VOICE_HEADER, VOICE_VERSION, VOICE_OPERATION_KINDS } from "./remote-voice-protocol.js";
import { BROWSER_HEADER, BROWSER_OPERATION_KINDS, BROWSER_VERSION } from "./remote-browser-protocol.js";
import { HUB_EVENT_TYPES, HUB_HEADER, HUB_OPERATION_KINDS, HUB_VERSION } from "./remote-hub-protocol.js";
import { PASEO_TOOLS_OPERATION_KINDS } from "./remote-paseo-tools-protocol.js";
import { readResidentPreview, type ResidentScriptPreview } from "./resident-preview.js";
import { SCRIPT_PREVIEW_HEADER } from "./script-preview-proxy.js";

export interface ResidentRuntime {
  execute(operation: Exclude<WorkerOperation, { kind: "restartRuntime" }>): Promise<unknown>;
  restartRuntime?(keepTerminals: boolean): Promise<void>;
  workspaceOperations?: true;
  scheduleStorage?: true;
  dictation?: true;
  voice?: true;
  nativeVoice?: true;
  push?: true;
  browser?: true;
  hub?: true;
  agentSettings?: true;
  preview?: ResidentScriptPreview;
  close(): Promise<void>;
}

export interface ResidentExecutionOptions {
  binding: WorkerBinding;
  paseoHome: string;
  listen: { host: string; port: number };
  tls: ServerOptions;
  authorizeCentral(certificateFingerprint256: string, binding: WorkerBinding): boolean;
  openRuntime(
    publish: (event: WorkerEvent) => void,
    signal: AbortSignal,
    binding: WorkerBinding,
  ): Promise<ResidentRuntime>;
  onError(error: unknown): void;
  shutdownRuntime?(): Promise<void>;
}

export async function startResidentExecution(options: ResidentExecutionOptions) {
  const ownBinding = WorkerBindingSchema.parse(options.binding);
  const { paseoHome } = options;
  let preview: ResidentScriptPreview | undefined;
  let executionPeer: string | undefined;
  function centralFingerprint(request: IncomingMessage): string | undefined {
    if (!(request.socket instanceof TLSSocket) || !request.socket.authorized) return;
    const fingerprint = request.socket.getPeerCertificate().fingerprint256;
    if (fingerprint && options.authorizeCentral(fingerprint, ownBinding)) return fingerprint;
  }
  function previewTarget(request: IncomingMessage) {
    if (!preview || !executionPeer || centralFingerprint(request) !== executionPeer) return null;
    return readResidentPreview(request, ownBinding);
  }
  const server = createServer(
    { ...options.tls, requestCert: true, rejectUnauthorized: true },
    (request, response) => {
      const target = previewTarget(request);
      if (!preview || !target) {
        response.writeHead(404).end();
        return;
      }
      void preview(target, request, { response }).catch(() => {
        if (!response.headersSent) response.writeHead(502).end();
        else response.destroy();
      });
    },
  );
  const upgrades = new WebSocketServer({
    noServer: true,
    maxPayload: EXECUTION_MAX_FRAME,
    handleProtocols: (protocols) =>
      protocols.has(EXECUTION_PROTOCOL) ? EXECUTION_PROTOCOL : false,
  });
  const shutdown = new AbortController();
  let active: Promise<void> | undefined;
  let socket: WebSocket | undefined;
  let listeningStopped: Promise<void> | undefined;
  function stopListening() {
    if (!listeningStopped) {
      shutdown.abort();
      preview = undefined;
      socket?.terminate();
      listeningStopped = new Promise<void>((resolve) => server.close(() => resolve()));
      server.closeAllConnections();
    }
    return listeningStopped;
  }
  server.on("upgrade", (request, stream, head) => {
    if (request.headers[SCRIPT_PREVIEW_HEADER] !== undefined) {
      const target = previewTarget(request);
      if (!preview || !target) {
        stream.end("HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n");
        return;
      }
      void preview(target, request, { socket: stream, head }).catch(() => stream.destroy());
      return;
    }
    const fingerprint = centralFingerprint(request);
    if (!fingerprint) {
      stream.end("HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n");
      return;
    }
    if (
      request.url !== EXECUTION_PATH ||
      request.headers["sec-websocket-protocol"] !== EXECUTION_PROTOCOL
    ) {
      stream.end("HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n");
      return;
    }
    if (shutdown.signal.aborted || active) {
      stream.end("HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\n\r\n");
      return;
    }
    upgrades.handleUpgrade(request, stream, head, (connected) => {
      socket = connected;
      executionPeer = fingerprint;
      active = handleChannel(
        connected,
        ownBinding,
        options,
        (handler) => { preview = handler; },
        request.headers[EXECUTION_FEATURES_HEADER] === RUNTIME_RESTART_FEATURE,
        request.headers[WORKSPACE_OPERATIONS_HEADER] === WORKSPACE_OPERATIONS_VERSION,
        request.headers[SCHEDULE_STORAGE_HEADER] === SCHEDULE_STORAGE_VERSION,
        request.headers[DICTATION_HEADER] === DICTATION_VERSION,
        request.headers[VOICE_HEADER] === VOICE_VERSION,
        request.headers[NATIVE_VOICE_HEADER] === VOICE_VERSION,
        request.headers[PUSH_HEADER] === PUSH_VERSION,
        request.headers[BROWSER_HEADER] === BROWSER_VERSION,
        request.headers[HUB_HEADER] === HUB_VERSION,
        request.headers[AGENT_SETTINGS_HEADER] === AGENT_SETTINGS_VERSION,
      )
        .catch((error: unknown) => {
          // Stay fenced until the host stops this resident, even if no client is connected.
          void stopListening();
          options.onError(error);
        })
        .finally(() => {
          preview = undefined;
          executionPeer = undefined;
          active = undefined;
          socket = undefined;
        });
    });
  });
  await acquirePidLock(paseoHome, null, { exclusive: true });
  try {
    const diskId = (await readFile(path.join(paseoHome, "server-id"), "utf8")).trim();
    if (ownBinding.serverId !== diskId) throw new Error("worker_server_id_mismatch");
    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(options.listen, () => {
        server.removeListener("error", reject);
        resolve();
      });
    });
  } catch (error) {
    await releasePidLock(paseoHome);
    throw error;
  }
  server.on("error", options.onError);
  const stopLockHeartbeat = startPidLockHeartbeat(paseoHome, {
    keepAlive: true,
    async onError(error) {
      options.onError(error);
      if (!(error instanceof PidLockError)) return;
      try {
        await close();
      } catch (cleanupError) {
        options.onError(cleanupError);
      }
    },
  });
  let closing: Promise<void> | undefined;
  function close() {
    return (closing ??= (async () => {
      const stopped = stopListening();
      await active;
      await options.shutdownRuntime?.();
      await stopped;
      stopLockHeartbeat();
      await releasePidLock(paseoHome);
    })());
  }
  return { port: (server.address() as AddressInfo).port, close };
}

async function handleChannel(
  socket: WebSocket,
  binding: WorkerBinding,
  options: ResidentExecutionOptions,
  setPreview: (preview: ResidentScriptPreview | undefined) => void,
  negotiateRestart: boolean,
  negotiateWorkspaceOperations: boolean,
  negotiateScheduleStorage: boolean,
  negotiateDictation: boolean,
  negotiateVoice: boolean,
  negotiateNativeVoice: boolean,
  negotiatePush: boolean,
  negotiateBrowser: boolean,
  negotiateHub: boolean,
  negotiateAgentSettings: boolean,
): Promise<void> {
  const lifetime = new AbortController();
  const inflight = new Map<string, Promise<void>>();
  let runtime: Promise<ResidentRuntime> | undefined;
  let admitted: ResidentRuntime | undefined;
  let reset: Promise<void> | undefined;
  const timer = setTimeout(() => socket.terminate(), 10_000);
  let alive = true;
  socket.on("pong", () => {
    alive = true;
  });
  const heartbeat = setInterval(() => {
    if (!alive) return socket.terminate();
    alive = false;
    socket.ping();
  }, 5_000);
  const closed = new Promise<void>((resolve) =>
    socket.once("close", () => {
      clearInterval(heartbeat);
      clearTimeout(timer);
      lifetime.abort();
      setPreview(undefined);
      resolve();
    }),
  );
  socket.on("error", () => socket.terminate());
  function send(message: ExecutionResponse): void {
    if (socket.readyState !== WebSocket.OPEN) return;
    const frame = JSON.stringify(message);
    if (Buffer.byteLength(frame) + socket.bufferedAmount > EXECUTION_MAX_FRAME) {
      socket.terminate();
      return;
    }
    socket.send(frame, (error) => {
      if (error) socket.terminate();
    });
  }
  socket.on("message", (raw, binary) => {
    const parsed = ExecutionRequestSchema.safeParse(binary ? undefined : decodeJson(raw));
    if (lifetime.signal.aborted || !parsed.success) return socket.terminate();
    const message = parsed.data;
    if (message.kind === "bind") {
      if (runtime || !sameWorkerBinding(binding, message.binding)) return socket.terminate();
      runtime = options.openRuntime(
        (event) => {
          if (!admitted) return;
          if (event.type === "plugin" && event.event.type === "pluginNotification" && !(negotiatePush && admitted.push)) return;
          if (event.type === "browserAction" && !(negotiateBrowser && admitted.browser)) return;
          if (HUB_EVENT_TYPES.has(event.type) && !(negotiateHub && admitted.hub)) return;
          if ((event.type === "paseoToolsAction" || event.type === "workspaceAutoArchiveSnapshot") &&
              !(negotiateAgentSettings && admitted.agentSettings)) return;
          send({ kind: "event", event });
        },
        lifetime.signal,
        binding,
      );
      void runtime.then(
        (opened) => {
          if (lifetime.signal.aborted) return;
          admitted = opened;
          setPreview(opened.preview);
          clearTimeout(timer);
          return send({
            kind: "bound",
            binding,
            ...(negotiateRestart && opened.restartRuntime ? { restartRuntime: true } : {}),
            ...(negotiateWorkspaceOperations && opened.workspaceOperations
              ? { workspaceOperations: true }
              : {}),
            ...(negotiateScheduleStorage && opened.scheduleStorage ? { scheduleStorage: true } : {}),
            ...(negotiateDictation && opened.dictation ? { dictation: true } : {}),
            ...(negotiateVoice && opened.voice ? { voice: true } : {}),
            ...(negotiateVoice && negotiateNativeVoice && opened.nativeVoice ? { nativeVoice: true } : {}),
            ...(negotiatePush && opened.push ? { push: true } : {}),
            ...(negotiateBrowser && opened.browser ? { browser: true } : {}),
            ...(negotiateHub && opened.hub ? { hub: true } : {}),
            ...(negotiateAgentSettings && opened.agentSettings ? { agentSettings: true } : {}),
          });
        },
        () => socket.terminate(),
      );
      return;
    }
    if (!admitted || inflight.has(message.id) || inflight.size >= EXECUTION_MAX_CALLS)
      return socket.terminate();
    const { operation, id } = message;
    if (("agentSettings" in operation || operation.kind === "orchestration.skills" ||
        PASEO_TOOLS_OPERATION_KINDS.has(operation.kind) ||
        operation.kind === "workspaceAutoArchiveObserve" || operation.kind === "workspaceAutoArchiveConfirm") &&
        !(negotiateAgentSettings && admitted.agentSettings)) {
      send({ kind: "error", id, code: "worker_agent_settings_unsupported" });
      return;
    }
    if (isScheduleOperation(operation) && !(negotiateScheduleStorage && admitted.scheduleStorage)) {
      send({ kind: "error", id, code: "worker_schedule_storage_unsupported" });
      return;
    }
    if (VOICE_OPERATION_KINDS.has(operation.kind) && !(negotiateVoice && admitted.voice)) {
      send({ kind: "error", id, code: "worker_voice_unsupported" });
      return;
    }
    if ((operation.kind === "voiceSpeak" || operation.kind === "voiceSpeakCancel") &&
        !(negotiateNativeVoice && admitted.nativeVoice)) {
      send({ kind: "error", id, code: "worker_native_voice_unsupported" });
      return;
    }
    if (PUSH_OPERATION_KINDS.has(operation.kind) && !(negotiatePush && admitted.push)) {
      send({ kind: "error", id, code: "worker_push_unsupported" });
      return;
    }
    if (BROWSER_OPERATION_KINDS.has(operation.kind) && !(negotiateBrowser && admitted.browser)) {
      send({ kind: "error", id, code: "worker_browser_unsupported" });
      return;
    }
    if (HUB_OPERATION_KINDS.has(operation.kind) && !(negotiateHub && admitted.hub)) {
      send({ kind: "error", id, code: "worker_hub_unsupported" });
      return;
    }
    if (reset && operation.kind !== "voiceAgentResult") {
      send({ kind: "error", id, code: "worker_restarting" });
      return;
    }
    if (operation.kind === "restartRuntime") {
      if (!negotiateRestart || !admitted.restartRuntime) {
        send({ kind: "error", id, code: "worker_restart_unsupported" });
        return;
      }
      setPreview(undefined);
      const restart = admitted.restartRuntime.bind(admitted);
      reset = Promise.allSettled(inflight.values()).then(() =>
        lifetime.signal.aborted ? undefined : restart(operation.keepTerminals),
      );
      void reset.then(
        () => send({ kind: "result", id, value: null }),
        () => send({ kind: "error", id, code: "worker_restart_unconfirmed" }),
      );
      return;
    }
    const task = admitted
      .execute(operation)
      .then(
        (value) => send({ kind: "result", id: message.id, value }),
        (error: unknown) => {
          if (!(error instanceof WorkerOperationError)) options.onError(error);
          send({
            kind: "error",
            id: message.id,
            code: error instanceof WorkerOperationError ? error.message : "worker_operation_failed",
          });
        },
      )
      .finally(() => inflight.delete(message.id));
    inflight.set(message.id, task);
  });
  await closed;
  try {
    try {
      await reset;
    } finally {
      if (runtime) await (await runtime).close();
    }
  } finally {
    await Promise.allSettled(inflight.values());
  }
}
