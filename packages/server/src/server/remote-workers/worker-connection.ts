import { randomUUID } from "node:crypto";
import { AsyncLocalStorage } from "node:async_hooks";
import { DICTATION_HEADER, DICTATION_VERSION } from "./remote-dictation-protocol.js";
import { NATIVE_VOICE_HEADER, VOICE_HEADER, VOICE_VERSION, VOICE_OPERATION_KINDS } from "./remote-voice-protocol.js";
import { BROWSER_HEADER, BROWSER_OPERATION_KINDS, BROWSER_VERSION } from "./remote-browser-protocol.js";
import { HUB_EVENT_TYPES, HUB_HEADER, HUB_OPERATION_KINDS, HUB_VERSION } from "./remote-hub-protocol.js";
import { createWorkerTlsAgent, type WorkerTlsClientOptions } from "./worker-tls.js";
import { WebSocket } from "ws";
import { sameWorkerBinding, type ActiveWorkerTarget } from "./leases.js";
import {
  AGENT_SETTINGS_HEADER,
  AGENT_SETTINGS_VERSION,
  EXECUTION_FEATURES_HEADER,
  EXECUTION_MAX_CALLS,
  EXECUTION_MAX_FRAME,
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
  WORKSPACE_OPERATION_KINDS,
  ExecutionResponseSchema,
  WorkerOperationError,
  decodeJson,
  operationResults,
  type WorkerEvent,
  type WorkerOperation,
  type WorkerResult,
} from "./execution-protocol.js";
import type { RemotePluginAction } from "./remote-plugins-protocol.js";

const pluginSourceActions: ReadonlySet<RemotePluginAction["action"]> = new Set([
  "listRegistry",
  "getRegistryPlugin",
  "installSource",
  "statusSources",
  "updateSources",
  "previewUpdates",
  "applyUpdates",
  "usageReports",
  "usageLegacy",
]);

export type { WorkerTlsClientOptions } from "./worker-tls.js";

export class WorkerConnection {
  private readonly socket: WebSocket;
  private readonly pending = new Map<
    string,
    { resolve(value: unknown): void; reject(error: Error): void }
  >();
  private readonly binding: Promise<void>;
  private readonly lifetime = new AbortController();
  readonly signal = this.lifetime.signal;
  private runtimeRestart = false;
  private workspaceOperations = false;
  private scheduleStorage = false;
  private readonly scheduleDispatch = new AsyncLocalStorage<AbortSignal>();
  private dictation = false;
  private voice = false;
  private nativeVoice = false;
  private push = false;
  private browser = false;
  private hub = false;
  private agentSettings = false;

  get supportsAgentSettings() {
    return this.agentSettings;
  }

  get supportsHub() {
    return this.hub;
  }

  get supportsBrowser() {
    return this.browser;
  }

  get supportsVoice() {
    return this.voice;
  }

  get supportsNativeVoice() {
    return this.nativeVoice;
  }

  get supportsPush() {
    return this.push;
  }

  get supportsDictation() {
    return this.dictation;
  }

  get supportsWorkspaceOperations() {
    return this.workspaceOperations;
  }

  get supportsScheduleStorage() {
    return this.scheduleStorage;
  }

  withScheduleDispatch<T>(authorization: AbortSignal, dispatch: () => T): T {
    return this.scheduleDispatch.run(authorization, dispatch);
  }

  assertScheduleDispatchAuthorized(): void {
    this.scheduleDispatch.getStore()?.throwIfAborted();
  }

  get supportsRuntimeRestart() {
    return this.runtimeRestart;
  }

  constructor(
    lease: ActiveWorkerTarget,
    tls: WorkerTlsClientOptions,
    private onEvent: (event: WorkerEvent) => void = () => {},
  ) {
    const { workerId, podUid, serverId } = lease.target;
    const binding = { workerId, podUid, serverId };
    const endpoint = new URL(lease.target.endpoint);
    if (endpoint.username || endpoint.password || endpoint.hash || endpoint.search)
      throw new Error("invalid_worker_endpoint");
    if (lease.signal.aborted) throw new Error("worker_unavailable");
    const agent = createWorkerTlsAgent(tls, lease.target.certFingerprint256);
    this.socket = new WebSocket(endpoint, EXECUTION_PROTOCOL, {
      agent,
      headers: {
        [EXECUTION_FEATURES_HEADER]: RUNTIME_RESTART_FEATURE,
        [WORKSPACE_OPERATIONS_HEADER]: WORKSPACE_OPERATIONS_VERSION,
        [SCHEDULE_STORAGE_HEADER]: SCHEDULE_STORAGE_VERSION,
        [DICTATION_HEADER]: DICTATION_VERSION,
        [VOICE_HEADER]: VOICE_VERSION,
        [NATIVE_VOICE_HEADER]: VOICE_VERSION,
        [PUSH_HEADER]: PUSH_VERSION,
        [BROWSER_HEADER]: BROWSER_VERSION,
        [HUB_HEADER]: HUB_VERSION,
        [AGENT_SETTINGS_HEADER]: AGENT_SETTINGS_VERSION,
      },
      followRedirects: false,
      handshakeTimeout: 5_000,
      maxPayload: EXECUTION_MAX_FRAME,
      perMessageDeflate: false,
    });
    const socket = this.socket;
    let bound = false;
    this.binding = new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => this.close(), 10_000);
      const stop = () => this.close();
      lease.signal.addEventListener("abort", stop, { once: true });
      socket.on("error", stop);
      socket.once("close", () => {
        clearTimeout(timer);
        lease.signal.removeEventListener("abort", stop);
        agent.destroy();
        this.lifetime.abort();
        const error = new WorkerOperationError("worker_connection_lost");
        reject(error);
        for (const pending of this.pending.values()) pending.reject(error);
        this.pending.clear();
      });
      socket.once("open", () => socket.send(JSON.stringify({ kind: "bind", binding })));
      socket.on("message", (raw, binary) => {
        const decoded = binary ? undefined : decodeJson(raw);
        const parsed = ExecutionResponseSchema.safeParse(decoded);
        if (!parsed.success || lease.signal.aborted) return this.close();
        const message = parsed.data;
        if (!bound) {
          if (message.kind !== "bound" || !sameWorkerBinding(binding, message.binding))
            return this.close();
          this.runtimeRestart = message.restartRuntime === true;
          this.workspaceOperations = message.workspaceOperations === true;
          this.scheduleStorage = message.scheduleStorage === true;
          this.dictation = message.dictation === true;
          this.voice = message.voice === true;
          this.nativeVoice = message.nativeVoice === true;
          this.push = message.push === true;
          this.browser = message.browser === true;
          this.hub = message.hub === true;
          this.agentSettings = message.agentSettings === true;
          bound = true;
          clearTimeout(timer);
          resolve();
          return;
        }
        if (message.kind === "bound") return this.close();
        if (message.kind === "event") {
          if (!this.hub && HUB_EVENT_TYPES.has(message.event.type)) return this.close();
          this.onEvent(message.event);
          return;
        }
        const pending = this.pending.get(message.id);
        if (!pending) return this.close();
        this.pending.delete(message.id);
        if (message.kind === "error") pending.reject(new WorkerOperationError(message.code));
        else pending.resolve(message.value);
      });
    });
    void this.binding.catch(() => undefined);
  }

  setEventHandler(handler: (event: WorkerEvent) => void) {
    this.onEvent = handler;
  }

  async ready(): Promise<void> {
    await this.binding;
    if (this.socket.readyState !== WebSocket.OPEN)
      throw new WorkerOperationError("worker_unavailable");
  }

  async call<K extends WorkerOperation["kind"]>(
    operation: WorkerOperation & { kind: K },
  ): Promise<WorkerResult<K>> {
    await this.ready();
    const request: WorkerOperation = operation;
    if (HUB_OPERATION_KINDS.has(operation.kind) && !this.hub) {
      throw new WorkerOperationError("worker_hub_unsupported");
    }
    if (VOICE_OPERATION_KINDS.has(operation.kind) && !this.voice) {
      throw new WorkerOperationError("worker_voice_unsupported");
    }
    if ((operation.kind === "voiceSpeak" || operation.kind === "voiceSpeakCancel") && !this.nativeVoice) {
      throw new WorkerOperationError("worker_native_voice_unsupported");
    }
    if (PUSH_OPERATION_KINDS.has(operation.kind) && !this.push) {
      throw new WorkerOperationError("worker_push_unsupported");
    }
    if (BROWSER_OPERATION_KINDS.has(operation.kind) && !this.browser) {
      throw new WorkerOperationError("worker_browser_unsupported");
    }
    if (WORKSPACE_OPERATION_KINDS.has(operation.kind) && !this.workspaceOperations) {
      throw new WorkerOperationError("worker_workspace_operations_unsupported");
    }
    if (isScheduleOperation(operation) && !this.scheduleStorage) {
      throw new WorkerOperationError("worker_schedule_storage_unsupported");
    }
    if (
      request.kind === "plugin" &&
      pluginSourceActions.has(request.request.action) &&
      !this.workspaceOperations
    ) {
      throw new WorkerOperationError("worker_plugin_sources_unsupported");
    }
    if (this.pending.size >= EXECUTION_MAX_CALLS) throw new WorkerOperationError("worker_busy");
    const id = randomUUID();
    const frame = JSON.stringify({ kind: "call", id, operation });
    if (
      Buffer.byteLength(frame) > EXECUTION_MAX_FRAME ||
      this.socket.bufferedAmount > EXECUTION_MAX_FRAME
    ) {
      throw new WorkerOperationError("worker_request_too_large");
    }
    // Once sent, leave the call in flight. State writes and cleanup must still
    // finish so the stock scheduler can record or recover the admitted run.
    if (
      request.kind === "spawn" ||
      request.kind === "stdin" ||
      request.kind === "worktreeMaterialize" ||
      request.kind === "worktreeStartSetup" ||
      (request.kind === "plugin" &&
        (request.request.action === "providerConnect" || request.request.action === "providerSend"))
    ) this.assertScheduleDispatchAuthorized();
    const value = await new Promise<unknown>((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      this.socket.send(frame, (error) => {
        if (error) this.close();
      });
    });
    return operationResults[operation.kind].parse(value) as WorkerResult<K>;
  }

  close(): void {
    this.socket.terminate();
  }
}
