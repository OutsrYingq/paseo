import { createHash } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { isDeepStrictEqual } from "node:util";
import type { Logger } from "pino";
import {
  AP_CONVERSATION_PROVIDER as provider,
  ApConversationError,
  type ApConversationEvent,
  type ApConversations,
  type ApConversationSnapshot,
} from "../ap-conversations.js";
import type {
  AgentClient,
  AgentOptionControl,
  AgentPermissionRequest,
  AgentPermissionResponse,
  AgentSessionConfig,
  AgentStreamEvent,
  AgentTimelineItem,
  AgentUsage,
  FetchCatalogOptions,
  ProviderRefreshContext,
} from "./agent-sdk-types.js";
import type { AgentSession } from "./agent-sdk-types.js";
import type { ProviderDefinition } from "./provider-registry.js";

const ACTIVE_POLL_MS = 750;
const ACTIVE_LONG_POLL_WAIT_MS = 4_000;
const IDLE_POLL_MS = 3_000;
const MAX_BACKOFF_MS = 10_000;
const PASSIVE_PREEMPTED = Symbol("ap-passive-preempted");

function errorBackoffMs(consecutiveFailures: number): number {
  return Math.min(ACTIVE_POLL_MS * 2 ** Math.min(consecutiveFailures - 1, 4), MAX_BACKOFF_MS);
}

function awaitWithSignal<T>(
  promise: Promise<T>,
  signal?: AbortSignal,
  onAbortEarly?: () => void,
): Promise<T> {
  if (!signal) return promise;
  if (signal.aborted) {
    onAbortEarly?.();
    return Promise.reject(signal.reason);
  }
  return new Promise<T>((resolve, reject) => {
    const onAbort = () => {
      onAbortEarly?.();
      reject(signal.reason);
    };
    signal.addEventListener("abort", onAbort, { once: true });
    void (async () => {
      try {
        const value = await promise;
        signal.removeEventListener("abort", onAbort);
        resolve(value);
      } catch (error: unknown) {
        signal.removeEventListener("abort", onAbort);
        reject(error);
      }
    })();
  });
}

const capabilities = {
  supportsStreaming: true,
  supportsSessionPersistence: true,
  supportsDynamicModes: false,
  supportsMcpServers: false,
  supportsReasoningStream: false,
  supportsToolInvocations: true,
};

function definitionControls(thinkingLevel: string | undefined): AgentOptionControl[] {
  if (!thinkingLevel) return [];
  // The stock composer renders the label when no choices are offered.
  return [
    {
      type: "select",
      key: "apThinkingLevel",
      label: thinkingLevel,
      tooltip: "Thinking effort is configured in AgentPlatform",
      choices: [],
    },
  ];
}

export class ApConversationProvider implements AgentClient {
  readonly provider = provider;
  readonly capabilities = capabilities;
  private readonly sessions = new Map<string, ApConversationSession>();

  constructor(
    readonly api: ApConversations,
    private readonly signal: AbortSignal,
    private readonly logger: Logger,
  ) {}

  definition(): ProviderDefinition {
    return {
      id: provider,
      label: "AP Custom",
      description: "AgentPlatform conversation definitions",
      enabled: true,
      configuration: null,
      derivedFromProviderId: null,
      defaultModeId: null,
      modes: [],
      supportsExactMcpPreapproval: false,
      supportsLaunchWrap: false,
      applyToolPolicy: (config) => config,
      createClient: () => this,
      resolveCreateConfig: ({ providerOptions }) => ({ modeId: undefined, providerOptions }),
      isCreateConfigUnattended: () => false,
      fetchCatalog: (options, _client, context) => this.fetchCatalog(options, context),
    };
  }

  async isAvailable() {
    return !this.signal.aborted;
  }

  async fetchCatalog(_options: FetchCatalogOptions, context?: ProviderRefreshContext) {
    const signal = context ? AbortSignal.any([context.signal, this.signal]) : this.signal;
    const definitions = await this.api.definitions(signal);
    const models = [...new Set(definitions.map(({ model }) => model))].map((id) => ({
      provider,
      id,
      label: id,
    }));
    return { models, modes: [] };
  }

  async listControls(config: AgentSessionConfig) {
    const definitionId = config.providerOptions?.definitionId;
    if (typeof definitionId !== "string" || !definitionId) return { controls: [], options: {} };
    const definitions = await this.api.definitions(this.signal);
    const definition = definitions.find((entry) => entry.definitionId === definitionId);
    return { controls: definitionControls(definition?.thinkingLevel), options: { definitionId } };
  }

  async createSession(): Promise<AgentSession> {
    throw new Error("Start an AP conversation with a definition, workspace, and initial message");
  }

  async resumeSession(
    ...[handle, , , options]: Parameters<AgentClient["resumeSession"]>
  ): Promise<AgentSession> {
    const signal = options?.signal ? AbortSignal.any([this.signal, options.signal]) : this.signal;
    const snapshot = await this.api.snapshot(handle.sessionId, signal);
    const definitions = await this.api.definitions(signal).catch((error: unknown) => {
      signal.throwIfAborted();
      this.logger.warn({ err: error }, "AP definition metadata is unavailable");
      return [];
    });
    const definition = definitions.find((entry) => entry.definitionId === snapshot.definitionId);
    signal.throwIfAborted();
    for (;;) {
      const prior = this.sessions.get(handle.sessionId);
      if (!prior) break;
      await prior.close();
      signal.throwIfAborted();
    }
    const session = new ApConversationSession(
      this.api,
      snapshot,
      this.signal,
      this.logger,
      () => {
        if (this.sessions.get(handle.sessionId) === session) this.sessions.delete(handle.sessionId);
      },
      definition,
    );
    this.sessions.set(handle.sessionId, session);
    return session;
  }

  get(conversationId: string) {
    return this.sessions.get(conversationId);
  }
}

function isTerminal(status: string | undefined) {
  return (
    status === "succeeded" || status === "failed" || status === "cancelled" || status === "unknown"
  );
}

function permissionId(event: ApConversationEvent) {
  return JSON.stringify([event.runId, event.id]);
}

function permissionResolution(event: ApConversationEvent): AgentPermissionResponse | undefined {
  if (event.type !== "permission" || event.status !== "resolved") return;
  // CP persists the Run host's decision in the resolved event's output.
  const output = event.output;
  if (!output || typeof output !== "object" || !("decision" in output)) return;
  if (output.decision === "allow") return { behavior: "allow" };
  if (output.decision === "deny")
    return {
      behavior: "deny",
      ...("reason" in output && typeof output.reason === "string"
        ? { message: output.reason }
        : {}),
    };
}

function toolStatus(status: string | undefined) {
  switch (status) {
    case "failed":
    case "completed":
      return status;
    case "cancelled":
    case "canceled":
      return "canceled";
    default:
      return "running";
  }
}

const CAPABILITY_UNAVAILABLE_SUFFIX =
  ": this capability is unavailable. Check the current definition and enabled source.";
const MCP_UNAUTHORIZED_SUFFIX = ": the MCP call was not authorized.";

const COMMAND_FAILURE_MESSAGES: Readonly<Record<string, string>> = {
  mcp_result_unknown:
    "MCP tool outcome unknown. Check the remote result before sending another command.",
  mcp_summary_unavailable:
    "The MCP tool completed. Its result is in the tool event. The model summary is unavailable.",
  worker_run_commands_unavailable: "Update the Worker and its OMP asset before using this command.",
  worker_tool_policy_overrides_unavailable:
    "Update this Worker to use the tool policies configured for this profile.",
  worker_skill_dirs_unavailable:
    "Update the Worker and its OMP asset before using directory skills.",
  save_result_approval_required_before_prompt:
    "save_result_approval_required_before_prompt: unattended runs cannot prompt for save_result approval.",
  run_command_not_selected: `run_command_not_selected${CAPABILITY_UNAVAILABLE_SUFFIX}`,
  mcp_tool_not_selected: `mcp_tool_not_selected${CAPABILITY_UNAVAILABLE_SUFFIX}`,
  mcp_source_unavailable: `mcp_source_unavailable${CAPABILITY_UNAVAILABLE_SUFFIX}`,
  mcp_source_invalid: `mcp_source_invalid${CAPABILITY_UNAVAILABLE_SUFFIX}`,
  mcp_tool_unavailable: `mcp_tool_unavailable${CAPABILITY_UNAVAILABLE_SUFFIX}`,
  unsupported_transport: "unsupported_transport: custom agents require a managed HTTP MCP source.",
  run_command_invalid: "Invalid command arguments. Check the command's argument hint.",
  mcp_approval_denied: `mcp_approval_denied${MCP_UNAUTHORIZED_SUFFIX}`,
  mcp_policy_denied: `mcp_policy_denied${MCP_UNAUTHORIZED_SUFFIX}`,
  mcp_connection_failed: "mcp_connection_failed",
  mcp_call_failed: "mcp_call_failed",
  mcp_event_unavailable: "mcp_event_unavailable",
};

function commandFailure(event: ApConversationEvent): string {
  if ((event.status !== "failed" && event.status !== "unknown") || !event.text) return "";
  const detail = Object.hasOwn(COMMAND_FAILURE_MESSAGES, event.text)
    ? COMMAND_FAILURE_MESSAGES[event.text]
    : undefined;
  return detail ? ` · ${detail}` : "";
}

function timelineItem(
  event: ApConversationEvent,
  runStatus: string | undefined,
): AgentTimelineItem | undefined {
  switch (event.type) {
    case "user":
      return {
        type: "user_message",
        text: event.text ?? "",
        messageId: event.id,
        clientMessageId: event.id,
      };
    case "assistant":
      return event.text
        ? { type: "assistant_message", text: event.text, messageId: event.id }
        : undefined;
    case "run":
      return {
        type: "notification",
        level: event.status === "failed" || event.status === "unknown" ? "error" : "info",
        message: `AP Run ${event.runId} · ${event.status ?? "accepted"}${event.revision === undefined ? "" : ` · revision ${event.revision}`}${commandFailure(event)}`,
      };
    case "tool": {
      const status = toolStatus(event.status);
      const name = event.toolName ?? "Tool";
      if (status === "running" && runStatus === "unknown")
        return {
          type: "notification",
          level: "info",
          message: `${name} (${event.id}): result unknown`,
        };
      const base = {
        type: "tool_call" as const,
        callId: event.id,
        name,
        detail: {
          type: "unknown" as const,
          input: event.input ?? null,
          output: event.output ?? null,
        },
      };
      if (status === "failed") return { ...base, status, error: event.text ?? "Tool failed" };
      if (status === "running" && isTerminal(runStatus))
        return { ...base, status: "failed", error: "Tool interrupted; result unknown" };
      return { ...base, status, error: null };
    }
    default:
      return undefined;
  }
}

export class ApConversationSession implements AgentSession {
  readonly provider = provider;
  readonly capabilities = capabilities;
  readonly id: string;
  private readonly stop = new AbortController();
  private readonly signal: AbortSignal;
  private readonly listeners = new Set<(event: AgentStreamEvent) => void>();
  private readonly rows = new Map<string, ApConversationEvent>();
  private readonly openTools = new Map<string, Set<string>>();
  private readonly pending = new Map<string, ApConversationEvent>();
  private readonly runs = new Map<string, { status: string; revision?: string | number }>();
  private usage?: AgentUsage;
  private cacheWriteTokens?: number;
  private thinkingLevel?: string;
  private cursor = 0;
  private active: string | undefined;
  private observedActive: string | undefined;
  private lastNonUserRow?: string;
  private opGeneration = 0;
  private applyInFlight?: Promise<void>;
  private passiveWaitController?: AbortController;
  private refreshInFlight?: Promise<void>;
  private refreshController?: AbortController;
  private refreshWaiters = 0;
  private followerCount = 0;
  private followController?: AbortController;
  private followLoop?: Promise<void>;
  private idleSleep?: AbortController;
  readonly controls: AgentOptionControl[];

  constructor(
    private readonly api: ApConversations,
    snapshot: ApConversationSnapshot,
    hostSignal: AbortSignal,
    private readonly logger: Logger,
    private readonly onClose: () => void,
    private readonly definition?: { model: string; thinkingLevel?: string },
  ) {
    this.id = snapshot.conversationId;
    this.signal = AbortSignal.any([hostSignal, this.stop.signal]);
    this.controls = definitionControls(definition?.thinkingLevel);
    this.load(snapshot);
  }

  private load(snapshot: ApConversationSnapshot) {
    this.rows.clear();
    this.openTools.clear();
    this.lastNonUserRow = undefined;
    this.pending.clear();
    this.runs.clear();
    this.usage = undefined;
    this.cacheWriteTokens = undefined;
    this.thinkingLevel = undefined;
    for (const event of snapshot.events) this.apply(event);
    for (const run of snapshot.runs) {
      const recorded = this.rows.get(JSON.stringify([run.runId, "run", run.runId]));
      this.apply({
        type: "run",
        id: run.runId,
        seq: 0,
        ...(recorded?.status === run.status ? { text: recorded.text } : {}),
        ...run,
      });
    }
    this.cursor = snapshot.snapshotCursor;
    this.active = snapshot.activeRunId;
  }

  private materializeAssistant(
    event: ApConversationEvent,
    previous: ApConversationEvent | undefined,
  ): ApConversationEvent | undefined {
    if (event.usage) this.applyUsage(event.usage);
    if (event.textDelta === undefined) {
      // Usage-only snapshots share the assistant identity but must not create empty bubbles.
      return event.usage && !event.text ? undefined : event;
    }
    const text = (previous?.text ?? "") + event.textDelta;
    if (!text) return undefined;
    const { textDelta: _textDelta, ...rest } = event;
    return {
      ...rest,
      text,
      ...(event.usage === undefined && previous?.usage !== undefined
        ? { usage: previous.usage }
        : {}),
    };
  }

  private apply(event: ApConversationEvent): {
    previous?: ApConversationEvent;
    current?: ApConversationEvent;
  } {
    if (event.type === "run") {
      if (event.status)
        this.runs.set(event.runId, {
          ...this.runs.get(event.runId),
          status: event.status,
          ...(event.revision === undefined ? {} : { revision: event.revision }),
        });
      if (isTerminal(event.status)) {
        this.openTools.delete(event.runId);
        if (this.active === event.runId) this.active = undefined;
        for (const [id, permission] of this.pending)
          if (permission.runId === event.runId) this.pending.delete(id);
      } else if (event.status) this.active = event.runId;
    }
    if (event.type === "permission") {
      const id = permissionId(event);
      if (event.status === "pending" || event.status === "requested") this.pending.set(id, event);
      else this.pending.delete(id);
      return {};
    }
    const key = JSON.stringify([event.runId, event.type, event.id]);
    const previous = this.rows.get(key);
    const current = event.type === "assistant" ? this.materializeAssistant(event, previous) : event;
    if (!current) return {};
    if (event.type === "tool") this.trackOpenTool(event);
    if (!previous && event.type !== "user") this.lastNonUserRow = key;
    this.rows.set(key, current);
    return { previous, current };
  }

  private trackOpenTool(event: ApConversationEvent) {
    const { runId, id, status } = event;
    let calls = this.openTools.get(runId);
    if (toolStatus(status) === "running" && !isTerminal(this.runs.get(runId)?.status)) {
      if (!calls) this.openTools.set(runId, (calls = new Set()));
      calls.add(id);
    } else if (calls?.delete(id) && calls.size === 0) {
      this.openTools.delete(runId);
    }
  }

  private applyUsage({
    cacheReadTokens,
    cacheWriteTokens,
    thinkingLevel,
    ...usage
  }: NonNullable<ApConversationEvent["usage"]>) {
    if (thinkingLevel !== undefined) this.thinkingLevel = thinkingLevel;
    if (cacheWriteTokens !== undefined) this.cacheWriteTokens = cacheWriteTokens;
    if (
      cacheReadTokens !== undefined ||
      Object.values(usage).some((value) => value !== undefined)
    ) {
      this.usage = {
        ...usage,
        ...(cacheReadTokens === undefined ? {} : { cachedInputTokens: cacheReadTokens }),
      };
    }
  }

  private emit(event: AgentStreamEvent) {
    if (this.signal.aborted) return;
    for (const listener of this.listeners) listener(event);
  }

  private emitRunState() {
    const previous = this.observedActive;
    if (previous && previous !== this.active) {
      const status = this.runs.get(previous)?.status;
      if (status === "cancelled")
        this.emit({ type: "turn_canceled", provider, turnId: previous, reason: "Interrupted" });
      else if (status === "succeeded")
        this.emit({ type: "turn_completed", provider, turnId: previous });
      else
        this.emit({
          type: "turn_failed",
          provider,
          turnId: previous,
          error: `AP Run ${status ?? "status unavailable"}`,
        });
    }
    if (this.active && this.active !== previous)
      this.emit({ type: "turn_started", provider, turnId: this.active });
    this.observedActive = this.active;
  }

  private metrics() {
    const metrics = [];
    if (this.thinkingLevel !== undefined)
      metrics.push({ label: "Thinking effort", value: this.thinkingLevel });
    if (this.cacheWriteTokens !== undefined)
      metrics.push({ label: "Cache write tokens", value: String(this.cacheWriteTokens) });
    return metrics;
  }

  subscribe(callback: (event: AgentStreamEvent) => void) {
    this.listeners.add(callback);
    this.emitRunState();
    if (this.usage) callback({ type: "usage_updated", provider, usage: this.usage });
    const metrics = this.metrics();
    if (metrics.length) callback({ type: "session_metrics_updated", provider, metrics });
    return () => {
      this.listeners.delete(callback);
    };
  }

  private *timelineRows() {
    for (const event of this.rows.values()) {
      const item = timelineItem(event, this.runs.get(event.runId)?.status);
      if (item) yield { item, turnId: event.runId };
    }
  }

  async *streamHistory(): AsyncGenerator<AgentStreamEvent> {
    for (const row of this.timelineRows()) yield { type: "timeline", provider, ...row };
  }

  private async update(signal: AbortSignal, gen: number, waitMs?: number): Promise<boolean> {
    // Wait for any already-started commit to finish so this.cursor is up to date.
    if (this.applyInFlight) {
      await this.applyInFlight;
      signal.throwIfAborted();
      if (gen !== this.opGeneration) return false;
    }

    const requestCursor = this.cursor;
    let fetched:
      | { kind: "page"; page: { cursor: number; events: ApConversationEvent[] } }
      | { kind: "snapshot"; snapshot: ApConversationSnapshot };
    try {
      const page = await this.api.events(this.id, requestCursor, signal, undefined, waitMs);
      signal.throwIfAborted();
      if (gen !== this.opGeneration) return false;
      if (page.events.length === 0) return false;
      fetched = { kind: "page", page };
    } catch (error) {
      signal.throwIfAborted();
      if (gen !== this.opGeneration) return false;
      if (!(error instanceof ApConversationError) || error.status !== 409) throw error;
      const snapshot = await this.api.snapshot(this.id, signal);
      signal.throwIfAborted();
      if (gen !== this.opGeneration) return false;
      fetched = { kind: "snapshot", snapshot };
    }

    const prev = this.applyInFlight ?? Promise.resolve();
    const run = prev.then(() => this.commitUpdate(signal, gen, requestCursor, fetched));
    const tail = run.then(
      () => undefined,
      () => undefined,
    );
    this.applyInFlight = tail;
    void tail.finally(() => {
      if (this.applyInFlight === tail) this.applyInFlight = undefined;
    });
    return run;
  }

  private async commitUpdate(
    signal: AbortSignal,
    gen: number,
    requestCursor: number,
    fetched:
      | { kind: "page"; page: { cursor: number; events: ApConversationEvent[] } }
      | { kind: "snapshot"; snapshot: ApConversationSnapshot },
  ): Promise<boolean> {
    signal.throwIfAborted();
    if (gen !== this.opGeneration) return false;
    if (
      fetched.kind === "page" &&
      (requestCursor !== this.cursor || fetched.page.cursor < this.cursor)
    ) {
      return false;
    }

    const permissions = new Map(this.pending);
    const usage = this.usage;
    const cacheWriteTokens = this.cacheWriteTokens;
    const thinkingLevel = this.thinkingLevel;
    let events: ApConversationEvent[];
    let replaced = false;
    if (fetched.kind === "page") {
      this.applyPage(fetched.page);
      events = fetched.page.events;
    } else {
      this.load(fetched.snapshot);
      events = fetched.snapshot.events;
      replaced = true;
      this.emit({ type: "provider_history_replaced", provider, rows: [...this.timelineRows()] });
    }
    this.emitPermissionRemovals(permissions, events, replaced);
    this.emitRunState();
    if (this.usage && !isDeepStrictEqual(usage, this.usage))
      this.emit({ type: "usage_updated", provider, usage: this.usage });
    if (thinkingLevel !== this.thinkingLevel) {
      const runtimeInfo = await this.getRuntimeInfo();
      if (this.signal.aborted) return false;
      this.emit({ type: "model_changed", provider, runtimeInfo });
    }
    if (thinkingLevel !== this.thinkingLevel || cacheWriteTokens !== this.cacheWriteTokens)
      this.emit({ type: "session_metrics_updated", provider, metrics: this.metrics() });
    this.emitPermissionRequests(permissions);
    return true;
  }

  private emitPermissionRequests(permissions: ReadonlyMap<string, ApConversationEvent>) {
    for (const event of this.pending.values()) {
      if (!permissions.has(permissionId(event)))
        this.emit({
          type: "permission_requested",
          provider,
          turnId: event.runId,
          request: this.permissionRequest(event),
        });
    }
  }

  private emitPermissionRemovals(
    permissions: ReadonlyMap<string, ApConversationEvent>,
    events: ApConversationEvent[],
    replaced: boolean,
  ) {
    const resolved = new Set<string>();
    for (const event of events) {
      const resolution = permissionResolution(event);
      if (!resolution) continue;
      const id = permissionId(event);
      if (resolved.has(id) || this.pending.has(id) || (replaced && !permissions.has(id))) continue;
      resolved.add(id);
      this.emit({
        type: "permission_resolved",
        provider,
        turnId: event.runId,
        requestId: id,
        resolution,
      });
    }
    for (const [id, prior] of permissions) {
      if (this.pending.has(id) || resolved.has(id)) continue;
      this.emit({
        type: "provider_permission_withdrawn",
        provider,
        turnId: prior.runId,
        requestId: id,
      });
    }
  }

  private applyPage(page: { cursor: number; events: ApConversationEvent[] }) {
    let replace = false;
    const added: AgentStreamEvent[] = [];
    for (const event of page.events) {
      if (event.type === "run" && isTerminal(event.status) && this.openTools.has(event.runId))
        replace = true;
      const { previous, current } = this.apply(event);
      if (!current) continue;
      const runStatus = this.runs.get(current.runId)?.status;
      const item = timelineItem(current, runStatus);
      if (!item) {
        if (previous && timelineItem(previous, runStatus)) replace = true;
        continue;
      }
      if (!previous) {
        added.push({ type: "timeline", provider, turnId: current.runId, item });
        continue;
      }
      if (isDeepStrictEqual(timelineItem(previous, runStatus), item)) continue;
      if (
        item.type === "assistant_message" &&
        previous.text !== undefined &&
        item.text.startsWith(previous.text) &&
        this.lastNonUserRow === JSON.stringify([current.runId, current.type, current.id])
      ) {
        added.push({
          type: "timeline",
          provider,
          turnId: current.runId,
          item: { ...item, text: item.text.slice(previous.text.length) },
        });
      } else {
        replace = true;
      }
    }
    this.cursor = page.cursor;
    if (replace)
      this.emit({ type: "provider_history_replaced", provider, rows: [...this.timelineRows()] });
    else for (const event of added) this.emit(event);
  }

  private wakeIdleSleep() {
    this.idleSleep?.abort();
  }

  private preemptPassive() {
    const controller = this.passiveWaitController;
    if (!controller) return;
    this.passiveWaitController = undefined;
    controller.abort(PASSIVE_PREEMPTED);
  }

  async refresh(owner?: AbortSignal) {
    owner?.throwIfAborted();
    this.signal.throwIfAborted();
    this.preemptPassive();
    this.refreshWaiters++;
    let released = false;
    const release = () => {
      if (released) return;
      released = true;
      this.refreshWaiters--;
      if (this.refreshWaiters === 0 && this.refreshController) {
        const controller = this.refreshController;
        this.refreshController = undefined;
        this.refreshInFlight = undefined;
        controller.abort();
      }
    };
    if (!this.refreshInFlight) {
      const controller = new AbortController();
      this.refreshController = controller;
      const refreshSignal = AbortSignal.any([this.signal, controller.signal]);
      const gen = ++this.opGeneration;
      const refresh = (async () => {
        do {
          if (!(await this.update(refreshSignal, gen))) break;
          refreshSignal.throwIfAborted();
        } while (this.refreshWaiters > 0);
        if (this.active) this.wakeIdleSleep();
      })().finally(() => {
        if (this.refreshController === controller) this.refreshController = undefined;
        if (this.refreshInFlight === refresh) this.refreshInFlight = undefined;
      });
      void refresh.catch(() => {});
      this.refreshInFlight = refresh;
    }
    try {
      return await awaitWithSignal(this.refreshInFlight, owner, release);
    } finally {
      release();
    }
  }

  private ensureFollowLoop() {
    if (this.followLoop || this.followerCount === 0 || this.signal.aborted) return;
    const controller = new AbortController();
    this.followController = controller;
    const loop = this.runFollowLoop(controller.signal).finally(() => {
      if (this.followController === controller) this.followController = undefined;
      if (this.followLoop === loop) this.followLoop = undefined;
      if (this.followerCount > 0 && !this.signal.aborted) this.ensureFollowLoop();
    });
    this.followLoop = loop;
  }

  private async sleepWithSignal(ms: number, signal: AbortSignal, wakeable = false) {
    const idle = wakeable ? new AbortController() : undefined;
    this.idleSleep = idle;
    try {
      await delay(ms, undefined, {
        signal: idle ? AbortSignal.any([signal, idle.signal]) : signal,
        ref: false,
      });
    } catch {
      // Loop stopped or idle sleep woken by an active run.
    } finally {
      if (this.idleSleep === idle) this.idleSleep = undefined;
    }
  }

  private async waitAfterPassivePoll(
    consecutiveFailures: number,
    useLongPoll: boolean,
    startedAt: number,
    signal: AbortSignal,
  ) {
    if (consecutiveFailures > 0) {
      await this.sleepWithSignal(errorBackoffMs(consecutiveFailures), signal);
      return;
    }
    if (!this.active) {
      await this.sleepWithSignal(IDLE_POLL_MS, signal, true);
      return;
    }
    if (!useLongPoll) {
      await this.sleepWithSignal(ACTIVE_POLL_MS, signal);
      return;
    }
    const elapsed = Math.max(0, Date.now() - startedAt);
    if (elapsed < ACTIVE_POLL_MS) {
      await this.sleepWithSignal(ACTIVE_POLL_MS - elapsed, signal);
    }
  }

  private async runFollowLoop(loopSignal: AbortSignal) {
    const signal = AbortSignal.any([loopSignal, this.signal]);
    let consecutiveFailures = 0;
    while (!signal.aborted) {
      if (this.refreshInFlight) {
        let refreshSucceeded = false;
        try {
          await awaitWithSignal(this.refreshInFlight, signal);
          refreshSucceeded = true;
          consecutiveFailures = 0;
        } catch {
          if (signal.aborted) break;
        }
        if (signal.aborted) break;
        if (refreshSucceeded && !this.active) {
          await this.sleepWithSignal(IDLE_POLL_MS, signal, true);
        }
        continue;
      }

      const useLongPoll = Boolean(this.active) && consecutiveFailures === 0;
      const waitMs = useLongPoll ? ACTIVE_LONG_POLL_WAIT_MS : undefined;
      const passiveController = new AbortController();
      this.passiveWaitController = passiveController;
      const passiveSignal = AbortSignal.any([signal, passiveController.signal]);
      const gen = ++this.opGeneration;
      const startedAt = Date.now();
      let gotEvents = false;
      const wasPreempted = () =>
        passiveController.signal.aborted && passiveController.signal.reason === PASSIVE_PREEMPTED;

      const pending = this.update(passiveSignal, gen, waitMs);
      void pending.catch(() => {});
      try {
        gotEvents = await awaitWithSignal(pending, passiveSignal);
        consecutiveFailures = 0;
      } catch (error) {
        if (signal.aborted) break;
        if (wasPreempted()) continue;
        consecutiveFailures++;
        if (consecutiveFailures === 1) {
          this.logger.warn(
            { err: error, conversationId: this.id },
            "AP conversation observation interrupted",
          );
        }
      } finally {
        if (this.passiveWaitController === passiveController) {
          this.passiveWaitController = undefined;
        }
      }
      if (signal.aborted) break;
      if (wasPreempted() || gotEvents) continue;

      await this.waitAfterPassivePoll(consecutiveFailures, useLongPoll, startedAt, signal);
    }
  }

  async follow(owner: AbortSignal) {
    if (owner.aborted || this.signal.aborted) return;
    let detached = false;
    let loopToDrain: Promise<void> | undefined;
    let resolve!: () => void;
    const promise = new Promise<void>((r) => {
      resolve = r;
    });
    const onStop = () => {
      if (detached) return;
      detached = true;
      owner.removeEventListener("abort", onStop);
      this.signal.removeEventListener("abort", onStop);
      this.followerCount--;
      if (this.followerCount === 0) {
        this.followController?.abort();
        this.followController = undefined;
        loopToDrain = this.followLoop;
      }
      resolve();
    };
    this.followerCount++;
    owner.addEventListener("abort", onStop, { once: true });
    this.signal.addEventListener("abort", onStop, { once: true });
    this.ensureFollowLoop();
    if (detached && this.followerCount === 0) loopToDrain ??= this.followLoop;
    await promise;
    if (loopToDrain) await loopToDrain;
  }

  async getRuntimeInfo() {
    const latest = [...this.runs].at(-1);
    return {
      provider,
      sessionId: this.id,
      model: this.definition?.model,
      thinkingOptionId: this.thinkingLevel,
      extra: latest
        ? { runId: latest[0], revision: latest[1].revision, runStatus: latest[1].status }
        : undefined,
    };
  }
  async getAvailableModes() {
    return [];
  }
  async getCurrentMode() {
    return null;
  }
  async setMode() {
    throw new Error("AP definitions own agent configuration");
  }
  async setModel() {
    throw new Error("AP definitions own agent configuration");
  }
  async setThinkingOption() {
    throw new Error("AP definitions own agent configuration");
  }
  private permissionRequest(event: ApConversationEvent): AgentPermissionRequest {
    return {
      id: permissionId(event),
      provider,
      kind: "tool",
      name: event.toolName ?? "Tool",
      detail: { type: "unknown", input: event.input ?? null, output: event.output ?? null },
    };
  }
  getPendingPermissions() {
    return [...this.pending.values()].map((event) => this.permissionRequest(event));
  }
  async respondToPermission(id: string, response: AgentPermissionResponse) {
    let runId: unknown;
    let callId: unknown;
    try {
      [runId, callId] = JSON.parse(id);
    } catch {
      throw new Error("Invalid AP permission identity");
    }
    if (typeof runId !== "string" || typeof callId !== "string")
      throw new Error("Invalid AP permission identity");
    const messageId = createHash("sha256").update(id).digest("hex");
    await this.api.permission(
      this.id,
      runId,
      callId,
      { messageId, decision: response.behavior },
      this.signal,
    );
  }
  describePersistence() {
    return { provider, sessionId: this.id };
  }
  async startTurn(): Promise<{ turnId: string }> {
    throw new Error("AP turns require a conversation message receipt");
  }
  async run(): Promise<never> {
    throw new Error("AP turns require a conversation message receipt");
  }
  async interrupt() {
    throw new Error("AP Run cancellation requires an admitted Host request");
  }
  async close() {
    this.opGeneration++;
    this.stop.abort();
    this.followController?.abort();
    this.passiveWaitController?.abort();
    this.refreshController?.abort();
    this.idleSleep?.abort();
    this.onClose();
    await Promise.all([
      this.followLoop?.catch(() => {}),
      this.refreshInFlight?.catch(() => {}),
      this.applyInFlight,
    ]);
  }
}
