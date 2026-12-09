import { hasWorkerDocument } from "../worker-text-input.js";
import {
  AgentTurnBusyError,
  AgentTurnChangedError,
  type PromptDispatchDisposition,
  type PromptDispatchResult,
} from "../agent-prompt.js";
import { randomUUID } from "node:crypto";
import type { UploadedImage } from "@getpaseo/protocol/agent-types";
import type { AgentPromptInput, AgentPromptContentBlock } from "../agent-sdk-types.js";
import { envelopeMessage, prepareAgentMessage, type AgentPromptSource } from "./envelope.js";
import { describeAgentMessage, type AgentMessageBehavior } from "./guidance.js";
import { workerAdmission, type WorkerAuthority } from "../../paseo-admission.js";

/** A message's quiet window closes this long after the latest arrival. */
const QUIET_MS = 2000;
/** Steady arrivals cannot keep a quiet window open longer than this. */
const MAX_COLLECTING_MS = 10_000;

interface Message {
  recipientId: string;
  messageId?: string;
  source?: AgentPromptSource;
  prompt: AgentPromptInput;
  uploadedImages?: readonly UploadedImage[];
  sessionMode?: string;
  unarchive?: boolean;
  clearPendingPermissions?: boolean;
  /** Absent: queue. */
  activeTurnBehavior?: AgentMessageBehavior;
  beforeDispatch?: () => void;
  onDispatch?: (disposition: PromptDispatchDisposition) => void;
  /** Worker-only hooks. Retention takes ownership before this dispatch promise is released. */
  retainOnStop?: () => void;
  validateDispatch?: () => void;
  onAttempt?: () => void;
}

export const workerMessageHeld = new Error("Worker message held by Stop");
interface Receipt {
  status: "queued";
  messageId: string;
  activeTurnBehavior: AgentMessageBehavior;
  /** What happens to the message, and how the sender can change it. */
  guidance: string;
  dispatched: Promise<PromptDispatchDisposition>;
}
interface Admitted extends Message {
  workerAuthority?: WorkerAuthority;
  /** claimed: a dispatch has it. It leaves the queue when the provider admits the prompt. */
  state: "queued" | "claimed" | "withdrawn" | "rejected";
  /** A steer or interrupt that was not released yet. After a Stop it waits like any other message. */
  urgency: "steer" | "interrupt" | null;
  /** A Stop found it in the queue. It waits for a prompt admitted after that Stop. */
  held: boolean;
  outOfBandDeclined: boolean;
  receipt: Receipt;
  resolve(disposition: PromptDispatchDisposition): void;
  reject(error: unknown): void;
}
/**
 * A recipient's queue. A dispatch in flight for the recipient is its entry in `releasing`:
 * collecting → waiting → releasing, and Stop moves the queue to held.
 */
interface Inbox {
  /**
   * Admission order. A message stays, in its place, until the provider admits the prompt that
   * carries it, so a Stop or a later prompt always finds it here.
   */
  messages: Admitted[];
  /** Keep Stop observable until a split direct send has crossed its last admission boundary. */
  splitDirectInFlight?: boolean;
  phase:
    | "collecting" // The quiet window is open.
    | "waiting" // The window closed; released as soon as the recipient is idle.
    | "held"; // A Stop held it; released with the recipient's next prompt.
  /** The quiet window while collecting, the busy retry while waiting. */
  cancelTimer(): void;
  cancelCap(): void;
  /** A polling queue step is already in line behind the recipient's current operation. */
  advancing: boolean;
  /** Stops seen. A queue step reserved before a Stop is void, whatever is admitted afterwards. */
  stops: number;
}
interface DispatchRequest {
  recipientId: string;
  messageIds: readonly string[];
  prompt: AgentPromptInput;
  uploadedImages: readonly UploadedImage[];
  activeTurnBehavior: "steer" | "interrupt";
  idleOnly: boolean;
  /**
   * Claim this exact prompt at provider admission. A withdrawn message or a Stop that reached
   * the recipient first invalidates it.
   */
  admit(): boolean;
  validate?(): void;
  sessionMode?: string;
  clearPendingPermissions: boolean;
  unarchive: boolean;
}
/** A prompt that does not wait its turn: a person's, or the daemon's own. */
interface DirectPrompt {
  recipientId: string;
  prompt: AgentPromptInput;
  uploadedImages?: readonly UploadedImage[];
  source?: AgentPromptSource;
  messageId?: string;
  activeTurnBehavior?: DispatchRequest["activeTurnBehavior"];
  sessionMode?: string;
  unarchive?: boolean;
}
/** The provider prompt a direct prompt became. Unchanged when nothing was queued. */
interface JoinedPrompt {
  prompt: AgentPromptInput;
  uploadedImages: readonly UploadedImage[];
  messageId?: string;
  sessionMode?: string;
  unarchive: boolean;
  admit?: () => boolean;
}
type BatchDispatchResult = PromptDispatchDisposition | { finished: Promise<void> };

interface Dependencies {
  separateImagePrompts?: boolean;
  /** Includes admitted starts and provider turns, including compaction. */
  isRunning?: (recipientId: string) => boolean;
  /** The recipient's provider can take a message into a running turn. */
  canSteer?: (recipientId: string) => boolean;
  hasPendingPermission?: (recipientId: string) => boolean;
  /** Notify when recipient state changes; admission still checks whether it is idle. */
  subscribe?: (listener: (recipientId: string) => void) => () => void;
  /** Notify before a recipient's turn is stopped with no prompt replacing it. */
  onStop?: (listener: (recipientId: string) => void) => () => void;
  tryRunOutOfBand?(request: DispatchRequest, onAccepted: () => void): Promise<boolean>;
  /** Hand a batch to the recipient. Resolves once the provider admitted it. */
  dispatch(request: DispatchRequest): Promise<BatchDispatchResult>;
  /** Bound the wait for the provider to admit a direct prompt. Unbounded when absent. */
  awaitStart?(recipientId: string, started: Promise<void>): Promise<void>;
  onError(error: unknown, request: DispatchRequest): void;
  /** Return a cancellation function. Production uses the daemon's event loop. */
  schedule?: (delayMs: number, callback: () => void) => () => void;
}
export interface AgentMessageDelivery {
  /**
   * Admit a message. A queued one waits for the running turn to end; a steer or an interrupt
   * releases at once, with everything queued before it.
   */
  enqueue(message: Message): Receipt;
  /**
   * Send a prompt that does not wait its turn. Earlier messages go ahead of it, sharing its
   * provider prompt when possible. Its place is decided by this call, whenever the recipient
   * gets to it. A command travels alone.
   */
  sendDirect<Result extends PromptDispatchResult>(
    direct: DirectPrompt,
    send: (joined: JoinedPrompt) => Promise<Result>,
  ): Promise<Result>;
  /** Remove matching messages that the queue still owns before dispatcher handoff. */
  withdrawPending(recipientId: string, matches: (source: AgentPromptSource) => boolean): number;
  /** Messages and dispatches that will proceed without a new prompt. Held messages do not count. */
  hasPending(recipientId: string): boolean;
  /** Stop admission, flush pending messages, and await provider dispatch acknowledgments. */
  close(discardReason?: Error): Promise<void>;
  /** Completion waits include admitted messages, but return at permission checkpoints and holds. */
  waitForDispatch(recipientId: string, signal: AbortSignal): Promise<void>;
}

export interface WorkerAgentMessageDelivery extends AgentMessageDelivery {
  enqueue(message: Message, held?: boolean): Receipt;
  detachHeld(recipientId: string): void;
  releaseHeld(recipientId: string): void;
}

const isQueued = (message: Admitted): boolean => message.state === "queued";
const isWithdrawn = (message: Admitted): boolean => message.state === "withdrawn";
const isUrgent = (message: Admitted): boolean => isQueued(message) && message.urgency !== null;
const isOfferable = (message: Admitted): boolean =>
  isQueued(message) &&
  !message.outOfBandDeclined &&
  message.sessionMode === undefined &&
  !(message.held && message.retainOnStop);

function shouldSplitDirect(
  queued: Admitted[],
  direct: DirectPrompt,
  authority: WorkerAuthority | undefined,
  workerHeld: boolean,
  separateImages: boolean | undefined,
): boolean {
  if (!queued.length) return false;
  if (workerHeld && (isCommand(direct.prompt) || queued.some((message) => message.sessionMode))) {
    return true;
  }
  if (
    separateImages &&
    (requiresSeparateWorkerTurn(direct.prompt) ||
      queued.some((m) => requiresSeparateWorkerTurn(m.prompt)))
  ) {
    return true;
  }
  return queued.some((message) => message.workerAuthority !== authority);
}

function markClaimed(message: Admitted): void {
  message.state = "claimed";
  message.onAttempt?.();
}

/**
 * Providers read a command from the raw start of the prompt: a slash and a name with no
 * second slash in it. A path such as `/tmp/build.log` is plain text.
 */
function isCommand(prompt: AgentPromptInput): boolean {
  const first = typeof prompt === "string" ? prompt : prompt[0];
  if (typeof first !== "string" && first?.type !== "text") return false;
  const text = typeof first === "string" ? first : first.text;
  return /^\/[^\s/]+(\s|$)/.test(text.trim());
}

function combine(prompts: AgentPromptInput[]): AgentPromptInput {
  return prompts.every((entry) => typeof entry === "string")
    ? prompts.join("\n\n")
    : prompts.flatMap((entry): AgentPromptContentBlock[] =>
        typeof entry === "string" ? [{ type: "text", text: entry }] : entry,
      );
}

function envelopeEntry(message: Admitted): AgentPromptInput {
  return envelopeMessage(message.prompt, message.source ?? null, message.receipt.messageId).prompt;
}

function formatBatch(messages: Admitted[]): AgentPromptInput {
  if (messages.length === 1) {
    const [message] = messages;
    return prepareAgentMessage(message!.prompt, message!.source, message!.receipt.messageId).prompt;
  }
  return combine(messages.map(envelopeEntry));
}

function requiresSeparateWorkerTurn(prompt: AgentPromptInput): boolean {
  return (
    hasWorkerDocument(prompt) ||
    (Array.isArray(prompt) && prompt.some((block) => block.type === "image"))
  );
}

function isIsolated(message: Admitted, separateImagePrompts: boolean): boolean {
  return (
    (!message.source && isCommand(message.prompt)) ||
    (separateImagePrompts && requiresSeparateWorkerTurn(message.prompt))
  );
}

/** Commands, isolated image prompts, and conflicting session modes form separate groups. */
function modeGroups(messages: Admitted[], separateImagePrompts = false): Admitted[][] {
  const groups: Admitted[][] = [];
  let group: Admitted[] = [];
  let mode: string | undefined;
  for (const message of messages) {
    if (isIsolated(message, separateImagePrompts)) {
      if (group.length) {
        groups.push(group);
        group = [];
        mode = undefined;
      }
      groups.push([message]);
      continue;
    }
    if (
      (group.length > 0 && group[0]?.workerAuthority !== message.workerAuthority) ||
      (mode && message.sessionMode && mode !== message.sessionMode)
    ) {
      groups.push(group);
      group = [];
      mode = undefined;
    }
    group.push(message);
    mode ??= message.sessionMode;
  }
  if (group.length) groups.push(group);
  return groups;
}

/** Only a compatible trailing group can share the direct prompt without changing order. */
function takeDirectRiders(
  groups: Admitted[][],
  direct: DirectPrompt,
  authority: WorkerAuthority | undefined,
): Admitted[] {
  const last = groups.at(-1)!;
  const mode = last.find((message) => message.sessionMode)?.sessionMode;
  if (
    last[0]?.workerAuthority !== authority ||
    requiresSeparateWorkerTurn(direct.prompt) ||
    isIsolated(last[0]!, true) ||
    (direct.sessionMode && mode && direct.sessionMode !== mode)
  ) {
    return [];
  }
  return groups.pop()!;
}

/**
 * Owns the order in which prompts reach a recipient. Delivery order equals admission order:
 * only a prefix of the queue is ever dispatched, except a command a provider runs out of band.
 *
 * Every prompt for a recipient takes its place when it is admitted, and one operation at a
 * time acts on the queue. A message stays in the queue until the provider admits the prompt
 * that carries it, so agent messages, a person's prompts, and Stop all decide over the same list.
 */
export function createAgentMessageDelivery(dependencies: Dependencies): WorkerAgentMessageDelivery {
  const schedule =
    dependencies.schedule ??
    ((delayMs, callback) => {
      const timer = setTimeout(callback, delayMs);
      return () => clearTimeout(timer);
    });
  const inboxes = new Map<string, Inbox>();
  const releasing = new Map<string, Promise<void>>();
  let closed = false;
  let closing: Promise<void> | undefined;

  const isRunning = (recipientId: string): boolean =>
    Boolean(dependencies.isRunning?.(recipientId));
  const isHeld = (recipientId: string): boolean => inboxes.get(recipientId)?.phase === "held";

  /** Tells whether a Stop has reached the recipient since this call. */
  function watchForStop(inbox: Inbox): () => boolean {
    const seen = inbox.stops;
    return () => inbox.stops !== seen;
  }

  function requestFor(
    recipientId: string,
    messages: Admitted[],
    idleOnly: boolean,
    stopped: () => boolean,
  ): DispatchRequest {
    return {
      recipientId,
      idleOnly,
      ...(messages[0]?.retainOnStop && {
        validate: () => {
          for (const message of messages) message.validateDispatch?.();
        },
      }),
      admit() {
        if (messages[0]?.workerAuthority?.allowsWork === false) return false;
        if (messages.some(isWithdrawn) || stopped()) return false;
        for (const message of messages) message.validateDispatch?.();
        for (const message of messages) markClaimed(message);
        return true;
      },
      messageIds: messages.map((message) => message.receipt.messageId),
      prompt: formatBatch(messages),
      uploadedImages: messages.flatMap((message) => message.uploadedImages ?? []),
      // A batch that waited for the turn to end is dispatched idle-only, so it never steers.
      activeTurnBehavior: messages.some((message) => message.urgency === "interrupt")
        ? "interrupt"
        : "steer",
      // An interrupt may follow a message that asked for another mode; the latest choice wins.
      sessionMode: messages.findLast((message) => message.sessionMode)?.sessionMode,
      clearPendingPermissions: messages.some((message) => message.clearPendingPermissions),
      unarchive: messages.some((message) => message.unarchive !== false),
    };
  }

  function retire(recipientId: string, inbox: Inbox): void {
    inbox.cancelTimer();
    inbox.cancelCap();
    if (inboxes.get(recipientId) === inbox) inboxes.delete(recipientId);
  }

  /** The message reached its end: delivered, failed, or withdrawn. */
  function settle(message: Admitted, state: "claimed" | "rejected" | "withdrawn"): void {
    message.state = state;
    const inbox = inboxes.get(message.recipientId);
    const index = inbox?.messages.indexOf(message) ?? -1;
    if (!inbox || index < 0) return;
    inbox.messages.splice(index, 1);
    if (!inbox.messages.length && !inbox.splitDirectInFlight) retire(message.recipientId, inbox);
  }

  function claim(
    message: Admitted,
    disposition: PromptDispatchDisposition,
    request: DispatchRequest,
  ): void {
    settle(message, "claimed");
    try {
      message.onDispatch?.(disposition);
    } catch (error) {
      dependencies.onError(error, request);
    }
    message.resolve(disposition);
  }

  /** A dispatch that did not happen leaves its messages queued, each still in its place. */
  function handBack(messages: Admitted[]): void {
    for (const message of messages) if (message.state === "claimed") message.state = "queued";
  }

  function fail(message: Admitted, error: unknown): void {
    settle(message, "rejected");
    message.reject(
      error === workerMessageHeld ? new Error("agent_request_outcome_unknown") : error,
    );
  }

  function handBackOrFail(messages: Admitted[], error: unknown): void {
    for (const message of messages) {
      if (message.state !== "claimed") continue;
      if (message.retainOnStop) fail(message, error);
      else message.state = "queued";
    }
  }

  function retainBeforeDispatch(messages: Admitted[], error: unknown): void {
    for (const message of messages) {
      if (isQueued(message) && message.retainOnStop) retain(message);
      else fail(message, error);
    }
  }

  /** One operation per recipient at a time, whether the queue or a person started it. */
  function run(recipientId: string, operation: () => Promise<void>): void {
    const previous = releasing.get(recipientId) ?? Promise.resolve();
    const tracked = previous
      .then(operation)
      .catch(() => undefined)
      .then(() => rest(recipientId));
    releasing.set(recipientId, tracked);
    void tracked.then(() => {
      if (releasing.get(recipientId) === tracked) releasing.delete(recipientId);
      return undefined;
    });
  }

  /** After an operation, a waiting queue keeps polling for the turn to end. */
  function rest(recipientId: string): void {
    const inbox = inboxes.get(recipientId);
    if (!inbox || inbox.advancing || inbox.phase !== "waiting") return;
    inbox.cancelTimer();
    inbox.cancelTimer = schedule(QUIET_MS, () => attempt(recipientId));
  }

  async function dispatchBatch(
    request: DispatchRequest,
    messages: Admitted[],
  ): Promise<BatchDispatchResult> {
    const authority = messages[0]?.workerAuthority;
    authority?.assertAllowed();
    for (const message of messages) message.beforeDispatch?.();
    if (authority) return workerAdmission.run(authority, () => dependencies.dispatch(request));

    try {
      return await dependencies.dispatch(request);
    } catch (error) {
      if (!(error instanceof AgentTurnBusyError) || !closed || messages.some(isWithdrawn)) {
        throw error;
      }
      // Standalone shutdown drains admitted messages before closing the recipients.
      return dependencies.dispatch({ ...request, idleOnly: false });
    }
  }

  /** Dispatch one batch. A batch that finds the recipient stopped, or busy when idle-only, stays queued. */
  async function deliver(
    recipientId: string,
    batch: Admitted[],
    idleOnly: boolean,
    stopped: () => boolean,
    releaseBehavior?: DispatchRequest["activeTurnBehavior"],
  ): Promise<BatchDispatchResult | void> {
    while (!stopped()) {
      const messages = batch.filter(isQueued);
      if (!messages.length) return;
      const request = requestFor(recipientId, messages, idleOnly && !closed, stopped);
      if (releaseBehavior) request.activeTurnBehavior = releaseBehavior;
      try {
        const result = await dispatchBatch(request, messages);
        const disposition = typeof result === "string" ? result : "turn_started";
        for (const message of messages) claim(message, disposition, request);
        return result;
      } catch (error) {
        if (stopped()) {
          handBackOrFail(messages, error);
          return;
        }
        // A withdrawal invalidated this exact prompt; the rest goes again without it.
        if (messages.some(isWithdrawn)) {
          handBack(messages);
          continue;
        }
        // The turn a steer targeted ended first. The batch goes again, into the next turn or as
        // a new one, so the messages it carries are not lost.
        if (error instanceof AgentTurnChangedError) {
          handBack(messages);
          continue;
        }
        if (error instanceof AgentTurnBusyError && request.idleOnly) {
          handBack(messages);
          return;
        }
        if (error === workerMessageHeld) {
          retainBeforeDispatch(messages, error);
          throw error;
        }
        for (const message of messages) fail(message, error);
        dependencies.onError(error, request);
        throw error;
      }
    }
  }

  async function deliverEarlierGroups(
    direct: DirectPrompt,
    groups: Admitted[][],
    stopped: () => boolean,
  ): Promise<void> {
    // Preserve the direct sender's choice of steering or replacing the running turn.
    const behavior = direct.activeTurnBehavior ?? "interrupt";
    for (const group of groups) {
      const result = await deliver(direct.recipientId, group, false, stopped, behavior);
      // An interrupt releases the first group. Its successors must not replace that new turn.
      if (behavior === "interrupt" && typeof result === "object") await result.finished;
    }
    if (stopped()) throw new DOMException("Direct prompt canceled by Stop", "AbortError");
  }

  /** A provider may run a command beside the turn. Each message is offered once, alone. */
  async function offerOutOfBand(
    recipientId: string,
    candidates: Admitted[],
    stopped: () => boolean,
    stillDue: () => boolean = () => true,
  ): Promise<void> {
    const tryRunOutOfBand = dependencies.tryRunOutOfBand;
    if (!tryRunOutOfBand) return;
    for (const message of candidates) {
      if (closed || stopped() || !stillDue()) return;
      if (!isOfferable(message)) continue;
      const request = requestFor(recipientId, [message], true, stopped);
      try {
        const offer = () =>
          tryRunOutOfBand(request, () => {
            if (!request.admit()) throw new Error("Queued agent message was withdrawn");
            message.beforeDispatch?.();
          });
        const authority = message.workerAuthority;
        authority?.assertAllowed();
        const accepted = await (authority ? workerAdmission.run(authority, offer) : offer());
        if (accepted) claim(message, "out_of_band", request);
        else message.outOfBandDeclined = true;
      } catch (error) {
        if (message.retainOnStop && message.state === "claimed") {
          fail(message, error);
          dependencies.onError(error, request);
          continue;
        }
        if (!isQueued(message) || stopped()) continue;
        fail(message, error);
        dependencies.onError(error, request);
      }
    }
  }

  /**
   * Move the queue forward: a steer or an interrupt takes it now, a closed window once the turn
   * has ended.
   * `ahead` is what was admitted before this step got in line; it leaves later messages alone.
   */
  async function advance(
    recipientId: string,
    inbox: Inbox,
    ahead: Admitted[],
    stopped: () => boolean,
  ): Promise<void> {
    const urgent = ahead.filter(isUrgent);
    if (urgent.length) {
      // A command the provider runs beside the turn replaces nothing, so it takes nothing along.
      await offerOutOfBand(recipientId, urgent, stopped);
      const last = ahead.findLastIndex(isUrgent);
      if (last >= 0) {
        // A steer or an interrupt does not jump the queue: everything admitted before it goes first.
        const prefix = ahead.slice(0, last + 1);
        const batch = dependencies.separateImagePrompts
          ? (modeGroups(prefix.filter(isQueued), true)[0] ?? [])
          : prefix;
        await deliver(recipientId, batch, false, stopped);
        return;
      }
    }
    if (inbox.phase !== "waiting") return;
    const running = (): boolean => inbox.phase === "waiting" && isRunning(recipientId);
    if (running()) await offerOutOfBand(recipientId, ahead, stopped, running);
    // Later mode groups stay queued for the turn ends that follow.
    if (inbox.phase === "waiting" && !isRunning(recipientId))
      await deliver(
        recipientId,
        modeGroups(ahead.filter(isQueued), dependencies.separateImagePrompts)[0] ?? [],
        true,
        stopped,
      );
  }

  /**
   * Line up a queue step behind the recipient's current operation, for what is queued now.
   * A Stop voids the steps reserved before it: what they covered waits for the next prompt.
   */
  function lineUp(recipientId: string, inbox: Inbox, onStart?: () => void): void {
    const ahead = [...inbox.messages];
    const stopped = watchForStop(inbox);
    run(recipientId, async () => {
      onStart?.();
      if (!stopped()) await advance(recipientId, inbox, ahead, stopped);
    });
  }

  /** Polling lines up one step at a time; a steer or an interrupt always reserves its own place. */
  function nudge(recipientId: string, inbox: Inbox): void {
    if (inbox.advancing) return;
    inbox.advancing = true;
    lineUp(recipientId, inbox, () => {
      inbox.advancing = false;
    });
  }

  /** The quiet window closed, a retry came due, or the recipient settled. */
  function attempt(recipientId: string): void {
    const inbox = inboxes.get(recipientId);
    if (!inbox || inbox.phase === "held") return;
    inbox.cancelTimer();
    inbox.cancelCap();
    inbox.phase = "waiting";
    const running = isRunning(recipientId);
    if (running) inbox.cancelTimer = schedule(QUIET_MS, () => attempt(recipientId));
    const nothingToOffer = !dependencies.tryRunOutOfBand || !inbox.messages.some(isOfferable);
    if (running && nothingToOffer) return;
    nudge(recipientId, inbox);
  }

  function admit(item: Admitted, held: boolean): void {
    const existing = inboxes.get(item.recipientId);
    const inbox = existing ?? {
      messages: [],
      phase: "waiting",
      cancelTimer: () => {},
      cancelCap: () => {},
      advancing: false,
      stops: 0,
    };
    inboxes.set(item.recipientId, inbox);
    inbox.messages.push(item);
    if (held) {
      inbox.phase = "held";
      return;
    }
    inbox.cancelTimer();
    if (item.urgency) {
      // A steer or an interrupt does not wait: it closes the window and takes the queue along. Its place
      // is reserved now, so a prompt admitted after it cannot take it away.
      inbox.cancelCap();
      inbox.phase = "waiting";
      lineUp(item.recipientId, inbox);
      return;
    }
    if (!item.source) {
      // A non-agent queued message skips the coalescing quiet window: it starts a turn now if the
      // recipient is idle, or waits for the running turn to end.
      inbox.cancelCap();
      inbox.phase = "waiting";
      attempt(item.recipientId);
      return;
    }
    inbox.cancelTimer = schedule(QUIET_MS, () => attempt(item.recipientId));
    if (inbox.phase === "collecting") return;
    // A new window. It closes after a quiet spell, and no later than the cap.
    inbox.phase = "collecting";
    inbox.cancelCap = schedule(MAX_COLLECTING_MS, () => attempt(item.recipientId));
  }

  function join(queued: Admitted[], direct: DirectPrompt): JoinedPrompt {
    if (!queued.length) {
      const own = prepareAgentMessage(direct.prompt, direct.source, direct.messageId);
      return {
        prompt: own.prompt,
        uploadedImages: direct.uploadedImages ?? [],
        messageId: own.messageId,
        sessionMode: direct.sessionMode,
        unarchive: direct.unarchive !== false,
      };
    }
    // Sharing a prompt with queued messages, each entry needs its own marker to stay
    // a separate row with its own identity.
    const own = envelopeMessage(direct.prompt, direct.source ?? null, direct.messageId);
    return {
      prompt: combine([...queued.map(envelopeEntry), own.prompt]),
      uploadedImages: [
        ...queued.flatMap((message) => message.uploadedImages ?? []),
        ...(direct.uploadedImages ?? []),
      ],
      messageId: own.messageId,
      sessionMode:
        direct.sessionMode ?? queued.findLast((message) => message.sessionMode)?.sessionMode,
      unarchive:
        direct.unarchive !== false || queued.some((message) => message.unarchive !== false),
    };
  }

  /**
   * Messages that rode a direct prompt are delivered when the provider admits that prompt.
   * Until it answers, nothing later may pass them.
   */
  async function ride(
    recipientId: string,
    riders: Admitted[],
    result: PromptDispatchResult,
  ): Promise<void> {
    if (result.disposition === "turn_started") {
      try {
        await (dependencies.awaitStart?.(recipientId, result.started) ?? result.started);
      } catch {
        // The provider rejected the prompt that carried them. They go again, in their place.
        for (const message of riders) {
          if (message.retainOnStop && message.state === "claimed") {
            fail(message, new Error("agent_request_outcome_unknown"));
          } else {
            handBack([message]);
          }
        }
        return;
      }
    }
    if (!riders.length) return;
    const request = requestFor(recipientId, riders, false, () => false);
    for (const message of riders) claim(message, result.disposition, request);
  }

  function retain(message: Admitted): void {
    message.retainOnStop?.();
    settle(message, "withdrawn");
    message.reject(workerMessageHeld);
  }

  /**
   * The stopped recipient stays stopped. Its queue, steers and interrupts included, goes with whatever
   * prompts it next.
   */
  function hold(inbox: Inbox): void {
    inbox.cancelTimer();
    inbox.cancelCap();
    inbox.phase = "held";
    inbox.stops++;
    // Retention removes an entry from the inbox. Walk backward so the remaining indexes stay valid.
    for (let index = inbox.messages.length - 1; index >= 0; index--) {
      const message = inbox.messages[index]!;
      if (isQueued(message) && message.retainOnStop) {
        retain(message);
      } else {
        message.urgency = null;
        message.held = true;
      }
    }
  }

  const unsubscribe = dependencies.subscribe?.((recipientId) => {
    if (inboxes.get(recipientId)?.phase === "waiting" && !isRunning(recipientId))
      attempt(recipientId);
  });
  const unsubscribeStop = dependencies.onStop?.((recipientId) => {
    const inbox = inboxes.get(recipientId);
    if (inbox) hold(inbox);
  });

  return {
    withdrawPending(recipientId, matches) {
      const withdrawn = (inboxes.get(recipientId)?.messages ?? []).filter(
        (message) => isQueued(message) && message.source !== undefined && matches(message.source),
      );
      for (const message of withdrawn) {
        settle(message, "withdrawn");
        message.reject(new DOMException("Agent message withdrawn", "AbortError"));
      }
      // Without the message that reopened it after a Stop, the queue is held again.
      const inbox = inboxes.get(recipientId);
      if (withdrawn.length && inbox?.messages.every((message) => message.held)) hold(inbox);
      return withdrawn.length;
    },
    hasPending(recipientId) {
      const inbox = inboxes.get(recipientId);
      return inbox !== undefined && inbox.phase !== "held";
    },
    detachHeld(recipientId) {
      const inbox = inboxes.get(recipientId);
      if (inbox?.phase === "held") hold(inbox);
    },
    releaseHeld(recipientId) {
      const inbox = inboxes.get(recipientId);
      if (inbox?.phase !== "held") return;
      inbox.phase = "waiting";
      attempt(recipientId);
    },
    enqueue(message, held = false) {
      if (closed) throw new Error("Agent message delivery is closed");
      const authority = workerAdmission.getStore();
      authority?.assertAllowed();
      let resolve!: Admitted["resolve"];
      let reject!: Admitted["reject"];
      const dispatched = new Promise<PromptDispatchDisposition>((accepted, failed) => {
        resolve = accepted;
        reject = failed;
      });
      void dispatched.catch(() => undefined);
      const activeTurnBehavior = message.activeTurnBehavior ?? "queue";
      const receipt: Receipt = {
        status: "queued",
        messageId: message.messageId ?? randomUUID(),
        activeTurnBehavior,
        guidance: describeAgentMessage({
          activeTurnBehavior,
          running: isRunning(message.recipientId),
          canSteer: Boolean(dependencies.canSteer?.(message.recipientId)),
          immediateWhenIdle: !message.source,
        }),
        dispatched,
      };
      const entry: Admitted = {
        workerAuthority: authority,
        ...message,
        receipt,
        resolve,
        reject,
        state: "queued",
        urgency: held || activeTurnBehavior === "queue" ? null : activeTurnBehavior,
        held,
        outOfBandDeclined: false,
      };
      authority?.track(dispatched);
      admit(entry, held);
      return receipt;
    },
    sendDirect<Result extends PromptDispatchResult>(
      direct: DirectPrompt,
      send: (joined: JoinedPrompt) => Promise<Result>,
    ): Promise<Result> {
      const { recipientId } = direct;
      const authority = workerAdmission.getStore();
      const command = isCommand(direct.prompt);
      const candidate = inboxes.get(recipientId);
      const workerHeld = Boolean(authority && candidate?.phase === "held");
      const inbox = closed || (command && !workerHeld) ? undefined : candidate;
      // Its place in line is decided now: later arrivals are never part of this send.
      const ahead = inbox ? [...inbox.messages] : [];
      const stopped = inbox && watchForStop(inbox);
      return new Promise<Result>((resolve, reject) => {
        run(recipientId, async () => {
          const queued = ahead.filter(isQueued);
          const split = shouldSplitDirect(
            queued,
            direct,
            authority,
            workerHeld,
            dependencies.separateImagePrompts,
          );
          let riders = queued;
          try {
            authority?.assertAllowed();
            if (split && inbox && stopped) {
              inbox.splitDirectInFlight = true;
              const groups = modeGroups(queued, true);
              riders = command ? [] : takeDirectRiders(groups, direct, authority);
              await deliverEarlierGroups(direct, groups, stopped);
              riders = riders.filter(isQueued);
            }
            if (!authority) for (const message of riders) markClaimed(message);
            for (const message of riders) message.beforeDispatch?.();
            const joined = join(riders, direct);
            if (split || authority) {
              joined.admit = () => {
                if (authority?.allowsWork === false || stopped?.() || riders.some(isWithdrawn)) {
                  return false;
                }
                for (const message of riders) message.validateDispatch?.();
                for (const message of riders) markClaimed(message);
                return true;
              };
            }
            const result = await send(joined);
            resolve(result);
            if (split || riders.length) await ride(recipientId, riders, result);
          } catch (error) {
            handBackOrFail(riders, error);
            reject(error);
          } finally {
            if (split && inbox) {
              inbox.splitDirectInFlight = false;
              if (!inbox.messages.length) retire(recipientId, inbox);
            }
          }
        });
      });
    },
    async waitForDispatch(recipientId, signal) {
      signal.throwIfAborted();
      const waiting = Array.from(inboxes.get(recipientId)?.messages ?? [], (message) =>
        message.receipt.dispatched.catch((error) => {
          if (message.state !== "withdrawn") throw error;
          return undefined;
        }),
      );
      let unsubscribeCheckpoint: (() => void) | undefined;
      const checkpoint = new Promise<void>((resolve) => {
        const check = () => {
          if (dependencies.hasPendingPermission?.(recipientId) || isHeld(recipientId)) resolve();
        };
        unsubscribeCheckpoint = dependencies.subscribe?.((agentId) => {
          if (agentId === recipientId) check();
        });
        check();
      });
      let aborted!: () => void;
      const cancellation = new Promise<never>((_resolve, reject) => {
        aborted = () => reject(new DOMException("Wait aborted", "AbortError"));
        signal.addEventListener("abort", aborted, { once: true });
      });
      try {
        await Promise.race([
          Promise.all([releasing.get(recipientId), ...waiting]),
          cancellation,
          checkpoint,
        ]);
      } finally {
        signal.removeEventListener("abort", aborted);
        unsubscribeCheckpoint?.();
      }
    },
    close(discardReason) {
      if (closing) return closing;
      closed = true;
      unsubscribe?.();
      unsubscribeStop?.();
      if (discardReason) {
        for (const inbox of inboxes.values()) {
          inbox.cancelTimer();
          inbox.cancelCap();
          for (const message of inbox.messages.filter(isQueued)) fail(message, discardReason);
        }
        closing = (async () => {
          await Promise.allSettled(releasing.values());
          for (const inbox of inboxes.values()) {
            while (inbox.messages.length) {
              fail(inbox.messages[inbox.messages.length - 1]!, discardReason);
            }
          }
        })();
        return closing;
      }
      const receipts: Promise<unknown>[] = [];
      for (const [recipientId, inbox] of inboxes) {
        inbox.cancelTimer();
        inbox.cancelCap();
        // Shutdown delivers held messages too: nothing in memory survives it.
        inbox.phase = "waiting";
        receipts.push(...inbox.messages.map((message) => message.receipt.dispatched));
        // The drain reads the queue when its turn comes, so it sees what the operation in
        // flight returns to it.
        run(recipientId, async () => {
          const groups = modeGroups(
            inbox.messages.filter(isQueued),
            dependencies.separateImagePrompts,
          );
          for (const group of groups)
            await deliver(recipientId, group, false, () => false).catch(() => undefined);
        });
      }
      // Each failure is reported and rejects its receipts; shutdown still drains other recipients.
      closing = Promise.allSettled(receipts).then(() => undefined);
      return closing;
    },
  };
}
