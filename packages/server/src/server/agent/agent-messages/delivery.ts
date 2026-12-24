import {
  AgentModeUnavailableError,
  AgentTurnBusyError,
  AgentTurnChangedError,
  type PromptDispatchDisposition,
  type PromptDispatchResult,
} from "../agent-prompt.js";
import { hasWorkerDocument } from "../worker-text-input.js";
import { randomUUID } from "node:crypto";
import type { UploadedImage } from "@getpaseo/protocol/agent-types";
import type {
  AgentAttachment,
  QueuedProviderSwitch,
  UploadedFileAttachment,
} from "@getpaseo/protocol/messages";
import type {
  AgentPromptContentBlock,
  AgentPromptInput,
  AgentTimelineItem,
} from "../agent-sdk-types.js";
import { resolveAgentPrompt, type ResolvedAgentPrompt } from "../prompt-attachments.js";
import type { ImageLimits } from "../preprocess-image.js";
import { envelopeMessage, prepareAgentMessage, type AgentPromptSource } from "./envelope.js";
import { describeAgentMessage, type AgentMessageBehavior } from "./guidance.js";
import { findSubmitted } from "./internal/submitted.js";
import type {
  AgentMessageQueueStore,
  EnqueueStoreInput,
  PersistedQueuedMessage,
  QueuedMessageUrgency,
  WithdrawStoreResult,
  WorkerQueueBinding,
} from "./store.js";

/** A message's quiet window closes this long after the latest arrival. */
const QUIET_MS = 2000;
/** Steady arrivals cannot keep a quiet window open longer than this. */
const MAX_COLLECTING_MS = 10_000;

/** Sentinel error signaling a Worker message must stay held rather than failing or dispatching. */
export const workerMessageHeld = new Error("Worker message held by Stop");

export type ReconcileUnknownPolicy = "retry" | "fail_unknown";
export type PersistedReceiptCheckResult = "completed" | "conflict" | "unknown";
export type RestoredRecordDisposition = "restore_live" | "restore_held" | "drop";

export interface QueuedMessageRecoveryRecord {
  id: string;
  recipientId: string;
  enqueuedAt: string;
  text: string;
  attachments: AgentAttachment[];
  source: AgentPromptSource | null;
  sessionMode?: string;
  providerSwitch?: QueuedProviderSwitch;
  unarchive: boolean;
  clearPendingPermissions: boolean;
  urgency: QueuedMessageUrgency | null;
  held: boolean;
  fingerprint?: string;
  workerBinding?: WorkerQueueBinding;
  dispatchAttemptedAt?: string;
}

export interface EnqueueAgentMessageInput {
  recipientId: string;
  messageId?: string;
  source?: AgentPromptSource;
  text: string;
  /** Uploaded images are references, read when the message is dispatched. */
  attachments?: readonly AgentAttachment[];
  sessionMode?: string;
  /** The recipient moves to this provider before the message runs there, alone. */
  providerSwitch?: QueuedProviderSwitch;
  unarchive?: boolean;
  clearPendingPermissions?: boolean;
  /** Absent: queue. */
  activeTurnBehavior?: AgentMessageBehavior;
  /** The sender's identity for retries of `messageId`. Another value under that id conflicts. */
  fingerprint?: string;
  /** Worker target identity captured at admission for restart/Pod-switch recovery checks. */
  workerBinding?: WorkerQueueBinding;
  /** When true, persist and admit directly into the held phase until explicitly released. */
  held?: boolean;
  beforeDispatch?: () => Promise<void> | void;
  onDispatch?: (disposition: PromptDispatchDisposition) => void;
}
type Message = EnqueueAgentMessageInput;
export interface AgentMessageReceipt {
  status: "queued";
  messageId: string;
  activeTurnBehavior: AgentMessageBehavior;
  /** What happens to the message, and how the sender can change it. */
  guidance: string;
  dispatched: Promise<PromptDispatchDisposition>;
}
export type DirectSendResult<Result extends PromptDispatchResult> =
  | Result
  | { disposition: "queued"; receipt: AgentMessageReceipt };
/** What a queued message is. Urgency and the hold change while it waits. */
type QueuedContent = Omit<EnqueueStoreInput, "urgency" | "held" | "insertBeforeId">;
interface Admitted extends QueuedContent {
  /** claimed: a dispatch has it. It leaves the queue when the provider admits the prompt. */
  state: "queued" | "claimed" | "withdrawn" | "rejected";
  /** A steer or interrupt that was not released yet. After a Stop it waits like any other message. */
  urgency: QueuedMessageUrgency | null;
  /** A Stop found it in the queue. It waits for a prompt admitted after that Stop. */
  held: boolean;
  /** True when explicitly released by Send now (`promote`) and allowed to replace a non-steering turn. */
  promoted: boolean;
  outOfBandDeclined: boolean;
  /** Settles once the store holds it. Nothing dispatches it before that. */
  saved: Promise<void>;
  /** True once the record exists in the store (for ordering concurrent lazy saves). */
  persisted: boolean;
  dispatchAttemptedAt?: string;
  /** Resolves once this message leaves active (non-held) delivery: settled, durably held, or closed. */
  activeLease?: { promise: Promise<void>; resolve: () => void };
  receipt: AgentMessageReceipt;
  resolve(disposition: PromptDispatchDisposition): void;
  reject(error: unknown): void;
  beforeDispatch?: () => Promise<void> | void;
  onDispatch?: (disposition: PromptDispatchDisposition) => void;
}
/** A queued message with the provider prompt it becomes. */
interface Ready {
  message: Admitted;
  resolved: ResolvedAgentPrompt;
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
  phase:
    | "collecting" // The quiet window is open.
    | "waiting" // The window closed; released as soon as the recipient is idle.
    | "held"; // A Stop held it; released with the recipient's next prompt.
  /** Restored at startup, and the recipient's interrupted turn has not been resumed yet. */
  restoring: boolean;
  /** The quiet window while collecting, the busy retry while waiting. */
  cancelTimer(): void;
  cancelCap: (() => void) | null;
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
  /** Per-message uploaded images so multi-row batches keep each image on the row that owns it. */
  uploadedImagesByMessageId: ReadonlyMap<string, readonly UploadedImage[]>;
  activeTurnBehavior: "steer" | "interrupt";
  idleOnly: boolean;
  /** True when this batch may interrupt/replace an active turn if steering is unavailable. */
  replaceRunning: boolean;
  /**
   * Claim this exact prompt at provider admission. A withdrawn message or a Stop that reached
   * the recipient first invalidates it.
   */
  admit(): boolean;
  /**
   * When `deferMarkDispatching` is enabled, transitions the batch to durable `dispatching`
   * immediately before provider submission. Returns false if invalidated before transition.
   */
  markAttempted?: () => Promise<boolean>;
  sessionMode?: string;
  /** Set when the batch is the one message that carries it. */
  providerSwitch?: QueuedProviderSwitch;
  clearPendingPermissions: boolean;
  unarchive: boolean;
}
/** A prompt that does not wait its turn: a person's, or the daemon's own. */
interface DirectPrompt {
  recipientId: string;
  prompt: AgentPromptInput;
  /** Raw message text when the caller has it, used if queueing behind a boundary. */
  text?: string;
  /** Raw message attachments when the caller has them, used if queueing behind a boundary. */
  attachments?: readonly AgentAttachment[];
  uploadedImages?: readonly UploadedImage[];
  source?: AgentPromptSource;
  messageId?: string;
  sessionMode?: string;
  providerSwitch?: QueuedProviderSwitch;
  activeTurnBehavior?: QueuedMessageUrgency;
  clearPendingPermissions?: boolean;
  fingerprint?: string;
  workerBinding?: WorkerQueueBinding;
  unarchive?: boolean;
  onDispatch?: (disposition: PromptDispatchDisposition) => void;
  /** It continues the turn the queue is waiting on, so it takes nothing queued with it. */
  resumesTurn?: boolean;
}
/** The provider prompt a direct prompt became. Unchanged when nothing was queued. */
interface JoinedPrompt {
  prompt: AgentPromptInput;
  uploadedImages: readonly UploadedImage[];
  messageId?: string;
  sessionMode?: string;
  unarchive: boolean;
}
/** The messages an error concerns. */
type ErrorContext = Pick<DispatchRequest, "recipientId" | "messageIds">;
export type RecipientStartupStatus =
  | { status: "deleted" }
  | { status: "active" | "archived"; clearedMessageIds?: readonly string[] };

export interface AgentMessageDeliveryDependencies {
  /** Holds every admitted message until the provider takes it. */
  store: AgentMessageQueueStore;
  /** Where uploaded image attachments are read from at dispatch. */
  paseoHome?: string;
  /** Optional image preprocessing limits applied when preparing queued prompts. */
  imageLimits?: ImageLimits;
  /** Enforce strict Worker uploaded-image path resolution, raster sniffing, and size/count bounds. */
  strictUploadedImages?: boolean;
  /** Isolate prompts carrying image attachments or Worker text documents into separate batches. */
  separateImagePrompts?: boolean;
  /**
   * How unconfirmed interrupted or post-attempt dispatches are settled.
   * Local daemon defaults to `"retry"`; remote Worker mode uses `"fail_unknown"` to prevent replay.
   */
  reconcileUnknownPolicy?: ReconcileUnknownPolicy;
  /** Consult durable message receipts before reading provider history during startup reconcile. */
  checkPersistedReceipt?: (
    recipientId: string,
    message: QueuedMessageRecoveryRecord,
  ) => Promise<PersistedReceiptCheckResult> | PersistedReceiptCheckResult;
  /**
   * Called before removing unconfirmed attempted messages under `reconcileUnknownPolicy: "fail_unknown"`
   * so the Worker runtime can record/preserve a durable `pending` receipt (`outcome unknown`).
   */
  onIndeterminateRecovery?: (
    recipientId: string,
    messages: readonly QueuedMessageRecoveryRecord[],
    error?: unknown,
  ) => Promise<void> | void;
  /**
   * Classify restored `state === "queued"` records during `start()` before admitting them.
   * Absent: restore as persisted (local daemon default).
   */
  classifyRestoredRecord?: (
    recipientId: string,
    record: PersistedQueuedMessage,
  ) => Promise<RestoredRecordDisposition> | RestoredRecordDisposition;
  /**
   * Defer durable `markDispatching()` until `request.markAttempted()` runs immediately before
   * provider submission, keeping pre-dispatch loading/mode prep recoverable on restart.
   */
  deferMarkDispatching?: boolean;
  /** Rebind held Worker messages to the current admitted generation when released. */
  refreshWorkerBinding?: (binding: WorkerQueueBinding) => WorkerQueueBinding;
  /** Track restored or released live deliveries so the owning host stays alive until drain. */
  onActiveDelivery?: (dispatched: Promise<unknown>) => void;
  /** Called when `store.markHeld` fails so the runtime can durably guard against replay on rebuild. */
  onHoldPersistFailed?: (
    recipientId: string,
    messages: readonly QueuedMessageRecoveryRecord[],
    error: unknown,
  ) => Promise<void> | void;
  /**
   * Optional grouping scope per queued message (e.g., Worker execution authority).
   * Messages with different scopes are never coalesced into the same dispatch batch.
   */
  batchScope?: (recipientId: string, messageId: string) => unknown;
  /**
   * Called synchronously when held messages are explicitly released (`reopenHeld` / `promote`)
   * or reactivated by a newly persisted human queued message (`save`), so Worker mode can
   * re-attach the resuming client's live authority when present.
   */
  onMessagesReleased?: (
    recipientId: string,
    messages: readonly { id: string; dispatched: Promise<unknown> }[],
  ) => void;
  /** Called once a recipient's held state is durably persisted, reopened, or cleared. */
  onHoldCleared?: (recipientId: string, messageIds?: readonly string[]) => Promise<void> | void;
  /** What startup recovery may do with a recipient's saved messages. Absent: active. */
  recipientStatus?: (recipientId: string) => Promise<RecipientStartupStatus>;
  /** Called after startup recovery confirms durable removal of `clearedMessageIds` rows. */
  onClearedMessageIdsPurged?: (recipientId: string, ids: readonly string[]) => Promise<void> | void;
  /** The recipient's history, to tell which interrupted dispatches already reached it. */
  readHistory?: (recipientId: string) => Promise<readonly AgentTimelineItem[]>;
  /** A message reached its recipient. Resolves before the message leaves the store. */
  onDelivered?: (
    message: Pick<EnqueueStoreInput, "recipientId" | "id" | "fingerprint">,
  ) => Promise<void>;
  /** Includes admitted starts and provider turns, including compaction. */
  isRunning?: (recipientId: string) => boolean;
  /** The recipient's provider can take a message into a running turn. */
  canSteer?: (recipientId: string) => boolean;
  hasPendingPermission?: (recipientId: string) => boolean;
  /** Notify when recipient state changes; admission still checks whether it is idle. */
  subscribe?: (listener: (recipientId: string) => void) => () => void;
  /** Notify before a recipient's turn is stopped with no prompt replacing it. */
  onStop?: (listener: (recipientId: string) => void) => () => void;
  /** Notify whenever a recipient no longer has a ready follow-up so a pending turn claim can release. */
  onFollowUpCleared?: (recipientId: string) => void;
  tryRunOutOfBand?(
    request: DispatchRequest,
    onAccepted: () => boolean | void | Promise<boolean | void>,
  ): Promise<boolean>;
  /** Hand a batch to the recipient. Resolves once the provider admitted it. */
  dispatch(request: DispatchRequest): Promise<PromptDispatchDisposition>;
  /** Bound the wait for the provider to admit a direct prompt. Unbounded when absent. */
  awaitStart?(recipientId: string, started: Promise<void>): Promise<void>;
  onError(error: unknown, context: ErrorContext): void;
  /** Return a cancellation function. Production uses the daemon's event loop. */
  schedule?: (delayMs: number, callback: () => void) => () => void;
}
type Dependencies = AgentMessageDeliveryDependencies;
export const RECIPIENT_CLOSURE_REASONS = ["archived", "deleted"] as const;
export type RecipientClosureReason = (typeof RECIPIENT_CLOSURE_REASONS)[number];
export type AgentMessageRemovalReason = "withdrawn" | RecipientClosureReason;

export class AgentMessageWithdrawnError extends DOMException {
  readonly reason: AgentMessageRemovalReason;

  constructor(reason: AgentMessageRemovalReason) {
    super("Agent message withdrawn", "AbortError");
    this.reason = reason;
  }
}

export interface AgentMessageDelivery {
  /**
   * Restore the queues saved before the daemon stopped. Call before finish subscriptions,
   * change request watches and clients can ask about a recipient.
   */
  start(options?: {
    /** Resolves once the recipient's restart resume was sent or abandoned. */
    waitForResume?: (recipientId: string) => Promise<void>;
  }): Promise<void>;
  /**
   * Admit a message and resolve once it is saved. A queued one waits for the running turn to
   * end; a steer or an interrupt releases at once, and human or promoted ones take queued items
   * ahead of them.
   */
  enqueue(message: Message): Promise<AgentMessageReceipt>;
  /**
   * Send a prompt directly without sweeping queued messages. Queued messages remain in the queue
   * and dispatch once the turn settles. A non-command prompt that starts after a Stop reopens any
   * Stop-held queue so it drains after this turn. A direct provider switch behind queued messages
   * for the current provider queues behind them so they run on the current provider first.
   */
  sendDirect<Result extends PromptDispatchResult>(
    direct: DirectPrompt,
    send: (joined: JoinedPrompt) => Promise<Result>,
  ): Promise<DirectSendResult<Result>>;
  /** The saved queue in delivery order. `held`: it waits for the recipient's next prompt. */
  list(recipientId: string): Promise<{ held: boolean; items: PersistedQueuedMessage[] }>;
  /** Settles with the delivery of a message still in the queue. Undefined once it has left. */
  dispatchOf(recipientId: string, messageId: string): Promise<unknown> | undefined;
  /** Take one message back, unless a dispatch already has it. */
  withdraw(recipientId: string, messageId: string): Promise<WithdrawStoreResult>;
  /** Release a message now, with everything queued before it. */
  promote(
    recipientId: string,
    messageId: string,
    urgency: QueuedMessageUrgency,
  ): Promise<
    | { status: "promoted"; dispatched: Promise<readonly string[]> }
    | { status: "not_found" | "already_dispatching" }
  >;
  /** Drop the recipient's queue because the recipient is archived or deleted. */
  clearRecipient(
    recipientId: string,
    reason: RecipientClosureReason,
    options?: { actorAgentId?: string; recipientTitle?: string | null },
  ): Promise<void>;
  /** Message IDs currently queued in memory or awaiting startup purge after a failed clear. */
  pendingMessageIds(recipientId: string): string[];
  /** Sources of messages currently queued in memory for `recipientId`. */
  pendingMessageSources(recipientId: string): Array<AgentPromptSource | null>;
  /** Message IDs whose durable clear failed and still require startup purge. */
  unclearedMessageIds(recipientId: string): string[];
  /** Remove matching messages that the queue still owns before dispatcher handoff. */
  withdrawPending(recipientId: string, matches: (source: AgentPromptSource) => boolean): number;
  /** The recipient's saved queue changed. */
  onChange(listener: (recipientId: string) => void): () => void;
  /** A message was admitted to a recipient's queue. */
  onEnqueued(
    listener: (message: {
      recipientId: string;
      id: string;
      source: AgentPromptSource | null;
    }) => void,
  ): () => void;
  /** A message left the queue without being delivered. */
  onWithdrawn(
    listener: (message: {
      recipientId: string;
      recipientTitle?: string | null;
      id: string;
      reason: AgentMessageRemovalReason;
      source: AgentPromptSource | null;
      actorAgentId?: string;
      /** True when startup purged a row whose live archive already announced withdrawal. */
      alreadyAnnounced?: boolean;
    }) => void | Promise<void>,
  ): () => void;
  /**
   * Messages and dispatches that will proceed without a new prompt. Held messages do not count.
   * Pass `{ includeNotifications: false }` to exclude all finish notices (`agent-notification`),
   * or `{ excludeNotificationFrom }` to exclude only `agent-notification` items from those agents.
   */
  hasPending(
    recipientId: string,
    options?: {
      includeNotifications?: boolean;
      excludeNotificationFrom?: ReadonlySet<string>;
    },
  ): boolean;
  /** True when an unheld queued message is ready to drain as soon as the current turn finishes. */
  hasReadyFollowUp(recipientId: string): boolean;
  /** Wake the recipient's queue immediately after its foreground turn finishes. */
  notifyTurnEnded(recipientId: string): void;
  /** Stop admission and wait for the dispatches in flight. The rest of the queue stays saved. */
  close(): Promise<void>;
  /** Completion waits include admitted messages, but return at permission checkpoints and holds. */
  waitForDispatch(recipientId: string, signal: AbortSignal): Promise<void>;
}

/** Worker-aware extensions over `AgentMessageDelivery` for explicit held-queue control. */
export interface WorkerAgentMessageDelivery extends AgentMessageDelivery {
  /**
   * Place the recipient's queue into held phase and persist `held = true`.
   * Resolves to `true` once SQLite (or a durable hold-guard fallback) confirms persistence,
   * or `false` if neither persisted and the hold only exists in memory.
   */
  holdRecipient(recipientId: string): Promise<boolean>;
  /** Explicitly reopen a held queue after binding checks succeed. */
  releaseHeld(recipientId: string): Promise<void>;
}

const isQueued = (message: Admitted): boolean => message.state === "queued";

/**
 * Queued prefix eligible for automatic delivery: everything up to and including the last
 * non-held message. Preserves FIFO delivery of earlier held items reopened by a newer
 * enqueued message (`queue → stop → queue`), while never sweeping trailing held items left
 * behind by a partial prefix `promote()` after `separateImagePrompts` splits the prefix.
 */
function deliverablePrefix(ahead: readonly Admitted[]): Admitted[] {
  const lastActive = ahead.findLastIndex((message) => isQueued(message) && !message.held);
  if (lastActive < 0) return [];
  return ahead.slice(0, lastActive + 1).filter(isQueued);
}
const isWithdrawn = (message: Admitted): boolean => message.state === "withdrawn";
const isUrgent = (message: Admitted): boolean => isQueued(message) && message.urgency !== null;
const isHumanQueued = (message: Admitted): boolean =>
  message.source === null && message.urgency === null;
const isDirectUrgent = (message: Admitted): boolean =>
  isUrgent(message) && (message.promoted || message.source === null);
const canInterruptOrDirectSteer = (message: Admitted): boolean =>
  isUrgent(message) && (message.urgency === "interrupt" || isDirectUrgent(message));
const isOfferable = (message: Admitted): boolean =>
  isQueued(message) &&
  !message.outOfBandDeclined &&
  message.sessionMode === undefined &&
  message.providerSwitch === undefined;
const offerable = ({ message }: Ready): boolean => isOfferable(message);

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

function envelopeEntry({ message, resolved }: Ready): AgentPromptInput {
  return envelopeMessage(resolved.prompt, message.source, message.id).prompt;
}

function formatBatch(batch: Ready[]): AgentPromptInput {
  if (batch.length === 1) {
    const [{ message, resolved }] = batch as [Ready];
    return prepareAgentMessage(resolved.prompt, message.source ?? undefined, message.id).prompt;
  }
  return combine(batch.map(envelopeEntry));
}

const uploadedImagesOf = (batch: Ready[]): UploadedImage[] =>
  batch.flatMap(({ resolved }) => resolved.uploadedImages);
const uploadedImagesByMessageIdOf = (
  batch: Ready[],
): ReadonlyMap<string, readonly UploadedImage[]> =>
  new Map(batch.map(({ message, resolved }) => [message.id, resolved.uploadedImages]));
const messagesOf = (batch: Ready[]): Admitted[] => batch.map(({ message }) => message);
const idsOf = (messages: Admitted[]): string[] => messages.map((message) => message.id);

/** What precedes the first provider switch: the part meant for the current provider. */
function beforeSwitch(messages: Admitted[]): Admitted[] {
  const index = messages.findIndex((message) => message.providerSwitch);
  return index < 0 ? messages : messages.slice(0, index);
}

interface DispatchBoundary {
  readonly prompt: AgentPromptInput;
  readonly source: AgentPromptSource | null | undefined;
  readonly sessionMode?: string;
  readonly providerSwitch?: QueuedProviderSwitch;
  readonly attachments?: readonly AgentAttachment[];
  readonly scope?: unknown;
}

function hasImageOrWorkerDocumentAttachment(
  attachments: readonly AgentAttachment[] | undefined,
): boolean {
  if (!attachments?.length) return false;
  return attachments.some(
    (attachment) =>
      (attachment.type === "uploaded_file" && attachment.role === "image") ||
      ("workerDocument" in attachment &&
        (attachment as { workerDocument?: unknown }).workerDocument === true),
  );
}

function requiresSeparateWorkerTurn(
  prompt: AgentPromptInput,
  attachments?: readonly AgentAttachment[],
): boolean {
  return (
    hasWorkerDocument(prompt) ||
    (Array.isArray(prompt) && prompt.some((block) => block.type === "image")) ||
    hasImageOrWorkerDocumentAttachment(attachments)
  );
}

function travelsAlone(entry: DispatchBoundary, separateImagePrompts = false): boolean {
  return (
    Boolean(entry.providerSwitch) ||
    (!entry.source && isCommand(entry.prompt)) ||
    (separateImagePrompts && requiresSeparateWorkerTurn(entry.prompt, entry.attachments))
  );
}

function hasConflictingSessionMode(input: {
  groupMode: string | undefined;
  nextMode: string | undefined;
}): boolean {
  // An explicit sessionMode switches modes for this message and onward, so it cannot coalesce
  // onto an earlier group with either a different mode or an unset (implicit) mode.
  return input.nextMode !== undefined && input.groupMode !== input.nextMode;
}

/**
 * Provider switches, explicitly conflicting session modes and non-agent commands require
 * separate, ordered dispatches.
 */
function dispatchGroups<Entry>(input: {
  entries: readonly Entry[];
  boundaryOf: (entry: Entry) => DispatchBoundary;
  separateImagePrompts?: boolean;
}): Entry[][] {
  const groups: Entry[][] = [];
  let group: Entry[] = [];
  let mode: string | undefined;
  let scope: unknown;
  for (const entry of input.entries) {
    const boundary = input.boundaryOf(entry);
    if (travelsAlone(boundary, input.separateImagePrompts)) {
      if (group.length) {
        groups.push(group);
        group = [];
        mode = undefined;
        scope = undefined;
      }
      groups.push([entry]);
      continue;
    }
    if (
      group.length > 0 &&
      (scope !== boundary.scope ||
        hasConflictingSessionMode({ groupMode: mode, nextMode: boundary.sessionMode }))
    ) {
      groups.push(group);
      group = [];
      mode = undefined;
      scope = undefined;
    }
    if (group.length === 0) scope = boundary.scope;
    group.push(entry);
    mode ??= boundary.sessionMode;
  }
  if (group.length) groups.push(group);
  return groups;
}

function boundaryOfAdmitted(
  message: Admitted,
  batchScope?: (recipientId: string, messageId: string) => unknown,
): DispatchBoundary {
  return {
    prompt: message.text,
    source: message.source,
    sessionMode: message.sessionMode,
    providerSwitch: message.providerSwitch,
    attachments: message.attachments,
    ...(batchScope ? { scope: batchScope(message.recipientId, message.id) } : {}),
  };
}

function modeGroups(
  messages: readonly Admitted[],
  separateImagePrompts = false,
  batchScope?: (recipientId: string, messageId: string) => unknown,
): Admitted[][] {
  return dispatchGroups({
    entries: messages,
    boundaryOf: (message) => boundaryOfAdmitted(message, batchScope),
    separateImagePrompts,
  });
}

function toUploadedImageAttachments(
  uploadedImages: readonly UploadedImage[] | undefined,
): Array<UploadedFileAttachment & { role: "image" }> {
  return (uploadedImages ?? []).map((image) => ({
    type: "uploaded_file",
    role: "image",
    id: image.id,
    fileName: image.fileName,
    mimeType: image.mimeType,
    size: image.size,
    path: image.path,
  }));
}

function isPlainTextBlock(block: AgentPromptContentBlock): block is { type: "text"; text: string } {
  return block.type === "text" && !("contextKind" in block);
}

function directQueueContent(direct: DirectPrompt): {
  text: string;
  attachments: AgentAttachment[];
} {
  if (direct.text !== undefined || direct.attachments !== undefined) {
    return {
      text: direct.text ?? "",
      attachments: [...(direct.attachments ?? [])],
    };
  }
  const uploadedAttachments = toUploadedImageAttachments(direct.uploadedImages);
  if (typeof direct.prompt === "string") {
    return { text: direct.prompt, attachments: uploadedAttachments };
  }
  const textParts: string[] = [];
  const otherAttachments: AgentAttachment[] = [];
  for (const block of direct.prompt) {
    if (isPlainTextBlock(block)) {
      textParts.push(block.text);
    } else if (block.type !== "image") {
      otherAttachments.push(block);
    }
  }
  return {
    text: textParts.join("\n\n"),
    attachments: [...uploadedAttachments, ...otherAttachments],
  };
}

function toRecoveryRecord(message: Admitted): QueuedMessageRecoveryRecord {
  return {
    id: message.id,
    recipientId: message.recipientId,
    enqueuedAt: message.enqueuedAt,
    text: message.text,
    attachments: structuredClone(message.attachments),
    source: message.source ? structuredClone(message.source) : null,
    ...(message.sessionMode !== undefined ? { sessionMode: message.sessionMode } : {}),
    ...(message.providerSwitch !== undefined
      ? { providerSwitch: structuredClone(message.providerSwitch) }
      : {}),
    unarchive: message.unarchive,
    clearPendingPermissions: message.clearPendingPermissions,
    urgency: message.urgency,
    held: message.held,
    ...(message.fingerprint !== undefined ? { fingerprint: message.fingerprint } : {}),
    ...(message.workerBinding !== undefined
      ? { workerBinding: structuredClone(message.workerBinding) }
      : {}),
    ...(message.dispatchAttemptedAt !== undefined
      ? { dispatchAttemptedAt: message.dispatchAttemptedAt }
      : {}),
  };
}

function toIndeterminateOutcomeError(cause?: unknown): Error {
  if (cause instanceof Error && cause.message === "agent_request_outcome_unknown") return cause;
  return new Error("agent_request_outcome_unknown", cause !== undefined ? { cause } : undefined);
}

/**
 * Owns the order in which prompts reach a recipient. Delivery order equals admission order:
 * only a prefix of the queue is ever dispatched, except a command a provider runs out of band.
 *
 * Every prompt for a recipient takes its place when it is admitted, and one operation at a
 * time acts on the queue. A message stays in the queue until the provider admits the prompt
 * that carries it, so agent messages, a person's prompts, and Stop all decide over the same list.
 *
 * The store holds the same queue. A message is saved before admission resolves, marked
 * dispatching before a provider can receive it, and removed once the provider admitted it.
 * The in-memory list decides order and timing; the store decides what survives the daemon.
 */
export function createAgentMessageDelivery(dependencies: Dependencies): WorkerAgentMessageDelivery {
  const { store } = dependencies;
  const failUnknownOnIndeterminate =
    (dependencies.reconcileUnknownPolicy ?? "retry") === "fail_unknown";
  const schedule =
    dependencies.schedule ??
    ((delayMs, callback) => {
      const timer = setTimeout(callback, delayMs);
      return () => clearTimeout(timer);
    });
  const inboxes = new Map<string, Inbox>();
  const unclearedIds = new Map<string, Set<string>>();
  const releasing = new Map<string, Promise<void>>();
  /** Store writes that no caller awaits. Shutdown waits for them. */
  const writes = new Set<Promise<void>>();
  /** In-flight Stop `hold()` durability promises keyed by recipient. */
  const holdWrites = new Map<string, Promise<boolean>>();
  /** Recipients whose Stop `markHeld` write failed and must be retried before shutdown. */
  const unpersistedHolds = new Set<string>();
  const changeListeners = new Set<(recipientId: string) => void>();
  const enqueuedListeners = new Set<Parameters<AgentMessageDelivery["onEnqueued"]>[0]>();
  const withdrawnListeners = new Set<Parameters<AgentMessageDelivery["onWithdrawn"]>[0]>();
  let closed = false;
  let closing: Promise<void> | undefined;

  const isRunning = (recipientId: string): boolean =>
    Boolean(dependencies.isRunning?.(recipientId));
  const canSteer = (recipientId: string): boolean =>
    dependencies.canSteer ? dependencies.canSteer(recipientId) : true;
  const isHeld = (recipientId: string): boolean => inboxes.get(recipientId)?.phase === "held";

  function noteUnclearedIds(recipientId: string, ids: Iterable<string>): void {
    const existing = unclearedIds.get(recipientId) ?? new Set<string>();
    for (const id of ids) existing.add(id);
    if (existing.size) unclearedIds.set(recipientId, existing);
  }

  function report(error: unknown, recipientId: string, messageIds: readonly string[] = []): void {
    dependencies.onError(error, { recipientId, messageIds });
  }

  function changed(recipientId: string): void {
    for (const listener of changeListeners) listener(recipientId);
  }

  function announceEnqueued(
    recipientId: string,
    id: string,
    source: AgentPromptSource | null,
  ): void {
    for (const listener of enqueuedListeners)
      try {
        listener({ recipientId, id, source });
      } catch (error) {
        report(error, recipientId, [id]);
      }
  }

  async function announceWithdrawn(
    recipientId: string,
    id: string,
    reason: AgentMessageRemovalReason,
    source: AgentPromptSource | null,
    options?: { actorAgentId?: string; alreadyAnnounced?: boolean; recipientTitle?: string | null },
  ): Promise<void> {
    for (const listener of withdrawnListeners)
      try {
        await listener({
          recipientId,
          ...(options?.recipientTitle !== undefined
            ? { recipientTitle: options.recipientTitle }
            : {}),
          id,
          reason,
          source,
          ...(options?.actorAgentId ? { actorAgentId: options.actorAgentId } : {}),
          ...(options?.alreadyAnnounced ? { alreadyAnnounced: true } : {}),
        });
      } catch (error) {
        report(error, recipientId, [id]);
      }
  }

  /** A store write whose failure is reported. The queue in memory carries on without it. */
  function write(
    operation: Promise<unknown>,
    recipientId: string,
    messageIds: readonly string[] = [],
  ): Promise<void> {
    const written = operation.then(
      () => changed(recipientId),
      (error) => report(error, recipientId, messageIds),
    );
    writes.add(written);
    void written.then(() => writes.delete(written));
    return written;
  }

  /** Tells whether a Stop has reached the recipient since this call. */
  function watchForStop(inbox: Inbox): () => boolean {
    const seen = inbox.stops;
    return () => inbox.stops !== seen;
  }

  function createDispatchRequest(
    recipientId: string,
    batch: Ready[],
    stopped: () => boolean,
    options: {
      idleOnly: boolean;
      activeTurnBehavior?: QueuedMessageUrgency;
      allowReplace?: boolean;
    },
  ): { request: DispatchRequest; wasAdmitRejected: () => boolean } {
    const { idleOnly, activeTurnBehavior, allowReplace = false } = options;
    const messages = messagesOf(batch);
    const resolvedBehavior =
      activeTurnBehavior ??
      (messages.some((message) => message.urgency === "interrupt") ? "interrupt" : "steer");
    let admitRejected = false;
    return {
      wasAdmitRejected: () => admitRejected,
      request: {
        recipientId,
        idleOnly,
        admit() {
          if (messages.some(isWithdrawn) || stopped()) {
            admitRejected = true;
            return false;
          }
          for (const message of messages) message.state = "claimed";
          return true;
        },
        messageIds: idsOf(messages),
        prompt: formatBatch(batch),
        uploadedImages: uploadedImagesOf(batch),
        uploadedImagesByMessageId: uploadedImagesByMessageIdOf(batch),
        // A batch that waited for the turn to end is dispatched idle-only, so it never steers.
        activeTurnBehavior: resolvedBehavior,
        replaceRunning: !idleOnly && (resolvedBehavior === "interrupt" || allowReplace),
        // Every message in a batch belongs to one compatible mode group.
        sessionMode: messages.findLast((message) => message.sessionMode)?.sessionMode,
        providerSwitch: messages[0]?.providerSwitch,
        clearPendingPermissions: messages.some((message) => message.clearPendingPermissions),
        unarchive: messages.some((message) => message.unarchive),
      },
    };
  }

  function clearCap(inbox: Inbox): void {
    inbox.cancelCap?.();
    inbox.cancelCap = null;
  }

  function retire(recipientId: string, inbox: Inbox): void {
    inbox.cancelTimer();
    clearCap(inbox);
    if (inboxes.get(recipientId) === inbox) inboxes.delete(recipientId);
  }

  /** The message reached its end: delivered, failed, or withdrawn. */
  type ActiveLease = NonNullable<Admitted["activeLease"]>;

  function acquireActiveLease(message: Admitted): void {
    if (message.activeLease || closed) return;
    let resolve!: () => void;
    const promise = new Promise<void>((done) => {
      resolve = done;
    });
    const lease: ActiveLease = { promise, resolve };
    message.activeLease = lease;
    dependencies.onActiveDelivery?.(lease.promise);
  }

  function releaseActiveLease(message: Admitted, expected?: ActiveLease): void {
    const lease = message.activeLease;
    if (!lease) return;
    if (expected && lease !== expected) return;
    message.activeLease = undefined;
    lease.resolve();
  }

  function settle(message: Admitted, state: "claimed" | "rejected" | "withdrawn"): void {
    message.state = state;
    releaseActiveLease(message);
    const inbox = inboxes.get(message.recipientId);
    const index = inbox?.messages.indexOf(message) ?? -1;
    if (!inbox || index < 0) return;
    inbox.messages.splice(index, 1);
    if (!inbox.messages.length) {
      retire(message.recipientId, inbox);
    } else if (inbox.messages.every((entry) => entry.held)) {
      syncHeldPhaseIfAllHeld(message.recipientId);
    }
    notifyIfFollowUpCleared(message.recipientId);
  }

  function claim(message: Admitted, disposition: PromptDispatchDisposition): void {
    if (isWithdrawn(message)) return;
    settle(message, "claimed");
    try {
      message.onDispatch?.(disposition);
    } catch (error) {
      report(error, message.recipientId, [message.id]);
    }
    message.resolve(disposition);
  }

  function fail(message: Admitted, error: unknown): void {
    if (isWithdrawn(message)) return;
    settle(message, "rejected");
    message.reject(error);
  }

  function withdrawFromInbox(message: Admitted, reason: AgentMessageRemovalReason): void {
    settle(message, "withdrawn");
    message.reject(new AgentMessageWithdrawnError(reason));
  }

  /** The provider may receive these from here on. Returns the ones that are still saved. */
  async function markDispatching(recipientId: string, batch: Ready[]): Promise<Ready[]> {
    if (!batch.length) return [];
    const requested = idsOf(messagesOf(batch));
    try {
      const marked = await store.markDispatching(recipientId, requested, new Date().toISOString());
      changed(recipientId);
      const byId = new Map(marked.map((record) => [record.id, record]));
      const ready: Ready[] = [];
      for (const entry of batch) {
        const persisted = byId.get(entry.message.id);
        if (!persisted) continue;
        entry.message.dispatchAttemptedAt = persisted.dispatchAttemptedAt;
        ready.push(entry);
      }
      return ready;
    } catch (error) {
      // Unsaved, nothing goes to the provider. The messages stay queued.
      report(error, recipientId, requested);
      return [];
    }
  }

  /** A dispatch that did not happen leaves its messages queued, each still in its place. */
  async function handBack(recipientId: string, messages: Admitted[]): Promise<void> {
    if (!messages.length) return;
    const ids = idsOf(messages);
    const reverted = write(store.revertDispatching(recipientId, ids), recipientId, ids);
    for (const message of messages) {
      if (message.state === "claimed") message.state = "queued";
      delete message.dispatchAttemptedAt;
    }
    await reverted;
  }

  /** The provider admitted these, or already had them. */
  async function complete(
    recipientId: string,
    messages: Admitted[],
    disposition: PromptDispatchDisposition,
  ): Promise<void> {
    if (!messages.length) return;
    const ids = idsOf(messages);
    // The record goes only after the delivery is recorded elsewhere, so a retry finds one of them.
    const removed = write(
      recordDelivered(messages).then(() => store.remove(recipientId, ids)),
      recipientId,
      ids,
    );
    for (const message of messages) claim(message, disposition);
    await removed;
  }

  async function recordDelivered(messages: Admitted[]): Promise<void> {
    for (const message of messages)
      try {
        await dependencies.onDelivered?.(message);
      } catch (error) {
        report(error, message.recipientId, [message.id]);
      }
  }

  /** These can never be delivered. They leave the queue so later messages are not stuck. */
  async function discard(recipientId: string, messages: Admitted[], error: unknown): Promise<void> {
    const ids = idsOf(messages);
    const removed = write(store.remove(recipientId, ids), recipientId, ids);
    for (const message of messages) fail(message, error);
    report(error, recipientId, ids);
    await removed;
  }

  /**
   * Under `reconcileUnknownPolicy: "fail_unknown"`, an attempted dispatch whose remote outcome
   * cannot be proved must never be handed back for auto-replay. Notify the runtime first so it
   * can record durable `pending` receipts, then remove the rows from the active queue.
   */
  async function discardIndeterminate(
    recipientId: string,
    messages: Admitted[],
    error: unknown,
  ): Promise<void> {
    if (!messages.length) return;
    const ids = idsOf(messages);
    const records = messages.map(toRecoveryRecord);
    let recoveryFailed = false;
    try {
      await dependencies.onIndeterminateRecovery?.(recipientId, records, error);
    } catch (recoveryError) {
      recoveryFailed = true;
      report(recoveryError, recipientId, ids);
    }
    const removed = recoveryFailed
      ? Promise.resolve()
      : write(store.remove(recipientId, ids), recipientId, ids);
    for (const message of messages) fail(message, error);
    report(error, recipientId, ids);
    await removed;
  }

  /** The saved messages of a batch that are still queued, as the prompts they become. */
  async function prepare(recipientId: string, batch: Admitted[]): Promise<Ready[]> {
    await Promise.allSettled(batch.map((message) => message.saved));
    const ready: Ready[] = [];
    for (const message of batch.filter(isQueued)) {
      try {
        const resolved = await resolveAgentPrompt({
          paseoHome: dependencies.paseoHome,
          text: message.text,
          attachments: message.attachments,
          imageLimits: dependencies.imageLimits,
          strictUploadedImages: dependencies.strictUploadedImages,
        });
        ready.push({ message, resolved });
      } catch (error) {
        await discard(recipientId, [message], error);
      }
    }
    return ready.filter(({ message }) => isQueued(message));
  }

  /** One operation per recipient at a time, whether the queue or a person started it. */
  function run(recipientId: string, operation: () => Promise<void>): void {
    const previous = releasing.get(recipientId) ?? Promise.resolve();
    // An operation reports its own failure. The recipient's next one runs regardless.
    const tracked = previous
      .then(operation)
      .catch(() => undefined)
      .then(() => rest(recipientId));
    releasing.set(recipientId, tracked);
    void tracked.then(() => {
      if (releasing.get(recipientId) === tracked) {
        releasing.delete(recipientId);
        notifyIfFollowUpCleared(recipientId);
      }
      return undefined;
    });
  }

  function hasReadyFollowUp(recipientId: string): boolean {
    const inbox = inboxes.get(recipientId);
    if (closed || !inbox || inbox.phase !== "waiting" || inbox.restoring) return false;
    if (dependencies.hasPendingPermission?.(recipientId)) return false;
    return inbox.messages.some(isQueued);
  }

  function notifyIfFollowUpCleared(recipientId: string): void {
    if (!hasReadyFollowUp(recipientId)) {
      dependencies.onFollowUpCleared?.(recipientId);
    }
  }

  /** After an operation, a waiting queue keeps polling for the turn to end. */
  function rest(recipientId: string): void {
    const inbox = inboxes.get(recipientId);
    if (closed || !inbox || inbox.advancing || inbox.phase !== "waiting") return;
    inbox.cancelTimer();
    inbox.cancelTimer = schedule(QUIET_MS, () => attempt(recipientId));
  }

  async function clearUrgency(recipientId: string, messages: Admitted[]): Promise<void> {
    if (!messages.length) return;
    for (const message of messages) {
      message.urgency = null;
      message.promoted = false;
    }
    const ids = idsOf(messages);
    await write(store.clearUrgency(recipientId, ids), recipientId, ids);
  }

  /** Return `"retry"` to loop with remaining messages, or `"done"` once handled. */
  async function handleDispatchError(input: {
    error: unknown;
    recipientId: string;
    messages: Admitted[];
    request: DispatchRequest;
    stopped: () => boolean;
    dispatchAttempted: boolean;
    admitRejected: boolean;
  }): Promise<"retry" | "done"> {
    const { error, recipientId, messages, request, stopped, dispatchAttempted, admitRejected } =
      input;
    const isPreDispatchTypedError =
      error instanceof AgentTurnBusyError ||
      error instanceof AgentTurnChangedError ||
      error instanceof AgentModeUnavailableError;
    if (error === workerMessageHeld) {
      if (!messages.some((message) => message.state === "claimed")) {
        await handBack(recipientId, messages);
        const inbox = inboxes.get(recipientId);
        if (inbox) hold(recipientId, inbox);
        return "done";
      }
      if (failUnknownOnIndeterminate) {
        await discardIndeterminate(recipientId, messages, toIndeterminateOutcomeError());
        return "done";
      }
    }
    // A Stop reached the recipient before the provider admitted the prompt.
    if (stopped()) {
      if (
        !failUnknownOnIndeterminate ||
        !dispatchAttempted ||
        admitRejected ||
        isPreDispatchTypedError
      ) {
        await handBack(recipientId, messages);
        return "done";
      }
      await discardIndeterminate(recipientId, messages, toIndeterminateOutcomeError(error));
      return "done";
    }
    // A withdrawal invalidated this exact prompt, or a steer's turn ended first: try again.
    if (messages.some(isWithdrawn) || error instanceof AgentTurnChangedError) {
      if (
        error instanceof AgentTurnChangedError ||
        !failUnknownOnIndeterminate ||
        !dispatchAttempted ||
        admitRejected
      ) {
        await handBack(recipientId, messages);
        return "retry";
      }
      await discardIndeterminate(recipientId, messages, toIndeterminateOutcomeError(error));
      return "done";
    }
    // Only the messages that asked for the mode can never be delivered. The rest go on.
    if (error instanceof AgentModeUnavailableError) {
      const unavailable = messages.filter((message) => message.sessionMode !== undefined);
      if (unavailable.length) {
        await discard(recipientId, unavailable, error);
        await handBack(
          recipientId,
          messages.filter((message) => message.sessionMode === undefined),
        );
        return "retry";
      }
    }
    if (error instanceof AgentTurnBusyError) {
      await handBack(recipientId, messages);
      // A non-replacing steer that found a busy/non-steering turn drops its urgency so it
      // waits for turn end rather than spinning immediately.
      if (!request.idleOnly && !request.replaceRunning && request.activeTurnBehavior === "steer") {
        await clearUrgency(recipientId, messages);
      }
      return "done";
    }
    // Shutdown cut this dispatch off. Local mode retries on next start; remote fail_unknown
    // mode treats post-attempt shutdown interruption as indeterminate and never hands back.
    if (closed) {
      if (!failUnknownOnIndeterminate || !dispatchAttempted) {
        await handBack(recipientId, messages);
        return "done";
      }
      await discardIndeterminate(recipientId, messages, toIndeterminateOutcomeError(error));
      return "done";
    }
    if (failUnknownOnIndeterminate) {
      if (dispatchAttempted) {
        await discardIndeterminate(recipientId, messages, toIndeterminateOutcomeError(error));
      } else {
        await discard(recipientId, messages, error);
      }
      return "done";
    }
    // Transient timeouts, non-fatal RPC failures, and rejected turn starts stay queued
    // and hold until the next user prompt instead of dropping batches.
    await handBack(recipientId, messages);
    const inbox = inboxes.get(recipientId);
    if (inbox) hold(recipientId, inbox);
    report(error, recipientId, request.messageIds);
    return "done";
  }

  /** Dispatch one batch. A batch that finds the recipient stopped, or busy when idle-only, stays queued. */
  async function deliver(
    recipientId: string,
    batch: Admitted[],
    stopped: () => boolean,
    options: {
      idleOnly: boolean;
      activeTurnBehavior?: QueuedMessageUrgency;
      allowReplace?: boolean;
      onDispatched?: (ids: readonly string[]) => void;
    },
  ): Promise<void> {
    for (;;) {
      const prepared = await prepare(recipientId, batch);
      if (!prepared.length || stopped() || closed) return;
      const deferAttempt = dependencies.deferMarkDispatching === true;
      const dispatching = deferAttempt ? prepared : await markDispatching(recipientId, prepared);
      if (!dispatching.length) return;
      const messages = messagesOf(dispatching);
      if (stopped() || closed) {
        if (!deferAttempt) await handBack(recipientId, messages);
        return;
      }
      if (messages.some(isWithdrawn)) {
        if (!deferAttempt) await handBack(recipientId, messages);
        continue;
      }
      const { request, wasAdmitRejected } = createDispatchRequest(
        recipientId,
        dispatching,
        stopped,
        options,
      );
      let dispatchAttempted = false;
      let deferredAdmitRejected = false;
      if (deferAttempt) {
        request.markAttempted = async () => {
          if (stopped() || closed || messages.some(isWithdrawn)) {
            deferredAdmitRejected = true;
            return false;
          }
          const marked = await markDispatching(recipientId, dispatching);
          if (marked.length !== dispatching.length) {
            if (marked.length) await handBack(recipientId, messagesOf(marked));
            deferredAdmitRejected = true;
            return false;
          }
          dispatchAttempted = true;
          return true;
        };
      }
      try {
        for (const message of messages) await message.beforeDispatch?.();
        if (stopped() || closed) {
          if (!deferAttempt) await handBack(recipientId, messages);
          return;
        }
        if (messages.some(isWithdrawn)) {
          if (!deferAttempt) await handBack(recipientId, messages);
          continue;
        }
        if (!deferAttempt) dispatchAttempted = true;
        const disposition = await dependencies.dispatch(request);
        await complete(recipientId, messages, disposition);
        options.onDispatched?.(idsOf(messages));
        return;
      } catch (error) {
        const outcome = await handleDispatchError({
          error,
          recipientId,
          messages,
          request,
          stopped,
          dispatchAttempted,
          admitRejected: wasAdmitRejected() || deferredAdmitRejected,
        });
        if (outcome === "retry") continue;
        return;
      }
    }
  }

  /** A provider may run a command beside the turn. Each message is offered once, alone. */
  async function offerOutOfBand(
    recipientId: string,
    candidates: Admitted[],
    stopped: () => boolean,
    stillDue: () => boolean = () => true,
    onDispatched?: (ids: readonly string[]) => void,
  ): Promise<void> {
    const tryRunOutOfBand = dependencies.tryRunOutOfBand;
    if (!tryRunOutOfBand) return;
    const due = (): boolean => !closed && !stopped() && stillDue();
    for (const candidate of candidates) {
      if (!due()) return;
      if (!isOfferable(candidate)) continue;
      const prepared = (await prepare(recipientId, [candidate])).filter(offerable);
      if (!due() || !prepared.length) continue;
      const [ready] = prepared as [Ready];
      const { message } = ready;
      if (!isQueued(message)) continue;
      const { request } = createDispatchRequest(recipientId, [ready], stopped, { idleOnly: true });
      let acceptedByProvider = false;
      let marked = false;
      let beforeDispatchCompleted = false;
      try {
        const accepted = await tryRunOutOfBand(request, async () => {
          acceptedByProvider = true;
          if (isWithdrawn(message) || stopped()) return false;
          const dispatching = await markDispatching(recipientId, [ready]);
          if (!dispatching.length) return false;
          marked = true;
          if (!request.admit()) {
            await handBack(recipientId, [message]);
            return false;
          }
          await message.beforeDispatch?.();
          beforeDispatchCompleted = true;
          return true;
        });
        if (accepted) {
          await complete(recipientId, [message], "out_of_band");
          onDispatched?.([message.id]);
        } else if (!acceptedByProvider) {
          message.outOfBandDeclined = true;
        }
      } catch (error) {
        if (error === workerMessageHeld && !beforeDispatchCompleted) {
          if (marked) await handBack(recipientId, [message]);
          const inbox = inboxes.get(recipientId);
          if (inbox) hold(recipientId, inbox);
        } else if (failUnknownOnIndeterminate && marked && beforeDispatchCompleted) {
          await discardIndeterminate(recipientId, [message], toIndeterminateOutcomeError(error));
        } else if (isWithdrawn(message) || (stopped() && isQueued(message))) {
          if (marked) await handBack(recipientId, [message]);
        } else {
          await discard(recipientId, [message], error);
        }
      }
    }
  }

  /**
   * Dispatch what the latest steer or interrupt releases: it does not jump the queue, so
   * everything admitted before it goes first. The first compatible boundary group runs now
   * (respecting provider switches, conflicting session modes and non-agent commands), and
   * later groups follow as turns end. False when nothing may go into the running turn.
   */
  async function release(
    recipientId: string,
    ahead: Admitted[],
    stopped: () => boolean,
    onDispatched?: (ids: readonly string[]) => void,
  ): Promise<boolean> {
    const last = ahead.findLastIndex(isUrgent);
    if (last < 0) return false;
    const prefix = ahead.slice(0, last + 1).filter(isQueued);
    const [first] = prefix;
    if (!first) return false;
    // Only releasing the switch itself replaces the running turn with it.
    if (first.providerSwitch && !isUrgent(first)) return false;
    // Do not jump over a queued provider switch ahead of urgent items.
    const segment = first.providerSwitch ? prefix : beforeSwitch(prefix);
    const behavior: QueuedMessageUrgency = prefix.some((message) => message.urgency === "interrupt")
      ? "interrupt"
      : "steer";
    const sweepsHumanQueued = prefix.some(isDirectUrgent);
    const replaceActiveTurn = behavior === "interrupt" || sweepsHumanQueued;
    const running = isRunning(recipientId);
    // While a turn is running, agent steers and interrupts leave human-queued items untouched.
    // Once idle, release in strict FIFO order so agent steers never overtake waiting human items.
    const released =
      sweepsHumanQueued || !running
        ? segment
        : segment.filter((message) => !isHumanQueued(message));
    const [head] = released;
    if (!head) return false;
    const now = head.providerSwitch
      ? [head]
      : (modeGroups(released, dependencies.separateImagePrompts, dependencies.batchScope)[0] ?? []);
    // A non-steering provider keeps agent/finish steer messages queued until turn end rather
    // than interrupting it. Human promotions ("Send now") and interrupts still replace it.
    if (running && behavior === "steer" && !replaceActiveTurn && !canSteer(recipientId)) {
      await clearUrgency(recipientId, released);
      return false;
    }
    // The rest follows when the turn these start ends. Persist the downgrade before dispatching
    // so a daemon restart while the first group runs does not revive consumed urgency.
    const nowIds = new Set(idsOf(now));
    const deferred = prefix.filter((message) => isUrgent(message) && !nowIds.has(message.id));
    await clearUrgency(recipientId, deferred);
    await deliver(recipientId, now, stopped, {
      idleOnly: !replaceActiveTurn && isHumanQueued(head),
      activeTurnBehavior: behavior,
      allowReplace: replaceActiveTurn,
      onDispatched,
    });
    return true;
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
    onDispatched?: (ids: readonly string[]) => void,
  ): Promise<void> {
    await Promise.allSettled(ahead.map((message) => message.saved));
    if (stopped()) return;
    const urgent = ahead.filter(isUrgent);
    if (urgent.length) {
      // A command the provider runs beside the turn replaces nothing, so it takes nothing along.
      await offerOutOfBand(recipientId, beforeSwitch(urgent), stopped, () => true, onDispatched);
      if (await release(recipientId, ahead, stopped, onDispatched)) return;
    }
    const waiting = (): boolean => inbox.phase === "waiting" && !inbox.restoring;
    if (!waiting()) return;
    const running = (): boolean => waiting() && isRunning(recipientId);
    const eligible = deliverablePrefix(ahead);
    if (running())
      await offerOutOfBand(recipientId, beforeSwitch(eligible), stopped, running, onDispatched);
    // Later mode groups stay queued for the turn ends that follow.
    if (waiting() && !isRunning(recipientId)) {
      const nextGroup =
        modeGroups(eligible, dependencies.separateImagePrompts, dependencies.batchScope)[0] ?? [];
      if (nextGroup.length) {
        await deliver(recipientId, nextGroup, stopped, {
          idleOnly: true,
          onDispatched,
        });
      }
    }
  }

  /**
   * Line up a queue step behind the recipient's current operation, for what is queued now.
   * A Stop voids the steps reserved before it: what they covered waits for the next prompt.
   */
  function lineUp(
    recipientId: string,
    inbox: Inbox,
    hooks?: {
      onStart?: () => void;
      onDispatched?: (ids: readonly string[]) => void;
      onDone?: () => void;
    },
  ): void {
    const ahead = [...inbox.messages];
    const stopped = watchForStop(inbox);
    run(recipientId, async () => {
      hooks?.onStart?.();
      try {
        if (!stopped()) await advance(recipientId, inbox, ahead, stopped, hooks?.onDispatched);
      } finally {
        hooks?.onDone?.();
      }
    });
  }

  /** Polling lines up one step at a time; a steer or an interrupt always reserves its own place. */
  function nudge(recipientId: string, inbox: Inbox): void {
    if (inbox.advancing) return;
    inbox.advancing = true;
    lineUp(recipientId, inbox, {
      onStart: () => {
        inbox.advancing = false;
      },
    });
  }

  /** The quiet window closed, a retry came due, or the recipient settled. */
  function attempt(recipientId: string): void {
    const inbox = inboxes.get(recipientId);
    if (closed || !inbox || inbox.phase === "held" || inbox.restoring) return;
    inbox.cancelTimer();
    clearCap(inbox);
    inbox.phase = "waiting";
    const running = isRunning(recipientId);
    if (running) inbox.cancelTimer = schedule(QUIET_MS, () => attempt(recipientId));
    const hasSteerableUrgent = inbox.messages.some(
      (message) =>
        canInterruptOrDirectSteer(message) || (isUrgent(message) && canSteer(recipientId)),
    );
    const hasOfferable = Boolean(dependencies.tryRunOutOfBand) && inbox.messages.some(isOfferable);
    if (running && !hasOfferable && !hasSteerableUrgent) return;
    nudge(recipientId, inbox);
  }

  function emptyInbox(): Inbox {
    return {
      messages: [],
      phase: "waiting",
      restoring: false,
      cancelTimer: () => {},
      cancelCap: null,
      advancing: false,
      stops: 0,
    };
  }

  function admit(item: Admitted, insertBeforeId?: string, deferDispatch = false): void {
    const inbox = inboxes.get(item.recipientId) ?? emptyInbox();
    inboxes.set(item.recipientId, inbox);
    const insertIndex = insertBeforeId
      ? inbox.messages.findIndex((entry) => entry.id === insertBeforeId)
      : -1;
    if (insertIndex >= 0) inbox.messages.splice(insertIndex, 0, item);
    else inbox.messages.push(item);
    if (deferDispatch) {
      acquireActiveLease(item);
      return;
    }
    inbox.cancelTimer();
    if (item.held) {
      clearCap(inbox);
      inbox.phase = "held";
      return;
    }
    acquireActiveLease(item);
    const batchesInQuietWindow =
      item.source?.kind === "agent-notification" && item.urgency !== "interrupt";
    if (item.urgency && !batchesInQuietWindow) {
      // A steer or an interrupt closes the window and releases at once without waiting for the
      // quiet spell; reserving its place now stops a later prompt from overtaking it.
      clearCap(inbox);
      inbox.phase = "waiting";
      lineUp(item.recipientId, inbox);
      return;
    }
    if (!item.source) {
      // A non-agent queued message skips the coalescing quiet window: it starts a turn now if the
      // recipient is idle, or waits for the running turn to end.
      clearCap(inbox);
      inbox.phase = "waiting";
      attempt(item.recipientId);
      return;
    }
    inbox.cancelTimer = schedule(QUIET_MS, () => attempt(item.recipientId));
    const hasWaitingHuman =
      inbox.phase === "waiting" &&
      inbox.messages.some((entry) => isQueued(entry) && entry.source === null);
    if (inbox.phase === "collecting" || (hasWaitingHuman && inbox.cancelCap)) return;
    // Keep `waiting` intact when a human prompt is waiting so turn end drains immediately, while
    // still capping continuous finish reports at MAX_COLLECTING_MS.
    if (!hasWaitingHuman) inbox.phase = "collecting";
    inbox.cancelCap = schedule(MAX_COLLECTING_MS, () => attempt(item.recipientId));
  }

  function createAdmitted(
    content: QueuedContent,
    state: Pick<Admitted, "urgency" | "held">,
    receipt: Pick<AgentMessageReceipt, "activeTurnBehavior" | "guidance">,
  ): Admitted {
    let resolve!: Admitted["resolve"];
    let reject!: Admitted["reject"];
    const dispatched = new Promise<PromptDispatchDisposition>((accepted, failed) => {
      resolve = accepted;
      reject = failed;
    });
    void dispatched.catch(() => undefined);
    return {
      ...content,
      ...state,
      receipt: { status: "queued", messageId: content.id, ...receipt, dispatched },
      resolve,
      reject,
      state: "queued",
      promoted: false,
      outOfBandDeclined: false,
      saved: Promise.resolve(),
      persisted: false,
    };
  }

  function receiptFor(
    recipientId: string,
    activeTurnBehavior: AgentMessageBehavior,
    source: AgentPromptSource | null,
  ): Pick<AgentMessageReceipt, "activeTurnBehavior" | "guidance"> {
    return {
      activeTurnBehavior,
      guidance: describeAgentMessage({
        activeTurnBehavior,
        running: isRunning(recipientId),
        canSteer: canSteer(recipientId),
        immediateWhenIdle: !source,
      }),
    };
  }

  /** The store is called before this first yields. */
  async function save(item: Admitted, insertBeforeId?: string): Promise<void> {
    const { recipientId, id } = item;
    try {
      if (!item.text.trim() && !item.attachments.length) {
        throw new Error("Agent message is empty");
      }
      const inboxMessages = inboxes.get(recipientId)?.messages;
      const itemIndex = inboxMessages ? inboxMessages.indexOf(item) : -1;
      const nextPersistedId =
        itemIndex >= 0
          ? inboxMessages?.slice(itemIndex + 1).find((entry) => entry.persisted)?.id
          : undefined;
      const storeInsertBeforeId = nextPersistedId ?? insertBeforeId;
      const result = await store.enqueue({
        recipientId,
        id,
        enqueuedAt: item.enqueuedAt,
        text: item.text,
        attachments: item.attachments,
        source: item.source,
        sessionMode: item.sessionMode,
        providerSwitch: item.providerSwitch,
        unarchive: item.unarchive,
        clearPendingPermissions: item.clearPendingPermissions,
        fingerprint: item.fingerprint,
        ...(item.workerBinding !== undefined ? { workerBinding: item.workerBinding } : {}),
        urgency: item.urgency,
        held: item.held,
        ...(storeInsertBeforeId ? { insertBeforeId: storeInsertBeforeId } : {}),
      });
      if (result.status === "conflict") throw new Error("agent_request_key_conflict");
      if (result.status === "full")
        throw new Error(`Agent ${recipientId} already has ${result.limit} queued messages`);
      item.persisted = true;
      if (isWithdrawn(item)) {
        // Withdrawn while an async store.enqueue was in flight; clean up so it cannot replay.
        void write(store.remove(recipientId, [id]), recipientId, [id]);
        return;
      }
      // A dispatch the store never saw removed already reached the recipient.
      if (result.status === "duplicate" && result.record.state === "dispatching")
        claim(item, "turn_started");
      if (
        !item.source &&
        !item.held &&
        item.state === "queued" &&
        dependencies.onMessagesReleased
      ) {
        const inbox = inboxes.get(recipientId);
        const index = inbox ? inbox.messages.indexOf(item) : -1;
        if (inbox && index > 0) {
          const releasedHeld = inbox.messages
            .slice(0, index)
            .filter((entry) => isQueued(entry) && entry.held)
            .map((entry) => ({ id: entry.id, dispatched: entry.receipt.dispatched }));
          if (releasedHeld.length) {
            dependencies.onMessagesReleased(recipientId, releasedHeld);
          }
        }
      }
      changed(recipientId);
    } catch (error) {
      fail(item, error);
      throw error;
    }
  }

  function prepareDirectPrompt(direct: DirectPrompt): JoinedPrompt {
    const own = prepareAgentMessage(direct.prompt, direct.source, direct.messageId);
    return {
      prompt: own.prompt,
      uploadedImages: direct.uploadedImages ?? [],
      messageId: own.messageId,
      sessionMode: direct.sessionMode,
      unarchive: direct.unarchive !== false,
    };
  }

  /**
   * The stopped recipient stays stopped. Its queue, steers and interrupts included, waits until
   * a later prompt reopens it or a queued item is promoted.
   */
  function hold(recipientId: string, inbox: Inbox): Promise<boolean> {
    inbox.cancelTimer();
    clearCap(inbox);
    inbox.phase = "held";
    inbox.stops++;
    const heldLeases: Array<{ message: Admitted; lease: ActiveLease }> = [];
    for (const message of inbox.messages) {
      message.urgency = null;
      message.promoted = false;
      message.held = true;
      if (message.activeLease) {
        heldLeases.push({ message, lease: message.activeLease });
      }
    }
    const ids = idsOf(inbox.messages);
    const heldRecords = inbox.messages.map(toRecoveryRecord);
    const durability: Promise<boolean> = store.markHeld(recipientId).then(
      () => {
        unpersistedHolds.delete(recipientId);
        changed(recipientId);
        for (const { message, lease } of heldLeases) {
          if (message.held) releaseActiveLease(message, lease);
        }
        if (dependencies.onHoldCleared) {
          void Promise.resolve(dependencies.onHoldCleared(recipientId, ids)).catch((error) =>
            report(error, recipientId, ids),
          );
        }
        return true;
      },
      async (error: unknown) => {
        unpersistedHolds.add(recipientId);
        report(error, recipientId, ids);
        // Do NOT release heldLeases: SQLite still has held=0, so the Host must not idle-retire.
        // Record a durable hold fallback guard before any forced shutdown or Host rebuild.
        if (dependencies.onHoldPersistFailed) {
          try {
            await dependencies.onHoldPersistFailed(recipientId, heldRecords, error);
            return true;
          } catch (fallbackError) {
            report(fallbackError, recipientId, ids);
          }
        }
        return false;
      },
    );
    holdWrites.set(recipientId, durability);
    const trackedWrite = durability.then(() => undefined);
    writes.add(trackedWrite);
    void trackedWrite.finally(() => {
      writes.delete(trackedWrite);
      if (holdWrites.get(recipientId) === durability) holdWrites.delete(recipientId);
    });
    notifyIfFollowUpCleared(recipientId);
    return durability;
  }

  /** A prompt admitted after a Stop unpauses any held queue so it drains after this turn. */
  async function reopenHeld(recipientId: string, stopped: () => boolean): Promise<void> {
    const inbox = inboxes.get(recipientId);
    if (closed || stopped() || !inbox) return;
    if (inbox.phase !== "held" && !inbox.messages.some((message) => message.held)) return;
    unpersistedHolds.delete(recipientId);
    const updatedBindings = new Map<string, WorkerQueueBinding>();
    const releasedMessages: Array<{ id: string; dispatched: Promise<unknown> }> = [];
    for (const message of inbox.messages) {
      const wasHeld = message.held;
      message.held = false;
      if (dependencies.refreshWorkerBinding && message.workerBinding) {
        const refreshed = dependencies.refreshWorkerBinding(message.workerBinding);
        message.workerBinding = refreshed;
        updatedBindings.set(message.id, refreshed);
      }
      acquireActiveLease(message);
      if (wasHeld) {
        releasedMessages.push({ id: message.id, dispatched: message.receipt.dispatched });
      }
    }
    if (releasedMessages.length) {
      dependencies.onMessagesReleased?.(recipientId, releasedMessages);
    }
    inbox.phase = "waiting";
    if (inbox.messages.length) {
      await write(
        store.clearHeld(recipientId, updatedBindings.size ? updatedBindings : undefined),
        recipientId,
      );
      if (dependencies.onHoldCleared) {
        await Promise.resolve(dependencies.onHoldCleared(recipientId)).catch((error) =>
          report(error, recipientId),
        );
      }
    } else {
      changed(recipientId);
    }
    if (!closed && !stopped()) {
      if (inbox.messages.some((message) => isQueued(message) && isUrgent(message))) {
        lineUp(recipientId, inbox);
      } else if (!isRunning(recipientId)) {
        attempt(recipientId);
      }
    }
  }

  /** Without a message admitted since the Stop, the queue is held again. */
  function holdIfNothingReopensIt(recipientId: string): void {
    const inbox = inboxes.get(recipientId);
    if (inbox?.messages.every((message) => message.held)) hold(recipientId, inbox);
  }

  function syncHeldPhaseIfAllHeld(recipientId: string): void {
    const inbox = inboxes.get(recipientId);
    if (!inbox || inbox.phase === "held" || !inbox.messages.length) return;
    if (inbox.messages.every((message) => message.held)) {
      inbox.cancelTimer();
      clearCap(inbox);
      inbox.phase = "held";
      notifyIfFollowUpCleared(recipientId);
    }
  }

  /** Settle the dispatches a crash or shutdown interrupted, from receipts and history. */
  async function reconcile(recipientId: string, interrupted: Admitted[]): Promise<void> {
    const queued = interrupted.filter(isQueued);
    if (!queued.length) return;

    const confirmedByReceipt: Admitted[] = [];
    const conflictedByReceipt: Admitted[] = [];
    const remaining: Admitted[] = [];
    if (dependencies.checkPersistedReceipt) {
      for (const message of queued) {
        try {
          const status = await dependencies.checkPersistedReceipt(
            recipientId,
            toRecoveryRecord(message),
          );
          if (status === "completed") confirmedByReceipt.push(message);
          else if (status === "conflict") conflictedByReceipt.push(message);
          else remaining.push(message);
        } catch (error) {
          report(error, recipientId, [message.id]);
          remaining.push(message);
        }
      }
    } else {
      remaining.push(...queued);
    }

    if (confirmedByReceipt.length) {
      await complete(recipientId, confirmedByReceipt, "turn_started");
    }
    if (conflictedByReceipt.length) {
      await discard(recipientId, conflictedByReceipt, new Error("agent_request_key_conflict"));
    }

    const stillQueuedAfterReceipt = remaining.filter(isQueued);
    if (!stillQueuedAfterReceipt.length) {
      syncHeldPhaseIfAllHeld(recipientId);
      return;
    }

    let history: readonly AgentTimelineItem[] = [];
    let historyError: unknown;
    try {
      history = (await dependencies.readHistory?.(recipientId)) ?? [];
    } catch (error) {
      historyError = error;
      // Without a history, local mode retries; remote fail_unknown mode never auto-replays.
      report(error, recipientId, idsOf(stillQueuedAfterReceipt));
    }

    const stillQueued = stillQueuedAfterReceipt.filter(isQueued);
    if (!stillQueued.length) {
      syncHeldPhaseIfAllHeld(recipientId);
      return;
    }

    const submitted =
      historyError === undefined
        ? findSubmitted(history, stillQueued, {
            allowTextFallback: !failUnknownOnIndeterminate,
          })
        : new Set<string>();
    const confirmedByHistory = stillQueued.filter((message) => submitted.has(message.id));
    const unconfirmed = stillQueued.filter((message) => !submitted.has(message.id));
    if (confirmedByHistory.length) {
      await complete(recipientId, confirmedByHistory, "turn_started");
    }
    if (unconfirmed.length) {
      if (failUnknownOnIndeterminate) {
        await discardIndeterminate(
          recipientId,
          unconfirmed,
          toIndeterminateOutcomeError(historyError),
        );
      } else {
        await handBack(recipientId, unconfirmed);
      }
    }
    syncHeldPhaseIfAllHeld(recipientId);
  }

  /** The recipient's restart resume is over, so its restored queue may move. */
  function releaseRestored(recipientId: string, inbox: Inbox): void {
    inbox.restoring = false;
    if (closed || inboxes.get(recipientId) !== inbox) return;
    if (inbox.messages.length > 0 && inbox.messages.every((message) => message.held)) {
      inbox.cancelTimer();
      clearCap(inbox);
      inbox.phase = "held";
      return;
    }
    if (inbox.messages.some(isUrgent)) lineUp(recipientId, inbox);
    else attempt(recipientId);
  }

  function restore(
    recipientId: string,
    records: PersistedQueuedMessage[],
    waitForResume: ((recipientId: string) => Promise<void>) | undefined,
  ): void {
    const existing = inboxes.get(recipientId);
    const admitted = new Set(existing?.messages.map((message) => message.id));
    const saved = records.filter((record) => !admitted.has(record.id));
    if (!saved.length) return;
    const restored = saved.map(({ seq: _seq, state: _state, dispatchAttemptedAt, ...record }) => {
      const item = createAdmitted(
        record,
        { urgency: record.urgency, held: record.held },
        receiptFor(recipientId, record.urgency ?? "queue", record.source),
      );
      item.persisted = true;
      if (dispatchAttemptedAt !== undefined) {
        item.dispatchAttemptedAt = dispatchAttemptedAt;
      }
      return item;
    });
    const inbox = existing ?? emptyInbox();
    if (!existing && saved.every((record) => record.held)) inbox.phase = "held";
    inbox.messages.unshift(...restored);
    inbox.restoring = true;
    inboxes.set(recipientId, inbox);
    for (const item of restored) {
      if (!item.held) {
        acquireActiveLease(item);
      }
    }
    const interrupted = restored.filter((_, index) => saved[index]!.state === "dispatching");
    if (interrupted.length) run(recipientId, () => reconcile(recipientId, interrupted));
    void Promise.resolve(waitForResume?.(recipientId))
      .catch((error) => report(error, recipientId))
      .then(() => releaseRestored(recipientId, inbox));
  }

  const unsubscribe = dependencies.subscribe?.((recipientId) => {
    if (inboxes.get(recipientId)?.phase === "waiting" && !isRunning(recipientId))
      attempt(recipientId);
  });
  const unsubscribeStop = dependencies.onStop?.((recipientId) => {
    const inbox = inboxes.get(recipientId);
    if (inbox) hold(recipientId, inbox);
  });

  async function drain(): Promise<void> {
    const saves = Array.from(inboxes.values()).flatMap((inbox) =>
      inbox.messages.map((message) => message.saved),
    );
    await Promise.allSettled([...saves, ...releasing.values()]);
    await Promise.all(writes);
  }

  async function enqueueMessage(
    message: Message,
    options: {
      insertBeforeId?: string;
      deferDispatch?: boolean;
    } = {},
  ): Promise<AgentMessageReceipt> {
    if (closed) throw new Error("Agent message delivery is closed");
    const { recipientId, fingerprint } = message;
    const { insertBeforeId, deferDispatch } = options;
    const attachments = [...(message.attachments ?? [])];
    if (!message.text.trim() && !attachments.length) {
      throw new Error("Agent message is empty");
    }
    const id = message.messageId ?? randomUUID();
    const queued = inboxes.get(recipientId)?.messages.find((entry) => entry.id === id);
    if (queued) {
      if (queued.fingerprint !== fingerprint) throw new Error("agent_request_key_conflict");
      await queued.saved;
      return queued.receipt;
    }
    const requestedBehavior = message.activeTurnBehavior ?? "queue";
    const activeTurnBehavior: AgentMessageBehavior =
      requestedBehavior === "steer" && isRunning(recipientId) && !canSteer(recipientId)
        ? "queue"
        : requestedBehavior;
    const source = message.source ?? null;
    const held = message.held === true;
    const item = createAdmitted(
      {
        recipientId,
        id,
        enqueuedAt: new Date().toISOString(),
        text: message.text,
        attachments,
        source,
        sessionMode: message.sessionMode,
        providerSwitch: message.providerSwitch,
        unarchive: message.unarchive !== false,
        clearPendingPermissions: message.clearPendingPermissions === true,
        fingerprint,
        ...(message.workerBinding !== undefined ? { workerBinding: message.workerBinding } : {}),
      },
      { urgency: held || activeTurnBehavior === "queue" ? null : activeTurnBehavior, held },
      receiptFor(recipientId, activeTurnBehavior, source),
    );
    item.beforeDispatch = message.beforeDispatch;
    item.onDispatch = message.onDispatch;
    if (item.state === "queued") admit(item, insertBeforeId, deferDispatch);
    item.saved = save(item, insertBeforeId);
    item.saved.catch(() => undefined);
    await item.saved;
    announceEnqueued(recipientId, id, source);
    return item.receipt;
  }

  function enqueueDirect(input: {
    direct: DirectPrompt;
    insertBeforeId?: string;
    deferDispatch?: boolean;
  }): Promise<AgentMessageReceipt> {
    const { direct, insertBeforeId, deferDispatch } = input;
    const { text, attachments } = directQueueContent(direct);
    return enqueueMessage(
      {
        recipientId: direct.recipientId,
        messageId: direct.messageId,
        source: direct.source,
        text,
        attachments,
        sessionMode: direct.sessionMode,
        providerSwitch: direct.providerSwitch,
        unarchive: direct.unarchive,
        clearPendingPermissions: direct.clearPendingPermissions,
        activeTurnBehavior: direct.activeTurnBehavior ?? "interrupt",
        fingerprint: direct.fingerprint,
        ...(direct.workerBinding !== undefined ? { workerBinding: direct.workerBinding } : {}),
        onDispatch: direct.onDispatch,
      },
      { insertBeforeId, deferDispatch },
    );
  }

  return {
    async start({ waitForResume } = {}) {
      const queues = new Map<string, PersistedQueuedMessage[]>();
      for (const record of await store.listAll()) {
        const queue = queues.get(record.recipientId) ?? [];
        queue.push(record);
        queues.set(record.recipientId, queue);
      }
      for (const [recipientId, records] of queues) {
        const recipient = (await dependencies.recipientStatus?.(recipientId)) ?? {
          status: "active" as const,
        };
        const clearedIds =
          recipient.status === "deleted" || !recipient.clearedMessageIds?.length
            ? null
            : new Set(recipient.clearedMessageIds);
        const purged = records.filter(
          (record) =>
            recipient.status === "deleted" ||
            (clearedIds !== null && clearedIds.has(record.id)) ||
            (recipient.status === "archived" && !record.unarchive),
        );
        if (purged.length) {
          const purgedIds = purged.map((record) => record.id);
          await store.remove(recipientId, purgedIds);
          if (clearedIds !== null) {
            const removedClearedIds = purgedIds.filter((id) => clearedIds.has(id));
            if (removedClearedIds.length) {
              await dependencies.onClearedMessageIdsPurged?.(recipientId, removedClearedIds);
            }
          }
          const reason = recipient.status === "deleted" ? "deleted" : "archived";
          for (const record of purged)
            await announceWithdrawn(recipientId, record.id, reason, record.source, {
              alreadyAnnounced: clearedIds !== null && clearedIds.has(record.id),
            });
        }
        const surviving = records.filter((record) => !purged.includes(record));
        const toRestore: PersistedQueuedMessage[] = [];
        const droppedIds: string[] = [];
        let needsMarkHeld = false;
        let needsClearHeld = false;
        for (const record of surviving) {
          if (record.state !== "queued") {
            toRestore.push(record);
            continue;
          }
          if (dependencies.checkPersistedReceipt) {
            const receiptStatus = await Promise.resolve(
              dependencies.checkPersistedReceipt(recipientId, record),
            ).catch((error: unknown) => {
              report(error, recipientId, [record.id]);
              return "unknown" as const;
            });
            if (receiptStatus === "completed" || receiptStatus === "conflict") {
              droppedIds.push(record.id);
              continue;
            }
          }
          if (!dependencies.classifyRestoredRecord) {
            toRestore.push(record);
            continue;
          }
          const disposition = await dependencies.classifyRestoredRecord(recipientId, record);
          if (disposition === "drop") {
            droppedIds.push(record.id);
            continue;
          }
          if (disposition === "restore_held") {
            needsMarkHeld = needsMarkHeld || !record.held || record.urgency !== null;
            toRestore.push({ ...record, held: true, urgency: null });
            continue;
          }
          needsClearHeld = needsClearHeld || record.held;
          toRestore.push({ ...record, held: false });
        }
        if (droppedIds.length) {
          await store.remove(recipientId, droppedIds);
          changed(recipientId);
        }
        if (toRestore.length > 0 && needsMarkHeld && toRestore.every((record) => record.held)) {
          await store.markHeld(recipientId);
          if (dependencies.onHoldCleared) {
            await Promise.resolve(dependencies.onHoldCleared(recipientId)).catch((error) =>
              report(error, recipientId),
            );
          }
        } else if (
          toRestore.length > 0 &&
          needsClearHeld &&
          toRestore.every((record) => !record.held)
        ) {
          await store.clearHeld(recipientId);
        }
        restore(recipientId, toRestore, waitForResume);
      }
    },
    enqueue(message) {
      return enqueueMessage(message);
    },
    async sendDirect<Result extends PromptDispatchResult>(
      direct: DirectPrompt,
      send: (joined: JoinedPrompt) => Promise<Result>,
    ): Promise<DirectSendResult<Result>> {
      const { recipientId } = direct;
      // A retried direct send whose earlier attempt was queued must return that queued entry
      // rather than duplicating or interrupting the turn ahead of it.
      if (direct.messageId) {
        const existing = inboxes
          .get(recipientId)
          ?.messages.find((entry) => entry.id === direct.messageId);
        if (existing) {
          if (existing.fingerprint !== direct.fingerprint)
            throw new Error("agent_request_key_conflict");
          await existing.saved;
          return { disposition: "queued", receipt: existing.receipt };
        }
      }

      const stopsBefore = inboxes.get(recipientId)?.stops ?? 0;
      const stopped = () => (inboxes.get(recipientId)?.stops ?? 0) !== stopsBefore;
      const hasHeldMessages = (): boolean =>
        Boolean(inboxes.get(recipientId)?.messages.some((message) => message.held));
      const queuedBehindCurrentProvider = (): { insertBeforeId: string | undefined } | null => {
        if (closed || !direct.providerSwitch) return null;
        const current = [...(inboxes.get(recipientId)?.messages ?? [])];
        const ahead = beforeSwitch(current);
        return ahead.some(isQueued) ? { insertBeforeId: current[ahead.length]?.id } : null;
      };

      // A direct provider switch must not move queued messages meant for the current provider
      // onto the target provider, so queue it right after them and release them first.
      const boundary = queuedBehindCurrentProvider();
      if (boundary) {
        const hadHeld = hasHeldMessages();
        const receipt = await enqueueDirect({
          direct,
          insertBeforeId: boundary.insertBeforeId,
          deferDispatch: hadHeld,
        });
        if (hadHeld) await reopenHeld(recipientId, stopped);
        return { disposition: "queued", receipt };
      }

      return new Promise<DirectSendResult<Result>>((resolve, reject) => {
        run(recipientId, async () => {
          let result: Result;
          try {
            const deferredBoundary = queuedBehindCurrentProvider();
            if (deferredBoundary) {
              const hadHeld = hasHeldMessages();
              const receipt = await enqueueDirect({
                direct,
                insertBeforeId: deferredBoundary.insertBeforeId,
                deferDispatch: hadHeld,
              });
              if (hadHeld) await reopenHeld(recipientId, stopped);
              resolve({ disposition: "queued", receipt });
              return;
            }
            result = await send(prepareDirectPrompt(direct));
          } catch (error) {
            reject(error);
            return;
          }
          resolve(result);
          const mayReopenHeld = !direct.resumesTurn && !isCommand(direct.prompt);
          if (mayReopenHeld && hasHeldMessages() && result.disposition === "turn_started") {
            try {
              await (dependencies.awaitStart?.(recipientId, result.started) ?? result.started);
            } catch {
              return;
            }
          }
          if (mayReopenHeld) {
            await reopenHeld(recipientId, stopped);
          }
        });
      });
    },
    async list(recipientId) {
      const stale = unclearedIds.get(recipientId);
      const items = (await store.listByRecipient(recipientId)).filter(
        (item) => !stale?.has(item.id),
      );
      return { held: isHeld(recipientId), items };
    },
    dispatchOf(recipientId, messageId) {
      return inboxes.get(recipientId)?.messages.find((message) => message.id === messageId)?.receipt
        .dispatched;
    },
    async withdraw(recipientId, messageId) {
      const result = await store.withdraw(recipientId, messageId);
      const message = inboxes.get(recipientId)?.messages.find((entry) => entry.id === messageId);
      if (result.status === "withdrawn") {
        if (message) withdrawFromInbox(message, "withdrawn");
        holdIfNothingReopensIt(recipientId);
        changed(recipientId);
        await announceWithdrawn(recipientId, messageId, "withdrawn", result.item.source);
      }
      // The provider admitted it and the store already let it go.
      if (result.status === "not_found" && message?.state === "claimed")
        return { status: "already_dispatching" };
      return result;
    },
    async promote(recipientId, messageId, urgency) {
      if (closed) throw new Error("Agent message delivery is closed");
      const before = inboxes.get(recipientId);
      const stopped = before ? watchForStop(before) : () => false;
      const result = await store.promote(recipientId, messageId, urgency);
      if (result.status !== "promoted") return { status: result.status };
      const inbox = inboxes.get(recipientId);
      // A Stop that arrived during the write holds the queue it just released.
      if (!inbox || stopped()) {
        changed(recipientId);
        return { status: "promoted", dispatched: Promise.resolve([]) };
      }
      const promoted = new Set(result.promoted.map((record) => record.id));
      const releasedMessages: Array<{ id: string; dispatched: Promise<unknown> }> = [];
      for (const message of inbox.messages) {
        if (!promoted.has(message.id)) continue;
        const wasHeld = message.held;
        message.urgency = urgency;
        message.held = false;
        message.promoted = true;
        acquireActiveLease(message);
        if (wasHeld) {
          releasedMessages.push({ id: message.id, dispatched: message.receipt.dispatched });
        }
      }
      if (releasedMessages.length) {
        dependencies.onMessagesReleased?.(recipientId, releasedMessages);
      }
      if (dependencies.onHoldCleared && result.promoted.length) {
        const promotedIds = result.promoted.map((record) => record.id);
        void Promise.resolve(dependencies.onHoldCleared(recipientId, promotedIds)).catch((error) =>
          report(error, recipientId, promotedIds),
        );
      }
      inbox.cancelTimer();
      clearCap(inbox);
      inbox.phase = "waiting";
      let resolveDispatched!: (ids: readonly string[]) => void;
      const dispatched = new Promise<readonly string[]>((resolve) => {
        resolveDispatched = resolve;
      });
      const dispatchedIds: string[] = [];
      lineUp(recipientId, inbox, {
        onDispatched: (ids) => {
          dispatchedIds.push(...ids);
        },
        onDone: () => {
          if (dispatchedIds.length === 0) {
            changed(recipientId);
          }
          resolveDispatched(dispatchedIds);
        },
      });
      return { status: "promoted", dispatched };
    },
    async clearRecipient(recipientId, reason, options) {
      // A copy: withdrawing takes the message out of the inbox.
      const inboxMessages = inboxes.get(recipientId)?.messages.slice() ?? [];
      for (const message of inboxMessages) withdrawFromInbox(message, reason);
      let removed: PersistedQueuedMessage[] = [];
      let clearFailed = false;
      try {
        removed = await store.clearRecipient(recipientId);
      } catch (error) {
        clearFailed = true;
        throw error;
      } finally {
        const sourcesById = new Map<string, AgentPromptSource | null>();
        for (const message of inboxMessages) sourcesById.set(message.id, message.source);
        for (const record of removed) {
          if (!sourcesById.has(record.id)) sourcesById.set(record.id, record.source);
        }
        if (clearFailed) {
          if (sourcesById.size) noteUnclearedIds(recipientId, sourcesById.keys());
        } else {
          unclearedIds.delete(recipientId);
        }
        if (sourcesById.size) {
          changed(recipientId);
          for (const [id, source] of sourcesById) {
            await announceWithdrawn(recipientId, id, reason, source, {
              actorAgentId: options?.actorAgentId,
              recipientTitle: options?.recipientTitle,
            });
          }
        }
      }
    },
    pendingMessageIds(recipientId) {
      const ids = new Set<string>(unclearedIds.get(recipientId));
      for (const message of inboxes.get(recipientId)?.messages ?? []) ids.add(message.id);
      return Array.from(ids);
    },
    pendingMessageSources(recipientId) {
      return (inboxes.get(recipientId)?.messages ?? []).map((message) => message.source);
    },
    unclearedMessageIds(recipientId) {
      return Array.from(unclearedIds.get(recipientId) ?? []);
    },
    withdrawPending(recipientId, matches) {
      const withdrawn = (inboxes.get(recipientId)?.messages ?? []).filter(
        (message) => isQueued(message) && message.source !== null && matches(message.source),
      );
      if (!withdrawn.length) return 0;
      for (const message of withdrawn) withdrawFromInbox(message, "withdrawn");
      const ids = idsOf(withdrawn);
      void write(store.remove(recipientId, ids), recipientId, ids);
      for (const message of withdrawn)
        void announceWithdrawn(recipientId, message.id, "withdrawn", message.source);
      holdIfNothingReopensIt(recipientId);
      return withdrawn.length;
    },
    onChange(listener) {
      changeListeners.add(listener);
      return () => changeListeners.delete(listener);
    },
    onEnqueued(listener) {
      enqueuedListeners.add(listener);
      return () => enqueuedListeners.delete(listener);
    },
    onWithdrawn(listener) {
      withdrawnListeners.add(listener);
      return () => withdrawnListeners.delete(listener);
    },
    hasPending(recipientId, options) {
      const inbox = inboxes.get(recipientId);
      if (!inbox || inbox.phase === "held") return false;
      return inbox.messages.some((message) => {
        if (
          options?.includeNotifications === false &&
          message.source?.kind === "agent-notification"
        ) {
          return false;
        }
        if (
          options?.excludeNotificationFrom &&
          message.source?.kind === "agent-notification" &&
          options.excludeNotificationFrom.has(message.source.agentId)
        ) {
          return false;
        }
        return true;
      });
    },
    hasReadyFollowUp,
    notifyTurnEnded(recipientId) {
      const inbox = inboxes.get(recipientId);
      if (closed || !inbox || inbox.phase !== "waiting" || inbox.restoring) return;
      if (!isRunning(recipientId)) attempt(recipientId);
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
      let onChange: ((agentId: string) => void) | undefined;
      const checkpoint = new Promise<void>((resolve) => {
        const check = (agentId: string) => {
          if (agentId !== recipientId) return;
          if (dependencies.hasPendingPermission?.(recipientId) || isHeld(recipientId)) resolve();
        };
        unsubscribeCheckpoint = dependencies.subscribe?.(check);
        // A refused turn start holds the queue after the recipient's last state event.
        onChange = check;
        changeListeners.add(check);
        check(recipientId);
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
        if (onChange) changeListeners.delete(onChange);
      }
    },
    holdRecipient(recipientId) {
      const inbox = inboxes.get(recipientId);
      if (!inbox || !inbox.messages.length) return Promise.resolve(true);
      const pending = holdWrites.get(recipientId);
      if (pending && inbox.phase === "held" && inbox.messages.every((message) => message.held)) {
        return pending;
      }
      return hold(recipientId, inbox);
    },
    releaseHeld(recipientId) {
      return reopenHeld(recipientId, () => false);
    },
    close() {
      if (closing) return closing;
      closed = true;
      unsubscribe?.();
      unsubscribeStop?.();
      for (const [recipientId, inbox] of inboxes) {
        inbox.cancelTimer();
        clearCap(inbox);
        dependencies.onFollowUpCleared?.(recipientId);
      }
      closing = drain()
        .then(async () => {
          for (const recipientId of Array.from(unpersistedHolds)) {
            unpersistedHolds.delete(recipientId);
            const inbox = inboxes.get(recipientId);
            if (!inbox || inbox.phase !== "held" || !inbox.messages.some((m) => m.held)) continue;
            const ids = idsOf(inbox.messages);
            try {
              await store.markHeld(recipientId);
              if (dependencies.onHoldCleared) {
                await Promise.resolve(dependencies.onHoldCleared(recipientId, ids)).catch((error) =>
                  report(error, recipientId, ids),
                );
              }
            } catch (error) {
              report(error, recipientId, ids);
            }
          }
        })
        .finally(() => {
          for (const inbox of inboxes.values()) {
            for (const message of inbox.messages) releaseActiveLease(message);
          }
        });
      return closing;
    },
  };
}
