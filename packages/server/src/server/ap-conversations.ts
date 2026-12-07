import { z } from "zod";
import { AdmissionError } from "./paseo-admission.js";
export const AP_CONVERSATION_PROVIDER = "ap-custom";

export type ApConversationTransport = (
  suffix: string,
  signal: AbortSignal,
  payload?: object,
) => Promise<{ status: number | undefined; output: unknown }>;

const Id = z.string().min(1);
const Cursor = z.number().int().nonnegative();
const Definition = z.object({ definitionId: Id, model: Id, title: z.string().optional() });
const Conversation = z.object({ conversationId: Id, definitionId: Id, workspaceId: Id.optional() });
const Run = z.object({
  runId: Id,
  status: Id,
  revision: z.union([Id, z.number().int()]).optional(),
});
const Event = Run.omit({ status: true }).extend({
  seq: Cursor.positive(),
  type: z.enum(["user", "assistant", "run", "tool", "permission"]),
  id: Id,
  text: z.string().optional(),
  status: z.string().optional(),
  toolName: z.string().optional(),
  input: z.unknown().optional(),
  output: z.unknown().optional(),
});
const Page = z.object({ cursor: Cursor, events: z.array(Event) });
const Snapshot = Conversation.extend({
  ...Page.shape,
  snapshotCursor: Cursor,
  activeRunId: Id.optional(),
  runs: z.array(Run),
});
const Admission = z.object({ conversationId: Id, runId: Id });
const Accepted = z.object({ status: z.literal("accepted") });

export type ApConversation = z.infer<typeof Conversation>;
export type ApConversationEvent = z.infer<typeof Event>;
export type ApConversationSnapshot = z.infer<typeof Snapshot>;

function segment(value: string): string {
  if (!value || value === "." || value === "..")
    throw new Error("Invalid AP conversation identifier");
  return `/${encodeURIComponent(value)}`;
}

export class ApConversationError extends Error {
  constructor(readonly status: number | undefined) {
    let message = "AP conversation request failed";
    if (status === 409) message = "AP conversation operation conflicts with its current state";
    if (status === 404) message = "AP conversation or Run not found";
    super(message);
  }
}

export function isApConversationUnavailable(error: unknown): boolean {
  return (
    (error instanceof ApConversationError && error.status === 503) ||
    (error instanceof AdmissionError && error.code === "temporarily_unavailable")
  );
}

export class ApConversations {
  constructor(private readonly request: ApConversationTransport) {}
  private async read<T>(
    schema: z.ZodType<T>,
    signal: AbortSignal,
    suffix: string,
    status = 200,
    payload?: object,
  ): Promise<T> {
    const result = await this.request(suffix, signal, payload);
    signal.throwIfAborted();
    if (result.status !== status) throw new ApConversationError(result.status);
    return schema.parse(result.output);
  }

  async definitions(signal: AbortSignal) {
    return (await this.read(z.object({ definitions: z.array(Definition) }), signal, "/definitions"))
      .definitions;
  }

  async list(signal: AbortSignal) {
    return (await this.read(z.object({ conversations: z.array(Conversation) }), signal, ""))
      .conversations;
  }

  start(
    payload: { definitionId: string; input: string; messageId: string; workspaceId: string },
    signal: AbortSignal,
  ) {
    return this.read(Admission, signal, "", 202, payload);
  }

  async startRun(
    conversationId: string,
    payload: { input: string; messageId: string },
    signal: AbortSignal,
  ) {
    const result = await this.read(
      Admission,
      signal,
      `${segment(conversationId)}/runs`,
      202,
      payload,
    );
    if (result.conversationId !== conversationId)
      throw new Error("AP returned a different conversation");
    return result;
  }

  async head(conversationId: string, signal: AbortSignal): Promise<ApConversationSnapshot> {
    const snapshot = await this.read(Snapshot, signal, segment(conversationId));
    if (snapshot.conversationId !== conversationId)
      throw new Error("AP returned a different conversation");
    this.checkPage(snapshot, 0, snapshot.snapshotCursor);
    return snapshot;
  }

  async snapshot(conversationId: string, signal: AbortSignal): Promise<ApConversationSnapshot> {
    for (let retry = false; ; retry = true) {
      const snapshot = await this.head(conversationId, signal);
      try {
        while (snapshot.cursor < snapshot.snapshotCursor) {
          const page = await this.events(
            conversationId,
            snapshot.cursor,
            signal,
            snapshot.snapshotCursor,
          );
          snapshot.events.push(...page.events);
          snapshot.cursor = page.cursor;
        }
        return snapshot;
      } catch (error) {
        if (retry || !(error instanceof ApConversationError) || error.status !== 409) throw error;
      }
    }
  }

  async events(conversationId: string, after: number, signal: AbortSignal, through?: number) {
    const page = await this.read(
      Page,
      signal,
      `${segment(conversationId)}/events?after=${after}${through === undefined ? "" : `&through=${through}`}`,
    );
    this.checkPage(page, after, through);
    return page;
  }

  async steer(
    conversationId: string,
    runId: string,
    payload: { input: string; messageId: string },
    signal: AbortSignal,
  ) {
    await this.read(
      Accepted,
      signal,
      `${segment(conversationId)}/runs${segment(runId)}/steer`,
      200,
      payload,
    );
  }

  async cancel(conversationId: string, runId: string, messageId: string, signal: AbortSignal) {
    await this.read(
      Accepted,
      signal,
      `${segment(conversationId)}/runs${segment(runId)}/cancel`,
      200,
      { messageId },
    );
  }

  async permission(
    conversationId: string,
    runId: string,
    callId: string,
    payload: { messageId: string; decision: "allow" | "deny" },
    signal: AbortSignal,
  ) {
    await this.read(
      Accepted,
      signal,
      `${segment(conversationId)}/runs${segment(runId)}/permissions${segment(callId)}`,
      200,
      payload,
    );
  }

  private checkPage(page: z.infer<typeof Page>, after: number, through?: number) {
    let last = after;
    for (const event of page.events) {
      if (event.seq <= last) throw new Error("AP events are out of order");
      last = event.seq;
    }
    if (
      page.cursor !== last ||
      (through !== undefined && (last > through || (last === after && after < through)))
    ) {
      throw new Error("AP event cursor does not match the returned page");
    }
  }
}
