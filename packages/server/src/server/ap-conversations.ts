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
const Command = z.object({
  name: Id,
  description: z.string().optional(),
  argumentHint: z.string().optional(),
  kind: z.enum(["command", "skill"]).optional(),
});
const Definition = z.object({
  definitionId: Id,
  model: Id,
  title: z.string().optional(),
  thinkingLevel: Id.optional(),
  commands: z.array(Command).optional(),
});
const TokenCount = Cursor.optional();
const Usage = z.object({
  inputTokens: TokenCount,
  outputTokens: TokenCount,
  cacheReadTokens: TokenCount,
  cacheWriteTokens: TokenCount,
  contextWindowUsedTokens: TokenCount,
  contextWindowMaxTokens: TokenCount,
  thinkingLevel: Id.optional(),
});
const Conversation = z.object({ conversationId: Id, definitionId: Id, workspaceId: Id.optional() });
const Run = z.object({
  runId: Id,
  status: Id,
  revision: z.union([Id, z.number().int()]).optional(),
});
const Event = Run.omit({ status: true })
  .extend({
    seq: Cursor.positive(),
    type: z.enum(["user", "assistant", "run", "tool", "permission"]),
    id: Id,
    text: z.string().optional(),
    textDelta: z.string().optional(),
    status: z.string().optional(),
    toolName: z.string().optional(),
    input: z.unknown().optional(),
    output: z.unknown().optional(),
    usage: Usage.optional(),
  })
  .refine((event) => event.textDelta === undefined || event.type === "assistant", {
    message: "textDelta is only valid on assistant events",
  })
  .refine((event) => event.text === undefined || event.textDelta === undefined, {
    message: "AP event cannot carry both text and textDelta",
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

// Match the AP Run protocol at the start of the original, untrimmed input.
export function apRunCommand(
  input: string,
): "compact" | "skill" | "tool" | "custom-tool" | "mcp" | undefined {
  if (!/^\/(?:compact|skill|tool|mcp)(?=$|:|\s)/u.test(input)) return;
  if (input === "/compact") return "compact";
  const head = /^\S+/.exec(input)![0];
  const args = input.slice(head.length).trimStart();
  if (/^\/skill:[a-z0-9][a-z0-9._-]{0,62}$/.test(head)) return "skill";
  if (/^\/tool:[a-z][a-z0-9_]{0,63}$/.test(head) && args) {
    // Route save_result (and legacy save_report for older AP control planes) on the ordinary turn path.
    return head === "/tool:save_result" || head === "/tool:save_report" ? "tool" : "custom-tool";
  }
  if (/^\/mcp:mcp-[0-9a-f]{24}:[A-Za-z0-9_.-]{1,128}$/.test(head)) {
    if (!args) return "mcp";
    if (args.startsWith("{")) {
      try {
        JSON.parse(args);
        return "mcp";
      } catch (error) {
        if (!(error instanceof SyntaxError)) throw error;
      }
    }
  }
  throw new Error("Invalid AP command. Check the command name and its argument hint.");
}

function usesCommandTurns(input: string): boolean {
  const command = apRunCommand(input);
  return command === "mcp" || command === "custom-tool";
}

export class ApConversationError extends Error {
  constructor(
    readonly status: number | undefined,
    detail?: string,
  ) {
    super(detail ?? ApConversationError.messageForStatus(status));
  }

  private static messageForStatus(status: number | undefined) {
    switch (status) {
      case 400:
        return "AP conversation request was rejected as invalid";
      case 401:
      case 403:
        return "AP conversation request was not authorized";
      case 404:
        return "AP conversation or Run not found";
      case 409:
        return "AP conversation operation conflicts with its current state";
      case 503:
        return "AP conversations are temporarily unavailable";
      case undefined:
        return "No response from AP; the operation outcome is unknown";
      default:
        return `AP conversation request failed (HTTP ${status})`;
    }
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
    try {
      const result = await this.request(suffix, signal, payload);
      signal.throwIfAborted();
      if (result.status !== status) {
        const output = result.output;
        const code =
          typeof output === "object" && output !== null && "code" in output
            ? output.code
            : undefined;
        if (code === "worker_tool_policy_overrides_unavailable") {
          throw new ApConversationError(
            result.status,
            "Update this Worker to use the tool policies configured for this profile.",
          );
        }
        if (code === "run_command_not_selected") {
          throw new ApConversationError(
            result.status,
            "This AP command is not selected for the profile.",
          );
        }
        if (
          suffix.endsWith("/command-turns") &&
          ((result.status === 404 && code === undefined) ||
            result.status === 405 ||
            code === "worker_run_commands_unavailable")
        ) {
          throw new ApConversationError(
            result.status,
            "AP command unavailable on this Host. Check the conversation and update its AP control plane and Worker.",
          );
        }
        throw new ApConversationError(result.status);
      }
      const parsed = schema.safeParse(result.output);
      if (parsed.success) return parsed.data;
      if (payload !== undefined) throw new ApConversationError(undefined);
      throw parsed.error;
    } catch (error) {
      signal.throwIfAborted();
      // The transport could have lost the acknowledgement after AP committed
      // the operation. Do not imply rejection or switch to a different Run.
      if (
        payload !== undefined &&
        error instanceof AdmissionError &&
        error.code === "temporarily_unavailable"
      ) {
        throw new ApConversationError(undefined);
      }
      throw error;
    }
  }

  async definitions(signal: AbortSignal, definitionId?: string) {
    const query =
      definitionId === undefined
        ? "includeCommands=false"
        : `definitionId=${encodeURIComponent(definitionId)}`;
    const result = await this.read(
      z.object({ definitions: z.array(Definition) }),
      signal,
      `/definitions?${query}`,
    );
    return result.definitions;
  }

  async list(signal: AbortSignal) {
    return (await this.read(z.object({ conversations: z.array(Conversation) }), signal, ""))
      .conversations;
  }

  async start(
    payload: { definitionId: string; input: string; messageId: string; workspaceId: string },
    signal: AbortSignal,
  ) {
    const path = usesCommandTurns(payload.input) ? "/command-turns" : "";
    return this.read(Admission, signal, path, 202, payload);
  }

  async startRun(
    conversationId: string,
    payload: { input: string; messageId: string },
    signal: AbortSignal,
  ) {
    const result = await this.read(
      Admission,
      signal,
      `${segment(conversationId)}/${usesCommandTurns(payload.input) ? "command-turns" : "runs"}`,
      202,
      payload,
    );
    if (result.conversationId !== conversationId) throw new ApConversationError(undefined);
    return result;
  }

  async head(conversationId: string, signal: AbortSignal): Promise<ApConversationSnapshot> {
    const snapshot = await this.read(Snapshot, signal, `${segment(conversationId)}?delta=1`);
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

  async events(
    conversationId: string,
    after: number,
    signal: AbortSignal,
    through?: number,
    waitMs?: number,
  ) {
    const wait =
      through === undefined && waitMs !== undefined && Number.isFinite(waitMs)
        ? Math.trunc(waitMs)
        : 0;
    const page = await this.read(
      Page,
      signal,
      `${segment(conversationId)}/events?after=${after}${through === undefined ? "" : `&through=${through}`}&delta=1${wait > 0 ? `&waitMs=${wait}` : ""}`,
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
