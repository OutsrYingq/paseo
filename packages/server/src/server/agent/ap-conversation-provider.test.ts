import { AgentPermissionRequestPayloadSchema } from "@getpaseo/protocol/messages";
import pino from "pino";
import { expect, test } from "vitest";
import { ApConversations, type ApConversationEvent } from "../ap-conversations.js";
import { serializeAgentStreamEvent } from "../messages.js";
import { ApConversationSession } from "./ap-conversation-provider.js";
import type { AgentStreamEvent } from "./agent-sdk-types.js";
import { AdmissionError } from "../paseo-admission.js";

const pendingReport: ApConversationEvent = {
  type: "permission",
  id: "call_request|fc_tool",
  runId: "run",
  seq: 1,
  status: "pending",
  toolName: "save_report",
  input: { name: "daily.md", size: 24, sha256: "digest", expiresAt: "2026-01-01T00:00:00Z" },
};

const reportApproval = {
  id: JSON.stringify([pendingReport.runId, pendingReport.id]),
  provider: "ap-custom",
  kind: "tool",
  name: "save_report",
  detail: { type: "unknown", input: pendingReport.input, output: null },
};

test.each(["snapshot", "live"] as const)(
  "a pending save_report becomes a wire approval via %s",
  async (arrival) => {
    const cursor = arrival === "snapshot" ? 1 : 0;
    const owner = new AbortController();
    const session = new ApConversationSession(
      new ApConversations(async (suffix) => ({
        status: 200,
        output: {
          cursor: 1,
          events: suffix === "/conversation/events?after=0" ? [pendingReport] : [],
        },
      })),
      {
        conversationId: "conversation",
        definitionId: "reports",
        activeRunId: pendingReport.runId,
        cursor,
        snapshotCursor: cursor,
        runs: [],
        events: arrival === "snapshot" ? [pendingReport] : [],
      },
      owner.signal,
      pino({ level: "silent" }),
      () => {},
    );
    const events: AgentStreamEvent[] = [];
    const unsubscribe = session.subscribe((event) => events.push(event));
    try {
      if (arrival === "live") {
        await session.refresh(owner.signal);
        const event = events.find((candidate) => candidate.type === "permission_requested");
        expect(event && serializeAgentStreamEvent(event)).toMatchObject({
          type: "permission_requested",
          request: reportApproval,
        });
      }
      const wirePermissions = JSON.parse(JSON.stringify(session.getPendingPermissions()));
      expect(AgentPermissionRequestPayloadSchema.array().parse(wirePermissions)).toEqual([
        reportApproval,
      ]);
    } finally {
      unsubscribe();
      await session.close();
    }
  },
);

test("AP usage-only updates do not create empty bubbles or advertise reasoning traces", async () => {
  const owner = new AbortController();
  const assistant = { type: "assistant", id: "answer", runId: "run" } as const;
  const first = {
    ...assistant,
    seq: 1,
    text: "",
    usage: { thinkingLevel: "high", contextWindowMaxTokens: 200_000 },
  };
  const session = new ApConversationSession(
    new ApConversations(async (suffix) => ({
      status: 200,
      output: {
        cursor: 4,
        events:
          suffix === "/conversation/events?after=1"
            ? [
                { ...assistant, seq: 2, text: "Hello" },
                { ...assistant, seq: 3, text: "Hello world" },
                {
                  ...assistant,
                  seq: 4,
                  text: "Hello world",
                  usage: {
                    inputTokens: 12,
                    outputTokens: 3,
                    cacheReadTokens: 4,
                    cacheWriteTokens: 5,
                    contextWindowUsedTokens: 15,
                    contextWindowMaxTokens: 200_000,
                  },
                },
              ]
            : [],
      },
    })),
    {
      conversationId: "conversation",
      definitionId: "reports",
      activeRunId: "run",
      cursor: 1,
      snapshotCursor: 1,
      runs: [],
      events: [first],
    },
    owner.signal,
    pino({ level: "silent" }),
    () => {},
  );
  const events: AgentStreamEvent[] = [];
  session.subscribe((event) => events.push(event));
  try {
    expect(session.capabilities.supportsReasoningStream).toBe(false);
    expect(await session.getRuntimeInfo()).toMatchObject({ thinkingOptionId: "high" });
    expect(await session.streamHistory().next()).toMatchObject({ done: true });
    expect(events).toContainEqual({
      type: "session_metrics_updated",
      provider: "ap-custom",
      metrics: [{ label: "Thinking effort", value: "high" }],
    });
    await session.refresh(owner.signal);
    expect(events.flatMap((event) => (event.type === "timeline" ? [event.item] : []))).toEqual([
      { type: "assistant_message", messageId: "answer", text: "Hello" },
      { type: "assistant_message", messageId: "answer", text: " world" },
    ]);
    expect(events).toContainEqual({
      type: "usage_updated",
      provider: "ap-custom",
      usage: {
        inputTokens: 12,
        outputTokens: 3,
        cachedInputTokens: 4,
        contextWindowUsedTokens: 15,
        contextWindowMaxTokens: 200_000,
      },
    });
  } finally {
    await session.close();
  }
});

test("AP control calls distinguish provider errors from ambiguous no-response outcomes", async () => {
  const signal = new AbortController().signal;
  const api = new ApConversations(async (suffix) => {
    if (suffix.endsWith("/steer")) return { status: 500, output: {} };
    throw new AdmissionError("temporarily_unavailable");
  });
  await expect(
    api.steer("conversation", "run", { input: "please adjust", messageId: "steer" }, signal),
  ).rejects.toThrow("HTTP 500");
  await expect(api.cancel("conversation", "run", "stop", signal)).rejects.toThrow(
    "operation outcome is unknown",
  );
});
