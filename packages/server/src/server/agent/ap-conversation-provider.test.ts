import {
  AgentPermissionRequestPayloadSchema,
  SessionOutboundMessageSchema,
} from "@getpaseo/protocol/messages";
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

test.each([
  { arrival: "live", decision: "allow" },
  { arrival: "live", decision: "deny" },
  { arrival: "live", decision: undefined },
  { arrival: "snapshot", decision: "allow" },
  { arrival: "snapshot", decision: "deny" },
  { arrival: "snapshot", decision: undefined },
])("AP permission decision $decision via $arrival", async ({ arrival, decision }) => {
  const owner = new AbortController();
  const terminal: ApConversationEvent = {
    type: "run",
    id: pendingReport.runId,
    runId: pendingReport.runId,
    seq: 2,
    status: "failed",
  };
  const events = [terminal];
  if (decision) {
    events.push({
      ...pendingReport,
      seq: 3,
      status: "resolved",
      output: { decision, reason: decision === "deny" ? "expired" : "operator_decision" },
    });
  }
  const cursor = events.at(-1)!.seq;
  const initial = {
    conversationId: "conversation",
    definitionId: "reports",
    activeRunId: pendingReport.runId,
    cursor: 1,
    snapshotCursor: 1,
    runs: [],
    events: [pendingReport],
  };
  const snapshot = {
    ...initial,
    activeRunId: undefined,
    cursor,
    snapshotCursor: cursor,
    events: [pendingReport, ...events],
  };
  const api = new ApConversations(async (suffix) => {
    if (suffix === "/conversation") return { status: 200, output: snapshot };
    if (suffix === "/conversation/events?after=1") {
      if (arrival === "snapshot") return { status: 409, output: {} };
      return { status: 200, output: { cursor, events } };
    }
    expect(suffix).toBe(`/conversation/events?after=${cursor}`);
    return { status: 200, output: { cursor, events: [] } };
  });
  const logger = pino({ level: "silent" });
  const session = new ApConversationSession(api, initial, owner.signal, logger, () => {});
  const streamed: AgentStreamEvent[] = [];
  session.subscribe((event) => streamed.push(event));
  try {
    expect(session.getPendingPermissions()).toEqual([reportApproval]);
    await session.refresh(owner.signal);
    expect(session.getPendingPermissions()).toEqual([]);
    const resolved = streamed.filter((event) => event.type === "permission_resolved");
    if (decision) {
      const resolution =
        decision === "allow" ? { behavior: "allow" } : { behavior: "deny", message: "expired" };
      expect(resolved.map(serializeAgentStreamEvent)).toEqual([
        {
          type: "permission_resolved",
          provider: "ap-custom",
          requestId: reportApproval.id,
          resolution,
        },
      ]);
      const feed = {
        type: "agent_permission_resolved",
        payload: {
          agentId: "agent",
          requestId: reportApproval.id,
          resolution: resolved[0]?.resolution,
        },
      };
      expect(SessionOutboundMessageSchema.parse(feed)).toEqual({
        ...feed,
        payload: { ...feed.payload, resolution },
      });
    } else {
      expect(resolved).toEqual([]);
      const withdrawn = streamed.filter((event) => event.type === "provider_permission_withdrawn");
      expect(withdrawn).toEqual([
        {
          type: "provider_permission_withdrawn",
          provider: "ap-custom",
          requestId: reportApproval.id,
          turnId: pendingReport.runId,
        },
      ]);
      expect(withdrawn.map(serializeAgentStreamEvent)).toEqual([null]);
    }

    const reopened = new ApConversationSession(api, snapshot, owner.signal, logger, () => {});
    try {
      const replayed: AgentStreamEvent[] = [];
      reopened.subscribe((event) => replayed.push(event));
      await reopened.refresh(owner.signal);
      expect(reopened.getPendingPermissions()).toEqual([]);
      expect(replayed).toEqual([]);
    } finally {
      await reopened.close();
    }
  } finally {
    await session.close();
  }
});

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
