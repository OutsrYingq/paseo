import {
  AgentPermissionRequestPayloadSchema,
  AgentTimelineEntryPayloadSchema,
  SessionOutboundMessageSchema,
} from "@getpaseo/protocol/messages";
import pino from "pino";
import { expect, test, vi } from "vitest";
import { ApConversations, type ApConversationEvent } from "../ap-conversations.js";
import { serializeAgentStreamEvent } from "../messages.js";
import { ApConversationProvider, ApConversationSession } from "./ap-conversation-provider.js";
import type { AgentStreamEvent } from "./agent-sdk-types.js";
import { AdmissionError } from "../paseo-admission.js";

vi.mock("node:timers/promises", async (importOriginal) => ({
  ...(await importOriginal<typeof import("node:timers/promises")>()),
  setTimeout(ms: number, _value: undefined, { signal }: { signal: AbortSignal }) {
    const { promise, resolve, reject } = Promise.withResolvers<void>();
    const abort = () => {
      clearTimeout(timer);
      reject(signal.reason);
    };
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", abort);
      resolve();
    }, ms);
    if (signal.aborted) abort();
    else signal.addEventListener("abort", abort, { once: true });
    return promise;
  },
}));

test("AP composer effort follows the scoped definition on drafts and reopened conversations", async () => {
  const owner = new AbortController();
  const provider = new ApConversationProvider(
    new ApConversations(async (suffix) => {
      if (suffix === "/definitions?includeCommands=false") {
        return {
          status: 200,
          output: {
            definitions: [
              { definitionId: "quick", model: "same-model", thinkingLevel: "low" },
              { definitionId: "deep", model: "same-model", thinkingLevel: "high" },
              { definitionId: "unset", model: "same-model" },
            ],
          },
        };
      }
      expect(suffix).toBe("/conversation?delta=1");
      return {
        status: 200,
        output: {
          conversationId: "conversation",
          definitionId: "deep",
          cursor: 1,
          snapshotCursor: 1,
          events: [
            {
              type: "assistant",
              id: "answer",
              runId: "run",
              seq: 1,
              usage: { thinkingLevel: "low" },
            },
          ],
          runs: [],
        },
      };
    }),
    owner.signal,
    pino({ level: "silent" }),
  );
  const draft = (definitionId: string) =>
    provider.listControls({
      provider: "ap-custom",
      cwd: "/workspace",
      model: "same-model",
      thinkingOptionId: "client-override",
      providerOptions: { definitionId, apThinkingLevel: "client-override" },
    });
  await expect(draft("quick")).resolves.toMatchObject({
    controls: [{ label: "low", choices: [] }],
    options: { definitionId: "quick" },
  });
  await expect(draft("deep")).resolves.toMatchObject({
    controls: [{ label: "high", choices: [] }],
  });
  await expect(draft("unset")).resolves.toMatchObject({ controls: [] });
  await expect(provider.fetchCatalog({ scope: "global", force: false })).resolves.toEqual({
    models: [{ provider: "ap-custom", id: "same-model", label: "same-model" }],
    modes: [],
  });

  const session = await provider.resumeSession(
    { provider: "ap-custom", sessionId: "conversation" },
    { provider: "ap-custom", cwd: "/workspace", providerOptions: { definitionId: "quick" } },
  );
  try {
    expect(session.controls).toMatchObject([{ label: "high", choices: [] }]);
    expect(await session.getRuntimeInfo()).toMatchObject({
      model: "same-model",
      thinkingOptionId: "low",
    });
    await expect(session.setModel!("client-override")).rejects.toThrow("AP definitions own");
    await expect(session.setThinkingOption!("client-override")).rejects.toThrow(
      "AP definitions own",
    );
  } finally {
    await session.close();
    owner.abort();
  }
});

const pendingReport: ApConversationEvent = {
  type: "permission",
  id: "call_request|fc_tool",
  runId: "run",
  seq: 1,
  status: "pending",
  toolName: "save_result",
  input: { name: "daily.md", size: 24, sha256: "digest", expiresAt: "2026-01-01T00:00:00Z" },
};

const reportApproval = {
  id: JSON.stringify([pendingReport.runId, pendingReport.id]),
  provider: "ap-custom",
  kind: "tool",
  name: "save_result",
  detail: { type: "unknown", input: pendingReport.input, output: null },
};

test.each(["snapshot", "live"] as const)(
  "a pending save_result becomes a wire approval via %s",
  async (arrival) => {
    const cursor = arrival === "snapshot" ? 1 : 0;
    const owner = new AbortController();
    const session = new ApConversationSession(
      new ApConversations(async (suffix) => ({
        status: 200,
        output: {
          cursor: 1,
          events: suffix === "/conversation/events?after=0&delta=1" ? [pendingReport] : [],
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
    if (suffix === "/conversation?delta=1") return { status: 200, output: snapshot };
    if (suffix === "/conversation/events?after=1&delta=1") {
      if (arrival === "snapshot") return { status: 409, output: {} };
      return { status: 200, output: { cursor, events } };
    }
    expect(suffix).toBe(`/conversation/events?after=${cursor}&delta=1`);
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

test.each(["cancelled", "unknown"])(
  "AP tool rows survive live and history serialization when a Run ends as %s",
  async (runStatus) => {
    const owner = new AbortController();
    const logger = pino({ level: "silent" });
    const runId = "run";
    const initial = {
      conversationId: "conversation",
      definitionId: "reports",
      activeRunId: runId,
      cursor: 0,
      snapshotCursor: 0,
      runs: [],
      events: [],
    };
    const toolBase = { type: "tool" as const, runId, toolName: "save_result" };
    const tools = [
      { ...toolBase, seq: 1, id: "open", status: "running" },
      { ...toolBase, seq: 2, id: "done", status: "completed" },
      { ...toolBase, seq: 3, id: "broken", status: "failed", text: "Result failed" },
    ];
    const terminal = {
      seq: 4,
      runId,
      type: "run" as const,
      id: runId,
      status: runStatus,
      ...(runStatus === "unknown" ? { text: "mcp_result_unknown" } : {}),
    };
    let drained = false;
    const api = new ApConversations(async (suffix) => {
      if (suffix === "/conversation/events?after=0&delta=1")
        return { status: 200, output: { cursor: 3, events: tools } };
      if (suffix === "/conversation/events?after=3&delta=1")
        return {
          status: 200,
          output: drained ? { cursor: 4, events: [terminal] } : { cursor: 3, events: [] },
        };
      expect(suffix).toBe("/conversation/events?after=4&delta=1");
      return { status: 200, output: { cursor: 4, events: [] } };
    });
    const session = new ApConversationSession(api, initial, owner.signal, logger, () => {});
    const streamed: AgentStreamEvent[] = [];
    session.subscribe((event) => streamed.push(event));
    const expected = tools.map((tool) => ({
      type: "tool_call",
      name: "save_result",
      callId: tool.id,
      status: tool.status,
      detail: { type: "unknown", input: null, output: null },
      error: tool.text ?? null,
    }));
    try {
      await session.refresh(owner.signal);
      expect(
        streamed.filter((event) => event.type === "timeline").map(serializeAgentStreamEvent),
      ).toEqual(
        expected.map((item) => ({ type: "timeline", provider: "ap-custom", turnId: runId, item })),
      );
      expect(await Array.fromAsync(readHistoryItems(session))).toEqual(expected);

      const unresolvedTool =
        runStatus === "unknown"
          ? { type: "notification", level: "info", message: "save_result (open): result unknown" }
          : { ...expected[0], status: "failed", error: "Tool interrupted; result unknown" };
      const afterTerminal = [
        unresolvedTool,
        ...expected.slice(1),
        {
          type: "notification",
          level: runStatus === "unknown" ? "error" : "info",
          message:
            `AP Run ${runId} · ${runStatus}` +
            (runStatus === "unknown"
              ? " · MCP tool outcome unknown. Check the remote result before sending another command."
              : ""),
        },
      ];
      drained = true;
      await session.refresh(owner.signal);
      const replacement = streamed.find((event) => event.type === "provider_history_replaced");
      expect(
        replacement?.rows.map((row) =>
          serializeAgentStreamEvent({
            type: "timeline",
            provider: "ap-custom",
            ...row,
          }),
        ),
      ).toEqual(
        afterTerminal.map((item) => ({
          type: "timeline",
          provider: "ap-custom",
          turnId: runId,
          item,
        })),
      );

      // A reconnect can learn the terminal status from the snapshot's Run summary.
      const reopened = new ApConversationSession(
        api,
        {
          ...initial,
          activeRunId: undefined,
          cursor: 4,
          snapshotCursor: 4,
          events: runStatus === "unknown" ? [...tools, terminal] : tools,
          runs: [{ runId, status: terminal.status }],
        },
        owner.signal,
        logger,
        () => {},
      );
      try {
        expect(await Array.fromAsync(readHistoryItems(reopened))).toEqual(afterTerminal);
      } finally {
        await reopened.close();
      }
    } finally {
      await session.close();
    }
  },
);

// Observed over mTLS from the Linux resident Worker MCP image probe.
const disconnectedMcp = {
  runId: "c661da8a-acfa-4ad0-a2ca-af53f83994f5",
  revision: 1,
  status: "unknown",
  failure: "mcp_result_unknown",
  events: [
    {
      seq: 1,
      runId: "c661da8a-acfa-4ad0-a2ca-af53f83994f5",
      type: "tool",
      id: "mcp:c661da8a-acfa-4ad0-a2ca-af53f83994f5",
      status: "running",
      toolName: "disconnect",
    },
  ],
};
const rejectedMcp = {
  runId: "0db811ad-b4d4-4044-91f3-2adc1c10be60",
  revision: 1,
  status: "failed",
  failure: "mcp_call_failed",
  events: [
    {
      seq: 1,
      runId: "0db811ad-b4d4-4044-91f3-2adc1c10be60",
      type: "tool",
      id: "mcp:0db811ad-b4d4-4044-91f3-2adc1c10be60",
      status: "running",
      toolName: "reject",
    },
    {
      seq: 2,
      runId: "0db811ad-b4d4-4044-91f3-2adc1c10be60",
      type: "tool",
      id: "mcp:0db811ad-b4d4-4044-91f3-2adc1c10be60",
      status: "failed",
      toolName: "reject",
      output: { failure: "mcp_call_failed" },
    },
  ],
};

test.each([
  {
    observation: disconnectedMcp,
    tool: {
      type: "notification",
      level: "info",
      message: `disconnect (mcp:${disconnectedMcp.runId}): result unknown`,
    },
    message: "MCP tool outcome unknown. Check the remote result before sending another command.",
  },
  {
    observation: rejectedMcp,
    tool: {
      type: "tool_call",
      callId: `mcp:${rejectedMcp.runId}`,
      name: "reject",
      status: "failed",
      detail: { type: "unknown", input: null, output: { failure: "mcp_call_failed" } },
      error: "Tool failed",
    },
    message: "mcp_call_failed",
  },
])(
  "captured MCP $observation.status outcome agrees live and after reconnect",
  async ({ observation: { runId, revision, status, failure, events }, tool, message }) => {
    const owner = new AbortController();
    const logger = pino({ level: "silent" });
    // CP appends a terminal Run event after persisting the observed Worker events.
    const cursor = events.length + 1;
    const terminal = {
      type: "run",
      id: runId,
      seq: cursor,
      runId,
      revision,
      status,
      text: failure,
    };
    const initial = {
      conversationId: "conversation",
      definitionId: "mcp",
      activeRunId: runId,
      cursor: 0,
      snapshotCursor: 0,
      runs: [],
      events: [],
    };
    const recovered = {
      ...initial,
      activeRunId: undefined,
      cursor,
      snapshotCursor: cursor,
      runs: [{ runId, revision, status }],
      events: [...events, terminal],
    };
    let ended = false;
    const api = new ApConversations(async (suffix) => {
      if (suffix === "/conversation?delta=1") return { status: 200, output: recovered };
      if (suffix === "/conversation/events?after=0&delta=1")
        return { status: 200, output: { cursor: 1, events: events.slice(0, 1) } };
      if (ended && suffix === "/conversation/events?after=1&delta=1")
        return { status: 200, output: { cursor, events: [...events.slice(1), terminal] } };
      return { status: 200, output: { cursor: ended ? cursor : 1, events: [] } };
    });
    const live = new ApConversationSession(api, initial, owner.signal, logger, () => {});
    const streamed: AgentStreamEvent[] = [];
    live.subscribe((event) => streamed.push(event));
    const expected = [
      tool,
      {
        type: "notification",
        level: "error",
        message: `AP Run ${runId} · ${status} · revision ${revision} · ${message}`,
      },
    ];
    try {
      await live.refresh(owner.signal);
      ended = true;
      await live.refresh(owner.signal);
      const replacement = streamed.find((event) => event.type === "provider_history_replaced");
      expect(
        replacement?.rows.map((row) =>
          serializeAgentStreamEvent({ type: "timeline", provider: "ap-custom", ...row }),
        ),
      ).toEqual(
        expected.map((item) => ({ type: "timeline", provider: "ap-custom", turnId: runId, item })),
      );

      const reopened = new ApConversationSession(
        api,
        await api.snapshot("conversation", owner.signal),
        owner.signal,
        logger,
        () => {},
      );
      try {
        expect(await Array.fromAsync(readHistoryItems(reopened))).toEqual(expected);
      } finally {
        await reopened.close();
      }
    } finally {
      await live.close();
    }
  },
);

async function* readHistoryItems(session: ApConversationSession) {
  let index = 0;
  for await (const event of session.streamHistory()) {
    if (event.type !== "timeline") continue;
    const row = AgentTimelineEntryPayloadSchema.parse(
      JSON.parse(
        JSON.stringify({
          provider: event.provider,
          item: event.item,
          turnId: event.turnId,
          timestamp: "2026-01-01T00:00:00Z",
          seqStart: index,
          seqEnd: index,
          sourceSeqRanges: [{ startSeq: index, endSeq: index }],
          collapsed: [],
        }),
      ),
    );
    yield row.item;
    index++;
  }
}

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
          suffix === "/conversation/events?after=1&delta=1"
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
    expect(session.controls).toEqual([]);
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

test("idle AP follow polls less often and returns to the active cadence after an external turn", async () => {
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
  const owner = new AbortController();
  const calls: string[] = [];
  const events: AgentStreamEvent[] = [];
  let pendingRun = false;
  const session = new ApConversationSession(
    new ApConversations(async (suffix) => {
      calls.push(suffix);
      if (pendingRun && suffix === "/conversation/events?after=0&delta=1") {
        return {
          status: 200,
          output: {
            cursor: 1,
            events: [{ type: "run", id: "run", runId: "run", seq: 1, status: "running" }],
          },
        };
      }
      return { status: 200, output: { cursor: pendingRun ? 1 : 0, events: [] } };
    }),
    {
      conversationId: "conversation",
      definitionId: "reports",
      cursor: 0,
      snapshotCursor: 0,
      runs: [],
      events: [],
    },
    owner.signal,
    pino({ enabled: false }),
    () => {},
  );
  session.subscribe((event) => events.push(event));
  const follow = session.follow(owner.signal);
  try {
    await vi.advanceTimersByTimeAsync(0);
    await vi.advanceTimersByTimeAsync(2_999);
    expect(calls).toHaveLength(1);
    pendingRun = true;
    await vi.advanceTimersByTimeAsync(1);
    expect(events).toContainEqual({ type: "turn_started", provider: "ap-custom", turnId: "run" });
    const afterCatchup = calls.length;
    await vi.advanceTimersByTimeAsync(750);
    expect(calls[0]).toBe("/conversation/events?after=0&delta=1");
    expect(calls.slice(afterCatchup)).toEqual(["/conversation/events?after=1&delta=1&waitMs=4000"]);
  } finally {
    owner.abort();
    await follow;
    await session.close();
    vi.useRealTimers();
  }
});

test("staggered followers on the same AP session share one observation loop", async () => {
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
  const host = new AbortController();
  const followerA = new AbortController();
  const followerB = new AbortController();
  const calls: string[] = [];
  const session = new ApConversationSession(
    new ApConversations(async (suffix) => {
      calls.push(suffix);
      return { status: 200, output: { cursor: 0, events: [] } };
    }),
    {
      conversationId: "conversation",
      definitionId: "reports",
      activeRunId: "run",
      cursor: 0,
      snapshotCursor: 0,
      runs: [],
      events: [],
    },
    host.signal,
    pino({ enabled: false }),
    () => {},
  );
  const followA = session.follow(followerA.signal);
  let followB: Promise<void> | undefined;
  try {
    await vi.advanceTimersByTimeAsync(0);
    expect(calls).toHaveLength(1);

    // Second follower attaches mid-interval and must reuse the existing loop.
    await vi.advanceTimersByTimeAsync(300);
    followB = session.follow(followerB.signal);
    await vi.advanceTimersByTimeAsync(0);
    expect(calls).toHaveLength(1);

    await vi.advanceTimersByTimeAsync(450);
    expect(calls).toHaveLength(2);
    await vi.advanceTimersByTimeAsync(750);
    expect(calls).toHaveLength(3);

    // Detaching follower A must not stop follower B's polling.
    followerA.abort();
    await followA;
    await vi.advanceTimersByTimeAsync(750);
    expect(calls).toHaveLength(4);
  } finally {
    followerA.abort();
    followerB.abort();
    await Promise.all([followA, followB]);
    await session.close();
    vi.useRealTimers();
  }
});

test("follower A disconnecting mid-refresh does not abort follower B's shared refresh", async () => {
  const host = new AbortController();
  const callerA = new AbortController();
  const callerB = new AbortController();
  const firstPage = Promise.withResolvers<{ status: number; output: unknown }>();
  const signals: AbortSignal[] = [];
  let calls = 0;
  const session = new ApConversationSession(
    new ApConversations(async (suffix, signal) => {
      calls++;
      signals.push(signal);
      if (calls === 1) return firstPage.promise;
      expect(suffix).toBe("/conversation/events?after=1&delta=1");
      return { status: 200, output: { cursor: 1, events: [] } };
    }),
    {
      conversationId: "conversation",
      definitionId: "reports",
      activeRunId: "run",
      cursor: 0,
      snapshotCursor: 0,
      runs: [],
      events: [],
    },
    host.signal,
    pino({ enabled: false }),
    () => {},
  );
  const streamed: AgentStreamEvent[] = [];
  session.subscribe((event) => streamed.push(event));
  try {
    const refreshA = session.refresh(callerA.signal);
    const refreshB = session.refresh(callerB.signal);
    expect(calls).toBe(1);

    callerA.abort(new Error("caller A disconnected"));
    await expect(refreshA).rejects.toThrow("caller A disconnected");
    expect(signals[0]?.aborted).toBe(false);

    firstPage.resolve({
      status: 200,
      output: {
        cursor: 1,
        events: [{ type: "assistant", id: "msg-1", runId: "run", seq: 1, text: "Hello" }],
      },
    });
    await expect(refreshB).resolves.toBeUndefined();
    expect(streamed).toContainEqual({
      type: "timeline",
      provider: "ap-custom",
      turnId: "run",
      item: { type: "assistant_message", messageId: "msg-1", text: "Hello" },
    });

    // Also verify follow(): follower A detaching mid-refresh leaves follower B's loop & refresh intact.
    const secondPage = Promise.withResolvers<{ status: number; output: unknown }>();
    const followerA = new AbortController();
    const followerB = new AbortController();
    const followSession = new ApConversationSession(
      new ApConversations(async (suffix, signal) => {
        signals.push(signal);
        if (suffix === "/conversation/events?after=0&delta=1&waitMs=4000")
          return secondPage.promise;
        return { status: 200, output: { cursor: 1, events: [] } };
      }),
      {
        conversationId: "conversation",
        definitionId: "reports",
        activeRunId: "run",
        cursor: 0,
        snapshotCursor: 0,
        runs: [],
        events: [],
      },
      host.signal,
      pino({ enabled: false }),
      () => {},
    );
    const followEvents: AgentStreamEvent[] = [];
    followSession.subscribe((event) => followEvents.push(event));
    const followA = followSession.follow(followerA.signal);
    const followB = followSession.follow(followerB.signal);
    try {
      followerA.abort();
      await followA;
      expect(signals.at(-1)?.aborted).toBe(false);

      secondPage.resolve({
        status: 200,
        output: {
          cursor: 1,
          events: [{ type: "assistant", id: "msg-2", runId: "run", seq: 1, text: "World" }],
        },
      });
      await expect
        .poll(() =>
          followEvents.some(
            (event) =>
              event.type === "timeline" &&
              event.item.type === "assistant_message" &&
              event.item.text === "World",
          ),
        )
        .toBe(true);
    } finally {
      followerB.abort();
      await followB;
      await followSession.close();
    }
  } finally {
    await session.close();
  }
});

test("polling stops after the last follower leaves and rapid re-subscribe does not spawn parallel loops", async () => {
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
  const host = new AbortController();
  const followerA = new AbortController();
  const followerB = new AbortController();
  const calls: string[] = [];
  const session = new ApConversationSession(
    new ApConversations(async (suffix) => {
      calls.push(suffix);
      return { status: 200, output: { cursor: 0, events: [] } };
    }),
    {
      conversationId: "conversation",
      definitionId: "reports",
      activeRunId: "run",
      cursor: 0,
      snapshotCursor: 0,
      runs: [],
      events: [],
    },
    host.signal,
    pino({ enabled: false }),
    () => {},
  );
  const followA = session.follow(followerA.signal);
  let followB: Promise<void> | undefined;
  try {
    await vi.advanceTimersByTimeAsync(0);
    expect(calls).toHaveLength(1);

    // Abort last follower and synchronously attach a new follower before the prior loop settles.
    followerA.abort();
    followB = session.follow(followerB.signal);
    await followA;
    await vi.advanceTimersByTimeAsync(0);
    expect(calls).toHaveLength(2);

    // Only one loop should be ticking at 750ms cadence.
    await vi.advanceTimersByTimeAsync(750);
    expect(calls).toHaveLength(3);
    await vi.advanceTimersByTimeAsync(750);
    expect(calls).toHaveLength(4);

    // Once the last follower leaves, polling stops completely.
    followerB.abort();
    await followB;
    await vi.advanceTimersByTimeAsync(60_000);
    expect(calls).toHaveLength(4);
  } finally {
    followerA.abort();
    followerB.abort();
    await Promise.all([followA, followB]);
    await session.close();
    vi.useRealTimers();
  }
});

test("resumeSession replacing an existing session stops the old observer and protects the new session", async () => {
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
  const host = new AbortController();
  const owner1 = new AbortController();
  const owner2 = new AbortController();
  let eventPolls = 0;
  let deliverDelta = false;
  const provider = new ApConversationProvider(
    new ApConversations(async (suffix) => {
      if (suffix === "/definitions?includeCommands=false") {
        return { status: 200, output: { definitions: [] } };
      }
      if (suffix === "/conversation?delta=1") {
        return {
          status: 200,
          output: {
            conversationId: "conversation",
            definitionId: "reports",
            activeRunId: "run",
            cursor: 0,
            snapshotCursor: 0,
            runs: [],
            events: [],
          },
        };
      }
      eventPolls++;
      if (deliverDelta && suffix === "/conversation/events?after=0&delta=1&waitMs=4000") {
        return {
          status: 200,
          output: {
            cursor: 1,
            events: [{ type: "assistant", id: "msg-1", runId: "run", seq: 1, text: "fresh" }],
          },
        };
      }
      return { status: 200, output: { cursor: deliverDelta ? 1 : 0, events: [] } };
    }),
    host.signal,
    pino({ enabled: false }),
  );
  const handle = { provider: "ap-custom", sessionId: "conversation" };
  const config = { provider: "ap-custom", cwd: "/workspace" };
  const session1 = (await provider.resumeSession(handle, config)) as ApConversationSession;
  const events1: AgentStreamEvent[] = [];
  session1.subscribe((event) => events1.push(event));
  const follow1 = session1.follow(owner1.signal);
  let session2: ApConversationSession | undefined;
  let follow2: Promise<void> | undefined;
  try {
    await vi.advanceTimersByTimeAsync(0);
    expect(eventPolls).toBe(1);

    // Replacing the session must close session1 and stop its observer.
    session2 = (await provider.resumeSession(handle, config)) as ApConversationSession;
    await follow1;
    expect(provider.get("conversation")).toBe(session2);

    const events2: AgentStreamEvent[] = [];
    session2.subscribe((event) => events2.push(event));
    follow2 = session2.follow(owner2.signal);
    await vi.advanceTimersByTimeAsync(0);
    const pollsAfterStart = eventPolls;

    // Late cleanup from the old follower/session must not affect session2.
    owner1.abort();
    await session1.close();
    expect(provider.get("conversation")).toBe(session2);

    deliverDelta = true;
    await vi.advanceTimersByTimeAsync(750);
    // Session2 polled once (events?after=0 -> delta, then events?after=1 -> empty); session1 stayed stopped.
    expect(eventPolls).toBe(pollsAfterStart + 2);
    expect(events1.filter((event) => event.type === "timeline")).toEqual([]);
    expect(events2).toContainEqual({
      type: "timeline",
      provider: "ap-custom",
      turnId: "run",
      item: { type: "assistant_message", messageId: "msg-1", text: "fresh" },
    });
  } finally {
    owner1.abort();
    owner2.abort();
    await Promise.all([follow1, follow2]);
    await session2?.close();
    await session1.close();
    vi.useRealTimers();
  }
});

test("AP follow backs off exponentially on consecutive 503 errors and resets on 200 recovery", async () => {
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
  const owner = new AbortController();
  let calls = 0;
  let fail = true;
  const session = new ApConversationSession(
    new ApConversations(async () => {
      calls++;
      if (fail) return { status: 503, output: {} };
      return { status: 200, output: { cursor: 0, events: [] } };
    }),
    {
      conversationId: "conversation",
      definitionId: "reports",
      activeRunId: "run",
      cursor: 0,
      snapshotCursor: 0,
      runs: [],
      events: [],
    },
    owner.signal,
    pino({ enabled: false }),
    () => {},
  );
  const follow = session.follow(owner.signal);
  try {
    await vi.advanceTimersByTimeAsync(0);
    expect(calls).toBe(1);

    for (const [expectedDelay, expectedCalls] of [
      [750, 2],
      [1_500, 3],
      [3_000, 4],
      [6_000, 5],
      [10_000, 6],
      [10_000, 7],
    ] as const) {
      await vi.advanceTimersByTimeAsync(expectedDelay - 1);
      expect(calls).toBe(expectedCalls - 1);
      if (expectedCalls === 7) fail = false;
      await vi.advanceTimersByTimeAsync(1);
      expect(calls).toBe(expectedCalls);
    }

    // Recovered on call 7: immediately resumes active 750ms cadence.
    await vi.advanceTimersByTimeAsync(749);
    expect(calls).toBe(7);
    fail = true;
    await vi.advanceTimersByTimeAsync(1);
    expect(calls).toBe(8);

    // Subsequent failure starts fresh at 750ms rather than 10_000ms.
    await vi.advanceTimersByTimeAsync(749);
    expect(calls).toBe(8);
    await vi.advanceTimersByTimeAsync(1);
    expect(calls).toBe(9);
  } finally {
    owner.abort();
    await follow;
    await session.close();
    vi.useRealTimers();
  }
});

test("last follower leaving during an in-flight non-empty page stops further pagination while explicit refresh still drains all pages", async () => {
  const host = new AbortController();
  const followerA = new AbortController();
  const followerB = new AbortController();
  const requestedAfter: string[] = [];
  const firstStarted = Promise.withResolvers<AbortSignal>();
  const releaseFirstPage = Promise.withResolvers<void>();

  const session = new ApConversationSession(
    new ApConversations(async (path, signal) => {
      const after = new URL(path, "https://ap.invalid").searchParams.get("after") ?? "";
      requestedAfter.push(after);
      if (after === "0") {
        if (requestedAfter.length === 1) {
          firstStarted.resolve(signal);
          await releaseFirstPage.promise;
        }
        return {
          status: 200,
          output: {
            cursor: 1,
            events: [{ type: "assistant", id: "m1", runId: "run", seq: 1, text: "page-1" }],
          },
        };
      }
      if (after === "1") {
        return {
          status: 200,
          output: {
            cursor: 2,
            events: [{ type: "assistant", id: "m2", runId: "run", seq: 2, text: "page-2" }],
          },
        };
      }
      if (after === "2") {
        return {
          status: 200,
          output: {
            cursor: 3,
            events: [{ type: "assistant", id: "m3", runId: "run", seq: 3, text: "page-3" }],
          },
        };
      }
      return { status: 200, output: { cursor: 3, events: [] } };
    }),
    {
      conversationId: "conversation",
      definitionId: "reports",
      activeRunId: "run",
      cursor: 0,
      snapshotCursor: 0,
      runs: [],
      events: [],
    },
    host.signal,
    pino({ enabled: false }),
    () => {},
  );
  const delivered: string[] = [];
  session.subscribe((event) => {
    if (event.type === "timeline" && event.item.type === "assistant_message") {
      delivered.push(event.item.text);
    }
  });
  try {
    const followA = session.follow(followerA.signal);
    const firstSignal = await firstStarted.promise;
    expect(requestedAfter).toEqual(["0"]);

    // Last follower leaves while page 1 is still in-flight: in-flight signal aborts immediately.
    followerA.abort();
    await followA;
    expect(firstSignal.aborted).toBe(true);

    // Even if the transport resolves page 1 after abort, the cancelled response is discarded
    // and no follow-up request for after=1 is issued while nobody is waiting.
    releaseFirstPage.resolve();
    await new Promise((r) => setTimeout(r, 20));
    expect(requestedAfter).toEqual(["0"]);
    expect(delivered).toEqual([]);

    // Standalone explicit refresh() with 0 followers still drains all pages cleanly from cursor 0.
    await session.refresh();
    expect(requestedAfter).toEqual(["0", "0", "1", "2", "3"]);
    expect(delivered).toEqual(["page-1", "page-2", "page-3"]);

    // Re-subscribing resumes cleanly from cursor 3 with no missed or duplicate messages.
    const followB = session.follow(followerB.signal);
    await new Promise((r) => setTimeout(r, 20));
    followerB.abort();
    await followB;
    expect(requestedAfter.slice(5)).toEqual(["3"]);
    expect(delivered).toEqual(["page-1", "page-2", "page-3"]);
  } finally {
    releaseFirstPage.resolve();
    followerA.abort();
    followerB.abort();
    host.abort();
    await session.close();
  }
});

test("AP snapshot and event requests negotiate delta=1 and reject malformed textDelta payloads", async () => {
  const signal = new AbortController().signal;
  const seen: string[] = [];
  const api = new ApConversations(async (suffix) => {
    seen.push(suffix);
    if (suffix === "/conversation?delta=1") {
      return {
        status: 200,
        output: {
          conversationId: "conversation",
          definitionId: "reports",
          cursor: 1,
          snapshotCursor: 2,
          runs: [],
          events: [{ type: "assistant", id: "answer", runId: "run", seq: 1, text: "Hello" }],
        },
      };
    }
    if (suffix === "/conversation/events?after=1&through=2&delta=1") {
      return {
        status: 200,
        output: {
          cursor: 2,
          events: [{ type: "assistant", id: "answer", runId: "run", seq: 2, textDelta: " world" }],
        },
      };
    }
    return {
      status: 200,
      output: {
        cursor: 3,
        events: [{ type: "assistant", id: "answer", runId: "run", seq: 3, textDelta: "!" }],
      },
    };
  });

  const snapshot = await api.snapshot("conversation", signal);
  const page = await api.events("conversation", 2, signal);
  expect(seen).toEqual([
    "/conversation?delta=1",
    "/conversation/events?after=1&through=2&delta=1",
    "/conversation/events?after=2&delta=1",
  ]);
  expect(
    snapshot.events.map((event) => ({ text: event.text, textDelta: event.textDelta })),
  ).toEqual([
    { text: "Hello", textDelta: undefined },
    { text: undefined, textDelta: " world" },
  ]);
  expect(page.events[0]?.textDelta).toBe("!");

  const invalidEvents = [
    { type: "assistant", id: "answer", runId: "run", seq: 1, text: "Hello", textDelta: " world" },
    { type: "user", id: "u1", runId: "run", seq: 1, textDelta: "nope" },
    { type: "run", id: "run", runId: "run", seq: 1, status: "running", textDelta: "nope" },
    { type: "tool", id: "t1", runId: "run", seq: 1, status: "running", textDelta: "nope" },
    { type: "permission", id: "p1", runId: "run", seq: 1, status: "pending", textDelta: "nope" },
  ];
  for (const invalid of invalidEvents) {
    const rejecting = new ApConversations(async () => ({
      status: 200,
      output: { cursor: 1, events: [invalid] },
    }));
    await expect(rejecting.events("conversation", 0, signal)).rejects.toThrow();
  }
});

test("AP assistant textDelta streams incrementally, finalizes usage without replacement, and recovers via snapshot", async () => {
  const owner = new AbortController();
  const logger = pino({ level: "silent" });
  const assistant = { type: "assistant", id: "answer", runId: "run" } as const;
  let triggerConflict = false;
  const fullSnapshot = {
    conversationId: "conversation",
    definitionId: "reports",
    activeRunId: "run",
    cursor: 5,
    snapshotCursor: 5,
    runs: [],
    events: [
      { ...assistant, seq: 1, textDelta: "", usage: { thinkingLevel: "medium" } },
      { ...assistant, seq: 2, text: "Hello" },
      { ...assistant, seq: 3, textDelta: " world" },
      { ...assistant, seq: 4, textDelta: "!" },
      {
        ...assistant,
        seq: 5,
        textDelta: "",
        usage: {
          inputTokens: 20,
          outputTokens: 6,
          cacheReadTokens: 4,
          cacheWriteTokens: 2,
          contextWindowUsedTokens: 26,
          contextWindowMaxTokens: 200_000,
          thinkingLevel: "high",
        },
      },
    ],
  };

  const api = new ApConversations(async (suffix) => {
    if (suffix === "/conversation?delta=1") {
      return { status: 200, output: fullSnapshot };
    }
    if (suffix === "/conversation/events?after=0&delta=1") {
      return { status: 200, output: { cursor: 5, events: fullSnapshot.events } };
    }
    if (suffix === "/conversation/events?after=5&delta=1") {
      if (triggerConflict) {
        triggerConflict = false;
        return { status: 409, output: {} };
      }
      return { status: 200, output: { cursor: 5, events: [] } };
    }
    throw new Error(`Unexpected suffix: ${suffix}`);
  });

  const session = new ApConversationSession(
    api,
    {
      conversationId: "conversation",
      definitionId: "reports",
      activeRunId: "run",
      cursor: 0,
      snapshotCursor: 0,
      runs: [],
      events: [],
    },
    owner.signal,
    logger,
    () => {},
  );
  const streamed: AgentStreamEvent[] = [];
  session.subscribe((event) => streamed.push(event));
  try {
    await session.refresh(owner.signal);
    expect(streamed.some((event) => event.type === "provider_history_replaced")).toBe(false);
    expect(streamed.flatMap((event) => (event.type === "timeline" ? [event.item] : []))).toEqual([
      { type: "assistant_message", messageId: "answer", text: "Hello" },
      { type: "assistant_message", messageId: "answer", text: " world" },
      { type: "assistant_message", messageId: "answer", text: "!" },
    ]);
    expect(await Array.fromAsync(readHistoryItems(session))).toEqual([
      { type: "assistant_message", messageId: "answer", text: "Hello world!" },
    ]);
    expect(await session.getRuntimeInfo()).toMatchObject({ thinkingOptionId: "high" });
    expect(streamed).toContainEqual({
      type: "usage_updated",
      provider: "ap-custom",
      usage: {
        inputTokens: 20,
        outputTokens: 6,
        cachedInputTokens: 4,
        contextWindowUsedTokens: 26,
        contextWindowMaxTokens: 200_000,
      },
    });

    // Verify 409 re-snapshot recovery reconstructs full concatenated text from text + textDelta chunks.
    triggerConflict = true;
    await session.refresh(owner.signal);
    const replacement = streamed.find((event) => event.type === "provider_history_replaced");
    expect(replacement?.rows).toEqual([
      {
        turnId: "run",
        item: { type: "assistant_message", messageId: "answer", text: "Hello world!" },
      },
    ]);
    expect(await Array.fromAsync(readHistoryItems(session))).toEqual([
      { type: "assistant_message", messageId: "answer", text: "Hello world!" },
    ]);

    // Verify loading a snapshot containing text + textDelta chunks directly.
    const reopened = new ApConversationSession(
      api,
      await api.snapshot("conversation", owner.signal),
      owner.signal,
      logger,
      () => {},
    );
    try {
      expect(await Array.fromAsync(readHistoryItems(reopened))).toEqual([
        { type: "assistant_message", messageId: "answer", text: "Hello world!" },
      ]);
      expect(await reopened.getRuntimeInfo()).toMatchObject({ thinkingOptionId: "high" });
    } finally {
      await reopened.close();
    }
  } finally {
    await session.close();
  }
});

test("ApConversations.events appends waitMs only for positive waits without through, never on snapshot backfill or refresh", async () => {
  const signal = new AbortController().signal;
  const seen: string[] = [];
  const api = new ApConversations(async (suffix) => {
    seen.push(suffix);
    if (suffix === "/conversation?delta=1") {
      return {
        status: 200,
        output: {
          conversationId: "conversation",
          definitionId: "reports",
          cursor: 1,
          snapshotCursor: 2,
          runs: [],
          events: [{ type: "assistant", id: "a", runId: "run", seq: 1, text: "hi" }],
        },
      };
    }
    if (suffix === "/conversation/events?after=1&through=2&delta=1") {
      return {
        status: 200,
        output: {
          cursor: 2,
          events: [{ type: "assistant", id: "a", runId: "run", seq: 2, textDelta: "!" }],
        },
      };
    }
    return { status: 200, output: { cursor: 2, events: [] } };
  });

  await api.snapshot("conversation", signal);
  await api.events("conversation", 2, signal);
  await api.events("conversation", 2, signal, undefined, 0);
  await api.events("conversation", 2, signal, undefined, -100);
  await api.events("conversation", 2, signal, undefined, 0.9);
  await api.events("conversation", 2, signal, undefined, Number.NaN);
  await api.events("conversation", 2, signal, 2, 4_000);
  await api.events("conversation", 2, signal, undefined, 4_000.8);

  expect(seen).toEqual([
    "/conversation?delta=1",
    "/conversation/events?after=1&through=2&delta=1",
    "/conversation/events?after=2&delta=1",
    "/conversation/events?after=2&delta=1",
    "/conversation/events?after=2&delta=1",
    "/conversation/events?after=2&delta=1",
    "/conversation/events?after=2&delta=1",
    "/conversation/events?after=2&through=2&delta=1",
    "/conversation/events?after=2&delta=1&waitMs=4000",
  ]);
});

test("active follow long-polls with 4s waitMs, loops immediately after >=750ms or events, and prevents older-CP 0ms tight-loop spin", async () => {
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
  const owner = new AbortController();
  const seen: string[] = [];
  let mode: "fast-empty" | "slow-empty" | "clamped-empty" | "event" = "fast-empty";
  let seq = 0;

  const session = new ApConversationSession(
    new ApConversations(async (suffix, signal) => {
      seen.push(suffix);
      if (mode === "fast-empty") {
        return { status: 200, output: { cursor: seq, events: [] } };
      }
      if (mode === "clamped-empty") {
        await new Promise<void>((resolve, reject) => {
          const timer = setTimeout(resolve, 200);
          signal.addEventListener(
            "abort",
            () => {
              clearTimeout(timer);
              reject(signal.reason);
            },
            { once: true },
          );
        });
        return { status: 200, output: { cursor: seq, events: [] } };
      }
      if (mode === "slow-empty") {
        await new Promise<void>((resolve, reject) => {
          const timer = setTimeout(resolve, 4_000);
          signal.addEventListener(
            "abort",
            () => {
              clearTimeout(timer);
              reject(signal.reason);
            },
            { once: true },
          );
        });
        return { status: 200, output: { cursor: seq, events: [] } };
      }
      seq++;
      mode = "slow-empty";
      return {
        status: 200,
        output: {
          cursor: seq,
          events: [{ type: "assistant", id: "a", runId: "run", seq, textDelta: "chunk" }],
        },
      };
    }),
    {
      conversationId: "conversation",
      definitionId: "reports",
      activeRunId: "run",
      cursor: 0,
      snapshotCursor: 0,
      runs: [],
      events: [],
    },
    owner.signal,
    pino({ enabled: false }),
    () => {},
  );

  const follow = session.follow(owner.signal);
  try {
    // Older CP ignores waitMs and returns empty in 0ms: sleeps full 750ms instead of spinning.
    await vi.advanceTimersByTimeAsync(0);
    expect(seen).toEqual(["/conversation/events?after=0&delta=1&waitMs=4000"]);
    await vi.advanceTimersByTimeAsync(749);
    expect(seen).toHaveLength(1);

    // CP clamped waitMs to 200ms and returned empty: sleeps remaining 550ms (750 - 200).
    mode = "clamped-empty";
    await vi.advanceTimersByTimeAsync(1);
    expect(seen).toHaveLength(2);
    await vi.advanceTimersByTimeAsync(200);
    expect(seen).toHaveLength(2);
    await vi.advanceTimersByTimeAsync(549);
    expect(seen).toHaveLength(2);

    // CP held full 4s long-poll and returned empty: elapsed >= 750ms -> loops immediately (0ms sleep).
    mode = "slow-empty";
    await vi.advanceTimersByTimeAsync(1);
    expect(seen).toHaveLength(3);
    await vi.advanceTimersByTimeAsync(4_000);
    expect(seen).toHaveLength(4);

    // Next long-poll returns a non-empty chunk: loops immediately (0ms sleep) to wait for next chunk.
    mode = "event";
    await vi.advanceTimersByTimeAsync(4_000);
    expect(seen).toHaveLength(6);
    expect(seen[4]).toBe("/conversation/events?after=0&delta=1&waitMs=4000");
    expect(seen[5]).toBe("/conversation/events?after=1&delta=1&waitMs=4000");
  } finally {
    owner.abort();
    await follow;
    await session.close();
    vi.useRealTimers();
  }
});

test("explicit refresh preempts passive long-poll without error backoff and ignores late textDelta or 409 responses", async () => {
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
  const host = new AbortController();
  const follower = new AbortController();
  const requests: { suffix: string; signal: AbortSignal }[] = [];
  const passiveFirst = Promise.withResolvers<{ status: number; output: unknown }>();
  const passiveSecond = Promise.withResolvers<{ status: number; output: unknown }>();
  const refreshHold = Promise.withResolvers<void>();
  let passiveCount = 0;

  const session = new ApConversationSession(
    new ApConversations(async (suffix, signal) => {
      requests.push({ suffix, signal });
      if (suffix.includes("waitMs=")) {
        passiveCount++;
        if (passiveCount === 1) return passiveFirst.promise;
        if (passiveCount === 2) return passiveSecond.promise;
        return new Promise(() => {});
      }
      if (suffix === "/conversation/events?after=0&delta=1") {
        await refreshHold.promise;
        return {
          status: 200,
          output: {
            cursor: 1,
            events: [{ type: "assistant", id: "a", runId: "run", seq: 1, textDelta: "Hello" }],
          },
        };
      }
      if (suffix === "/conversation/events?after=1&delta=1") {
        return { status: 200, output: { cursor: 1, events: [] } };
      }
      if (suffix === "/conversation/events?after=2&delta=1") {
        return { status: 200, output: { cursor: 2, events: [] } };
      }
      throw new Error(`Unexpected suffix: ${suffix}`);
    }),
    {
      conversationId: "conversation",
      definitionId: "reports",
      activeRunId: "run",
      cursor: 0,
      snapshotCursor: 0,
      runs: [],
      events: [],
    },
    host.signal,
    pino({ enabled: false }),
    () => {},
  );

  const streamed: AgentStreamEvent[] = [];
  session.subscribe((event) => streamed.push(event));
  const follow = session.follow(follower.signal);
  try {
    await vi.advanceTimersByTimeAsync(0);
    expect(requests).toHaveLength(1);
    expect(requests[0]?.suffix).toBe("/conversation/events?after=0&delta=1&waitMs=4000");

    // Explicit refresh preempts the passive long-poll immediately and does NOT pass waitMs.
    const refreshPromise = session.refresh();
    await vi.advanceTimersByTimeAsync(0);
    expect(requests[0]?.signal.aborted).toBe(true);
    expect(requests[1]?.suffix).toBe("/conversation/events?after=0&delta=1");

    // Passive follow must NOT start another passive long-poll while refreshInFlight is active.
    await vi.advanceTimersByTimeAsync(1_000);
    expect(requests).toHaveLength(2);

    // Late resolution of the preempted passive long-poll with duplicate textDelta MUST be discarded.
    passiveFirst.resolve({
      status: 200,
      output: {
        cursor: 1,
        events: [{ type: "assistant", id: "a", runId: "run", seq: 1, textDelta: "Hello" }],
      },
    });
    await vi.advanceTimersByTimeAsync(0);
    expect(streamed.filter((event) => event.type === "timeline")).toEqual([]);

    // Complete explicit refresh: applies "Hello" once and passive loop immediately resumes long-poll
    // with waitMs=4000 (proving preemption did NOT increment consecutiveFailures!).
    refreshHold.resolve();
    await refreshPromise;
    await vi.advanceTimersByTimeAsync(0);
    expect(requests.map((r) => r.suffix)).toEqual([
      "/conversation/events?after=0&delta=1&waitMs=4000",
      "/conversation/events?after=0&delta=1",
      "/conversation/events?after=1&delta=1",
      "/conversation/events?after=1&delta=1&waitMs=4000",
    ]);

    // Preempt second passive long-poll and resolve it late with 409: must NOT trigger snapshot or move cursor back.
    const refresh2 = session.refresh();
    await vi.advanceTimersByTimeAsync(0);
    expect(requests[3]?.signal.aborted).toBe(true);
    passiveSecond.resolve({ status: 409, output: {} });
    await refresh2;
    await vi.advanceTimersByTimeAsync(0);

    // History has "Hello" exactly once (no double-appended textDelta) and no spurious 409 replacement.
    expect(streamed.some((event) => event.type === "provider_history_replaced")).toBe(false);
    expect(await Array.fromAsync(readHistoryItems(session))).toEqual([
      { type: "assistant_message", messageId: "a", text: "Hello" },
    ]);
  } finally {
    refreshHold.resolve();
    passiveFirst.resolve({ status: 200, output: { cursor: 0, events: [] } });
    passiveSecond.resolve({ status: 200, output: { cursor: 1, events: [] } });
    follower.abort();
    await follow;
    await session.close();
    vi.useRealTimers();
  }
});

test("last follower leaving cancels only passive work while explicit refresh survives and close cancels both", async () => {
  const host = new AbortController();
  const follower = new AbortController();
  const passiveStarted = Promise.withResolvers<AbortSignal>();
  const refreshStarted = Promise.withResolvers<AbortSignal>();
  const releaseRefresh = Promise.withResolvers<{ status: number; output: unknown }>();
  const closeRefreshStarted = Promise.withResolvers<AbortSignal>();

  let refreshCall = 0;
  const session = new ApConversationSession(
    new ApConversations(async (suffix, signal) => {
      if (suffix.includes("waitMs=")) {
        passiveStarted.resolve(signal);
        return new Promise((_resolve, reject) => {
          signal.addEventListener("abort", () => reject(signal.reason), { once: true });
        });
      }
      refreshCall++;
      if (refreshCall === 1) {
        refreshStarted.resolve(signal);
        return releaseRefresh.promise;
      }
      if (refreshCall === 2) {
        return { status: 200, output: { cursor: 1, events: [] } };
      }
      closeRefreshStarted.resolve(signal);
      return new Promise((_resolve, reject) => {
        signal.addEventListener("abort", () => reject(signal.reason), { once: true });
      });
    }),
    {
      conversationId: "conversation",
      definitionId: "reports",
      activeRunId: "run",
      cursor: 0,
      snapshotCursor: 0,
      runs: [],
      events: [],
    },
    host.signal,
    pino({ enabled: false }),
    () => {},
  );

  const follow = session.follow(follower.signal);
  try {
    const passiveSignal = await passiveStarted.promise;
    const explicitRefresh = session.refresh();
    const refreshSignal = await refreshStarted.promise;
    expect(passiveSignal.aborted).toBe(true);
    expect(refreshSignal.aborted).toBe(false);

    // Last follower leaves while explicit refresh is in flight: explicit refresh must NOT abort.
    follower.abort();
    await follow;
    expect(refreshSignal.aborted).toBe(false);

    releaseRefresh.resolve({
      status: 200,
      output: {
        cursor: 1,
        events: [{ type: "assistant", id: "m1", runId: "run", seq: 1, text: "survived" }],
      },
    });
    await explicitRefresh;
    expect(await Array.fromAsync(readHistoryItems(session))).toEqual([
      { type: "assistant_message", messageId: "m1", text: "survived" },
    ]);

    // close() cancels any in-flight explicit refresh.
    const closingRefresh = session.refresh();
    const closeSignal = await closeRefreshStarted.promise;
    await session.close();
    expect(closeSignal.aborted).toBe(true);
    await expect(closingRefresh).rejects.toThrow();
  } finally {
    releaseRefresh.resolve({ status: 200, output: { cursor: 0, events: [] } });
    follower.abort();
    await follow;
    await session.close();
  }
});

test("passive long-poll reuses the full update emission path including permissions, usage, model_changed, and 409 recovery", async () => {
  const host = new AbortController();
  const follower = new AbortController();
  let step = 0;
  const session = new ApConversationSession(
    new ApConversations(async (suffix, signal) => {
      if (suffix === "/conversation?delta=1") {
        return {
          status: 200,
          output: {
            conversationId: "conversation",
            definitionId: "reports",
            activeRunId: undefined,
            cursor: 3,
            snapshotCursor: 3,
            runs: [{ runId: "run", status: "succeeded" }],
            events: [
              { type: "assistant", id: "ans", runId: "run", seq: 1, text: "Done" },
              {
                type: "run",
                id: "run",
                runId: "run",
                seq: 3,
                status: "succeeded",
              },
            ],
          },
        };
      }
      step++;
      if (step === 1) {
        expect(suffix).toBe("/conversation/events?after=0&delta=1&waitMs=4000");
        return {
          status: 200,
          output: {
            cursor: 2,
            events: [
              {
                type: "assistant",
                id: "ans",
                runId: "run",
                seq: 1,
                textDelta: "Done",
                usage: {
                  inputTokens: 10,
                  outputTokens: 5,
                  cacheWriteTokens: 3,
                  thinkingLevel: "high",
                },
              },
              { ...pendingReport, seq: 2 },
            ],
          },
        };
      }
      if (step === 2) {
        expect(suffix).toBe("/conversation/events?after=2&delta=1&waitMs=4000");
        return { status: 409, output: {} };
      }
      return new Promise((_resolve, reject) => {
        signal.addEventListener("abort", () => reject(signal.reason), { once: true });
      });
    }),
    {
      conversationId: "conversation",
      definitionId: "reports",
      activeRunId: "run",
      cursor: 0,
      snapshotCursor: 0,
      runs: [],
      events: [],
    },
    host.signal,
    pino({ enabled: false }),
    () => {},
  );

  const streamed: AgentStreamEvent[] = [];
  session.subscribe((event) => streamed.push(event));
  const follow = session.follow(follower.signal);
  try {
    await expect.poll(() => streamed.some((event) => event.type === "turn_completed")).toBe(true);
    expect(streamed.some((event) => event.type === "permission_requested")).toBe(true);
    expect(streamed.some((event) => event.type === "usage_updated")).toBe(true);
    expect(streamed.some((event) => event.type === "model_changed")).toBe(true);
    expect(streamed.some((event) => event.type === "session_metrics_updated")).toBe(true);
    expect(streamed.some((event) => event.type === "provider_history_replaced")).toBe(true);
    expect(streamed.some((event) => event.type === "provider_permission_withdrawn")).toBe(true);
  } finally {
    follower.abort();
    await follow;
    await session.close();
  }
});

test.each([
  [
    "worker_tool_policy_overrides_unavailable",
    "Update this Worker to use the tool policies configured for this profile.",
  ],
  [
    "worker_skill_dirs_unavailable",
    "Update the Worker and its OMP asset before using directory skills.",
  ],
  [
    "save_result_approval_required_before_prompt",
    "save_result_approval_required_before_prompt: unattended runs cannot prompt for save_result approval.",
  ],
  [
    "mcp_source_invalid",
    "mcp_source_invalid: this capability is unavailable. Check the current definition and enabled source.",
  ],
] as const)(
  "AP failed run event formats %s in timeline notification",
  async (failureCode, expectedDetail) => {
    const owner = new AbortController();
    const session = new ApConversationSession(
      new ApConversations(async () => ({ status: 200, output: { cursor: 1, events: [] } })),
      {
        conversationId: "conversation",
        definitionId: "writer",
        cursor: 1,
        snapshotCursor: 1,
        runs: [{ runId: "run-1", status: "failed", revision: 2 }],
        events: [
          {
            seq: 1,
            runId: "run-1",
            type: "run",
            id: "run-1",
            status: "failed",
            revision: 2,
            text: failureCode,
          },
        ],
      },
      owner.signal,
      pino({ level: "silent" }),
      () => {},
    );
    try {
      expect(await Array.fromAsync(readHistoryItems(session))).toEqual([
        {
          type: "notification",
          level: "error",
          message: `AP Run run-1 · failed · revision 2 · ${expectedDetail}`,
        },
      ]);
    } finally {
      await session.close();
    }
  },
);
