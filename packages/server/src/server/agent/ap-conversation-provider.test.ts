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
      expect(suffix).toBe("/conversation");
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
    const toolBase = { type: "tool" as const, runId, toolName: "save_report" };
    const tools = [
      { ...toolBase, seq: 1, id: "open", status: "running" },
      { ...toolBase, seq: 2, id: "done", status: "completed" },
      { ...toolBase, seq: 3, id: "broken", status: "failed", text: "Report failed" },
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
      if (suffix === "/conversation/events?after=0")
        return { status: 200, output: { cursor: 3, events: tools } };
      if (suffix === "/conversation/events?after=3")
        return {
          status: 200,
          output: drained ? { cursor: 4, events: [terminal] } : { cursor: 3, events: [] },
        };
      expect(suffix).toBe("/conversation/events?after=4");
      return { status: 200, output: { cursor: 4, events: [] } };
    });
    const session = new ApConversationSession(api, initial, owner.signal, logger, () => {});
    const streamed: AgentStreamEvent[] = [];
    session.subscribe((event) => streamed.push(event));
    const expected = tools.map((tool) => ({
      type: "tool_call",
      name: "save_report",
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
          ? { type: "notification", level: "info", message: "save_report (open): result unknown" }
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
      if (suffix === "/conversation") return { status: 200, output: recovered };
      if (suffix === "/conversation/events?after=0")
        return { status: 200, output: { cursor: 1, events: events.slice(0, 1) } };
      if (ended && suffix === "/conversation/events?after=1")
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
      if (pendingRun && suffix.endsWith("after=0")) {
        return { status: 200, output: { cursor: 1, events: [
          { type: "run", id: "run", runId: "run", seq: 1, status: "running" },
        ] } };
      }
      return { status: 200, output: { cursor: pendingRun ? 1 : 0, events: [] } };
    }),
    { conversationId: "conversation", definitionId: "reports", cursor: 0, snapshotCursor: 0, runs: [], events: [] },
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
    expect(calls.slice(afterCatchup)).toEqual(["/conversation/events?after=1"]);
  } finally {
    owner.abort();
    await follow;
    await session.close();
    vi.useRealTimers();
  }
});
