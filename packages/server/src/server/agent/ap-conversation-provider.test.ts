import { AgentPermissionRequestPayloadSchema } from "@getpaseo/protocol/messages";
import pino from "pino";
import { expect, test } from "vitest";
import { ApConversations, type ApConversationEvent } from "../ap-conversations.js";
import { serializeAgentStreamEvent } from "../messages.js";
import { ApConversationSession } from "./ap-conversation-provider.js";
import type { AgentStreamEvent } from "./agent-sdk-types.js";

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
