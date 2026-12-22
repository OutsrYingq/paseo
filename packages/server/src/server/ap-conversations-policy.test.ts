import { expect, test } from "vitest";
import { ApConversations } from "./ap-conversations.js";

test("AP explains the Worker upgrade required for a profile on first and subsequent turns", async () => {
  const api = new ApConversations(async () => ({
    status: 409,
    output: { code: "worker_tool_policy_overrides_unavailable" },
  }));
  const signal = new AbortController().signal;
  for (const input of ["hello", "/mcp:mcp-111111111111111111111111:lookup {}"]) {
    const message = { input, messageId: "m" };
    await expect(
      api.start({ ...message, definitionId: "d", workspaceId: "w" }, signal),
    ).rejects.toThrow("Update this Worker");
    await expect(api.startRun("c", message, signal)).rejects.toThrow("Update this Worker");
  }
});
