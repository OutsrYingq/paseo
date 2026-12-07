import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import pino from "pino";
import { expect, test } from "vitest";
import { buildStoredAgentPayload } from "./agent/agent-projections.js";
import { AgentDirectory } from "./agent/directory.js";
import { ApConversationDirectory } from "./ap-conversation-directory.js";
import { AP_CONVERSATION_PROVIDER, ApConversations } from "./ap-conversations.js";
import { LogicalHost } from "./logical-hosts.js";

test("AP conversations are normal agents inside their background workspace", async () => {
  const home = await mkdtemp(join(tmpdir(), "paseo-ap-directory-"));
  const logger = pino({ level: "silent" });
  const host = new LogicalHost(
    { scope: "worker", serverId: "srv_worker", hostname: "worker" },
    home,
    logger,
  );
  const directory = new ApConversationDirectory(
    new ApConversations(() => {
      throw new Error("Registration should not contact AP");
    }),
    host,
    logger,
  );
  const agents = new AgentDirectory({
    storage: host.agents,
    workspaces: host.workspaces,
    projectLive: () => {
      throw new Error("No live agent in the directory");
    },
    projectStored: (record) =>
      buildStoredAgentPayload(record, [AP_CONVERSATION_PROVIDER], (_provider, own) => own ?? {}),
    isProviderVisible: (provider) => provider === AP_CONVERSATION_PROVIDER,
    isStoredProviderAvailable: (record) => record.provider === AP_CONVERSATION_PROVIDER,
  });
  try {
    const original = { conversationId: "conversation-a", definitionId: "summarize" };
    const first = await directory.register(original);
    // Simulate a record persisted by the candidate that marked both levels as background.
    await host.agents.upsert({ ...first, background: true });
    const migrated = await directory.register(original);
    const second = await directory.register({ ...original, conversationId: "conversation-b" });
    expect(migrated.id).toBe(first.id);
    expect(migrated.persistence?.sessionId).toBe(original.conversationId);
    expect((await host.workspaces.get(first.workspaceId!))?.background).toBe(true);
    expect(await agents.list()).toEqual([]);
    const tabs = await agents.list({
      workspaceIds: [first.workspaceId!],
      includeBackground: "workspaces",
    });
    expect(tabs.map(({ id }) => id).sort()).toEqual([first.id, second.id].sort());
    expect(tabs.some(({ background }) => background)).toBe(false);
    expect((await host.agents.get(first.id))?.background).toBeUndefined();
  } finally {
    await host.close();
    await rm(home, { recursive: true, force: true });
  }
});
