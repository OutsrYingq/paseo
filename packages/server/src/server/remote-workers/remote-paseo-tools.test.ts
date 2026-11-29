import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, test } from "vitest";
import { createTestLogger } from "../../test-utils/test-logger.js";
import { AgentManager } from "../agent/agent-manager.js";
import { AgentStorage } from "../agent/agent-storage.js";
import { ProviderSnapshotManager } from "../agent/provider-snapshot-manager.js";
import { createTestAgentClient } from "../test-utils/fake-agent-client.js";
import { createRemotePaseoTools } from "./remote-paseo-tools.js";

test("the Host may discover itself, but cannot route tools to another Host or reuse a revoked catalog", async () => {
  const cwd = await mkdtemp(join(tmpdir(), "paseo-remote-tool-scope-"));
  const logger = createTestLogger();
  const storage = new AgentStorage(join(cwd, "agents"), logger);
  const clients = { codex: createTestAgentClient("codex") };
  const manager = new AgentManager({ logger, clients, registry: storage });
  const providers = new ProviderSnapshotManager({ logger, extraClients: clients });
  const grant = new AbortController();
  let caller: string | undefined;
  const tools = createRemotePaseoTools({
    authorize: (id) => id === caller ? grant.signal : undefined,
    dependencies: () => ({
      logger,
      agentManager: manager,
      agentStorage: storage,
      providerSnapshotManager: providers,
      serverId: "worker-host-a",
    }),
  });
  try {
    await storage.initialize();
    const agent = await manager.createAgent({ provider: "codex", cwd }, randomUUID(), {});
    caller = agent.id;
    const catalog = await tools.catalog({ callerAgentId: caller });
    expect((await catalog.executeTool("list_hosts", {})).structuredContent).toEqual({
      self: { serverId: "worker-host-a", label: "worker-host-a" },
      hosts: [],
    });
    await expect(catalog.executeTool("get_agent_status", {
      agentId: caller,
      serverId: "worker-host-b",
    })).rejects.toThrow("Cross-Host Paseo orchestration is not allowed");
    grant.abort();
    await expect(catalog.executeTool("list_hosts", {})).rejects.toThrow();
    expect(await tools.execute({
      type: "paseoToolsAction",
      agentId: caller,
      bindingId: randomUUID(),
      requestId: randomUUID(),
      tool: "list_hosts",
      input: {},
    })).toEqual({ ok: false, error: "Paseo orchestration is not authorized" });
  } finally {
    if (caller) await manager.closeAgent(caller);
    providers.destroy();
    await storage.flush();
    await rm(cwd, { recursive: true, force: true });
  }
});
