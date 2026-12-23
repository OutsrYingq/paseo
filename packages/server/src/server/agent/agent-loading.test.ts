import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, vi } from "vitest";

import { createTestLogger } from "../../test-utils/test-logger.js";
import {
  AgentManager,
  WorkerRefreshNextStartError,
  WorkerRefreshRejectedError,
  WorkerRefreshScopeChangedError,
} from "./agent-manager.js";
import { AgentNotFoundError, ensureAgentLoaded, loadAgentHistory } from "./agent-loading.js";
import { WorkerBridgeStartError } from "../worker-bridge-process.js";
import { startAgentRun } from "./agent-prompt.js";
import { AgentStorage } from "./agent-storage.js";
import type {
  AgentClient,
  AgentLaunchContext,
  AgentPersistenceHandle,
  AgentResumeSessionOptions,
  AgentSession,
  AgentSessionConfig,
} from "./agent-sdk-types.js";
import { createTestAgentClient, createTestAgentClients } from "../test-utils/fake-agent-client.js";
import { createDaemonTestContext } from "../test-utils/daemon-test-context.js";

test("loads archived records for history and active records with the interactive default", async () => {
  const root = await mkdtemp(path.join(tmpdir(), "agent-loading-purpose-"));
  const logger = createTestLogger();
  const storage = new AgentStorage(path.join(root, "agents"), logger);
  const baseClient = createTestAgentClient("pi");

  const resumeOptions: Array<AgentResumeSessionOptions | undefined> = [];
  const launchContexts: AgentLaunchContext[] = [];
  const resolvedWorkspaceIds: string[] = [];
  const client: AgentClient = {
    provider: baseClient.provider,
    capabilities: baseClient.capabilities,
    createSession: async (
      config: AgentSessionConfig,
      launchContext?: AgentLaunchContext,
    ): Promise<AgentSession> => {
      launchContexts.push(launchContext ?? {});
      return await baseClient.createSession(config, launchContext);
    },
    resumeSession: async (
      handle: AgentPersistenceHandle,
      overrides?: Partial<AgentSessionConfig>,
      launchContext?: AgentLaunchContext,
      options?: AgentResumeSessionOptions,
    ): Promise<AgentSession> => {
      resumeOptions.push(options);
      launchContexts.push(launchContext ?? {});
      return await baseClient.resumeSession(handle, overrides, launchContext);
    },
    fetchCatalog: async (options) => await baseClient.fetchCatalog(options),
    isAvailable: async () => await baseClient.isAvailable(),
  };
  const manager = new AgentManager({
    clients: { pi: client },
    registry: storage,
    resolveWorkspaceProjectResourceApproval: async (workspaceId) => {
      resolvedWorkspaceIds.push(workspaceId);
      return workspaceId === "workspace-active";
    },
    logger,
  });

  const archivedId = "00000000-0000-4000-8000-000000000301";
  const activeId = "00000000-0000-4000-8000-000000000302";

  try {
    const archived = await manager.createAgent({ provider: "pi", cwd: root }, archivedId, {
      workspaceId: "workspace-archived",
    });
    await manager.archiveAgent(archived.id);

    const active = await manager.createAgent({ provider: "pi", cwd: root }, activeId, {
      workspaceId: "workspace-active",
    });
    await manager.closeAgent(active.id);

    await ensureAgentLoaded(archived.id, { agentManager: manager, agentStorage: storage, logger });
    await ensureAgentLoaded(active.id, { agentManager: manager, agentStorage: storage, logger });

    expect(resumeOptions).toEqual([{ purpose: "history" }, { purpose: "interactive" }]);
    expect(resolvedWorkspaceIds).toEqual(["workspace-active"]);
    expect(launchContexts[2]?.approveProjectResources).toBeUndefined();
    expect(launchContexts[3]?.approveProjectResources).toBe(true);
  } finally {
    await Promise.all([
      manager.closeAgent(archivedId).catch(() => undefined),
      manager.closeAgent(activeId).catch(() => undefined),
    ]);
    await manager.flush().catch(() => undefined);
    await storage.flush().catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  }
});

test("concurrent loads of the same stored agent ID use their own manager and record", async () => {
  const root = await mkdtemp(path.join(tmpdir(), "agent-loading-hosts-"));
  const logger = createTestLogger();
  const agentId = "00000000-0000-4000-8000-000000000402";
  const hosts = ["a", "b"].map((scope) => {
    const cwd = path.join(root, scope);
    const agentStorage = new AgentStorage(path.join(cwd, "agents"), logger);
    const agentManager = new AgentManager({
      clients: createTestAgentClients(),
      registry: agentStorage,
      logger,
    });
    return { scope, cwd, agentStorage, agentManager, logger };
  });

  try {
    await Promise.all(
      hosts.map(async ({ scope, cwd, agentManager }) => {
        await mkdir(cwd);
        await agentManager.createAgent({ provider: "codex", cwd }, agentId, { workspaceId: scope });
        await agentManager.closeAgent(agentId);
      }),
    );

    const loaded = await Promise.all(hosts.map((host) => ensureAgentLoaded(agentId, host)));
    expect(loaded.map((agent) => agent.cwd)).toEqual(hosts.map((host) => host.cwd));
  } finally {
    await Promise.all(
      hosts.map(async ({ agentManager, agentStorage }) => {
        await agentManager.closeAgent(agentId);
        await agentManager.flush();
        await agentStorage.flush();
      }),
    );
    await rm(root, { recursive: true, force: true });
  }
});

test("explicit resume overrides cannot join an opening session or change a live one", async () => {
  const root = await mkdtemp(path.join(tmpdir(), "agent-loading-worker-resume-"));
  const logger = createTestLogger();
  const storage = new AgentStorage(path.join(root, "agents"), logger);
  const base = createTestAgentClients().codex!;
  const entered = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const manager = new AgentManager({
    registry: storage,
    logger,
    resolveWorkerWorkspaceCwd: async () => "/workspace/registered",
    clients: {
      codex: {
        provider: base.provider,
        capabilities: base.capabilities,
        createSession: base.createSession.bind(base),
        fetchCatalog: base.fetchCatalog.bind(base),
        isAvailable: base.isAvailable.bind(base),
        resumeSession: async (...args) => {
          entered.resolve();
          await release.promise;
          return base.resumeSession(...args);
        },
      },
    },
  });
  const id = "00000000-0000-4000-8000-000000000404";
  const deps = { agentManager: manager, agentStorage: storage, logger };
  try {
    await manager.createAgent({ provider: "codex", cwd: root }, id, { workspaceId: "workspace-a" });
    await manager.closeAgent(id);
    const opening = ensureAgentLoaded(id, deps);
    await Promise.race([entered.promise, opening]);
    const overrides = { ...deps, resumeOverrides: { thinkingOptionId: "high" } };
    await expect(ensureAgentLoaded(id, overrides)).rejects.toThrow("agent is opening");
    release.resolve();
    await opening;
    await expect(ensureAgentLoaded(id, overrides)).rejects.toThrow("open agent");
  } finally {
    release.resolve();
    await manager.closeAgent(id);
    await manager.flush();
    await storage.flush();
    await rm(root, { recursive: true, force: true });
  }
});

test("Worker history survives archive and failed restore, then reopens the same native session", async () => {
  const root = await mkdtemp(path.join(tmpdir(), "agent-loading-worker-restore-"));
  const logger = createTestLogger();
  const agentStorage = new AgentStorage(path.join(root, "agents"), logger);
  const base = createTestAgentClients().codex!;
  let failResume = false;
  const historyRead = Promise.withResolvers<void>();
  const releaseHistory = Promise.withResolvers<void>();
  const agentManager = new AgentManager({
    registry: agentStorage,
    logger,
    resolveWorkerWorkspaceCwd: async () => "/workspace/registered",
    clients: {
      codex: {
        provider: base.provider,
        capabilities: base.capabilities,
        createSession: base.createSession.bind(base),
        fetchCatalog: base.fetchCatalog.bind(base),
        isAvailable: base.isAvailable.bind(base),
        async resumeSession(handle, config, context, options) {
          if (failResume) throw new Error("native resume failed");
          const session = await base.resumeSession(handle, config, context);
          if (options?.purpose === "history") {
            session.streamHistory = async function* () {
              historyRead.resolve();
              await releaseHistory.promise;
              yield {
                type: "timeline",
                provider: "codex",
                item: { type: "assistant_message", text: "earlier answer" },
              };
            };
          }
          return session;
        },
      },
    },
  });
  const id = "00000000-0000-4000-8000-000000000405";
  const deps = { agentManager, agentStorage, logger, requirePersistence: true };
  const archivedAt = "2026-11-09T10:00:00.000Z";

  try {
    const created = await agentManager.createAgent({ provider: "codex", cwd: root }, id, {
      workspaceId: "workspace-a",
    });
    await agentManager.closeAgent(id);
    await expect(agentManager.refreshWorkerAgentSession(id, () => false)).rejects.toThrow(
      "will load configuration on next start",
    );
    expect(agentManager.getAgent(id)).toBeNull();
    expect((await agentStorage.get(id))?.persistence?.sessionId).toBe(
      created.persistence?.sessionId,
    );
    const archiving = agentManager.archiveSnapshot(id, archivedAt);
    const protectedRefresh = agentManager.refreshWorkerAgentSession(id, () => false);
    await expect(protectedRefresh).rejects.toThrow("not an eligible persisted");
    await archiving;
    expect((await agentStorage.get(id))?.archivedAt).toBe(archivedAt);

    const reading = ensureAgentLoaded(id, { ...deps, purpose: "history" });
    await Promise.race([historyRead.promise, reading]);
    const configure = ensureAgentLoaded(id, { ...deps, purpose: "interactive" });
    const rejected = expect(configure).rejects.toThrow("Agent is archived");
    releaseHistory.resolve();
    expect((await reading).persistence?.sessionId).toBe(created.persistence?.sessionId);
    await rejected;
    expect(await agentManager.getTimeline(id)).toContainEqual({
      type: "assistant_message",
      text: "earlier answer",
    });
    expect((await agentStorage.get(id))?.archivedAt).toBe(archivedAt);

    failResume = true;
    await expect(agentManager.refreshWorkerAgentSession(id, () => false, true)).rejects.toThrow(
      "native resume failed",
    );
    expect((await agentStorage.get(id))?.archivedAt).toBe(archivedAt);

    failResume = false;
    const restored = await agentManager.refreshWorkerAgentSession(id, () => false, true);
    expect(restored.persistence?.sessionId).toBe(created.persistence?.sessionId);
    expect((await agentStorage.get(id))?.archivedAt).toBeNull();
    expect(await agentManager.getTimeline(id)).toContainEqual({
      type: "assistant_message",
      text: "earlier answer",
    });
    await expect(agentManager.refreshWorkerAgentSession(id, () => true, true)).rejects.toThrow(
      "busy or has pending work",
    );
  } finally {
    releaseHistory.resolve();
    await agentManager.closeAgent(id);
    await agentManager.flush();
    await agentStorage.flush();
    await rm(root, { recursive: true, force: true });
  }
});

test("resuming a stored agent keeps its unread flag and its last-activity time", async () => {
  const root = await mkdtemp(path.join(tmpdir(), "agent-loading-resume-"));
  const logger = createTestLogger();
  const storage = new AgentStorage(path.join(root, "agents"), logger);
  const manager = new AgentManager({
    clients: createTestAgentClients(),
    registry: storage,
    logger,
  });

  const agentId = "00000000-0000-4000-8000-000000000401";
  const lastActive = "2026-01-02T03:04:05.000Z";
  const markedUnread = "2026-01-09T03:04:05.000Z";

  try {
    const agent = await manager.createAgent({ provider: "codex", cwd: root }, agentId, {
      workspaceId: "workspace-a",
    });
    await manager.closeAgent(agent.id);
    await manager.flush();
    await storage.flush();

    const stored = await storage.get(agentId);
    if (!stored) {
      throw new Error("expected a stored agent");
    }
    // The agent finished days ago, and was marked unread later without being opened, which
    // moves `updatedAt` on its own. Clients already hold that newer time, and
    // `acceptAgentDirectoryUpdate` drops anything older, so the resumed agent must not come
    // back carrying only `lastActivityAt`.
    await storage.upsert({
      ...stored,
      updatedAt: markedUnread,
      lastActivityAt: lastActive,
      requiresAttention: true,
      attentionReason: "finished",
      attentionTimestamp: lastActive,
    });

    await ensureAgentLoaded(agentId, { agentManager: manager, agentStorage: storage, logger });
    await manager.flush();
    await storage.flush();

    // Loading the runtime is neither the agent working nor the user reading the chat.
    // Forging either rewrites the workspace's "last used" and drops it out of Ready to review.
    const resumed = await storage.get(agentId);
    expect(resumed?.requiresAttention).toBe(true);
    expect(resumed?.attentionReason).toBe("finished");
    expect(resumed?.updatedAt).toBe(markedUnread);
    expect(resumed?.lastActivityAt).toBe(markedUnread);
    expect(manager.getAgent(agentId)?.attention.requiresAttention).toBe(true);
    expect(manager.getAgent(agentId)?.updatedAt.toISOString()).toBe(markedUnread);
  } finally {
    await manager.closeAgent(agentId).catch(() => undefined);
    await manager.flush().catch(() => undefined);
    await storage.flush().catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  }
});

test("reopening an agent with no resumable session keeps a metadata write that overlaps it", async () => {
  const root = await mkdtemp(path.join(tmpdir(), "agent-loading-handleless-metadata-"));
  const logger = createTestLogger();
  const storage = new AgentStorage(path.join(root, "agents"), logger);
  const base = createTestAgentClients().codex!;
  // A provider whose sessions leave nothing to resume (Codex before its first prompt).
  const client: AgentClient = {
    provider: base.provider,
    capabilities: base.capabilities,
    createSession: async (config, context) => {
      const session = await base.createSession(config, context);
      session.describePersistence = () => null;
      const runtimeInfo = session.getRuntimeInfo.bind(session);
      session.getRuntimeInfo = async () => {
        const { sessionId: _sessionId, ...rest } = await runtimeInfo();
        return rest;
      };
      return session;
    },
    resumeSession: (handle, overrides, context, options) =>
      base.resumeSession(handle, overrides, context, options),
    fetchCatalog: (options) => base.fetchCatalog(options),
    isAvailable: () => base.isAvailable(),
  };
  let holdCreate: Promise<void> | null = null;
  let createEntered!: () => void;
  const entered = new Promise<void>((resolve) => {
    createEntered = resolve;
  });
  const manager = new AgentManager({
    clients: { codex: client },
    registry: storage,
    logger,
    pluginLifecycle: {
      emit: () => {},
      before: async (name, request) => {
        if (name === "agent.create.before" && holdCreate) {
          createEntered();
          await holdCreate;
        }
        return request;
      },
    },
  });
  const agentId = "00000000-0000-4000-8000-000000000701";

  try {
    await manager.createAgent({ provider: "codex", cwd: root }, agentId, {
      workspaceId: "workspace-a",
      metadata: { first: 1 },
    });
    await manager.closeAgent(agentId);
    await manager.flush();
    await storage.flush();
    expect((await storage.get(agentId))?.persistence ?? null).toBeNull();

    // The reopen is held in its create hook while a plugin writes metadata to the same agent.
    let release!: () => void;
    holdCreate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const reopened = ensureAgentLoaded(agentId, {
      agentManager: manager,
      agentStorage: storage,
      logger,
    });
    await entered;
    const saved = manager.setMetadata(agentId, { second: 2 });
    release();

    expect(await saved).toEqual({ first: 1, second: 2 });
    await reopened;
    expect(manager.getAgent(agentId)?.metadata).toEqual({ first: 1, second: 2 });
    await manager.flush();
    await storage.flush();
    expect((await storage.get(agentId))?.metadata).toEqual({ first: 1, second: 2 });
  } finally {
    await manager.closeAgent(agentId).catch(() => undefined);
    await manager.flush().catch(() => undefined);
    await storage.flush().catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  }
});

test("reads stored history without starting or requiring the provider, and imports history that is not stored", async () => {
  const root = await mkdtemp(path.join(tmpdir(), "agent-loading-history-"));
  const logger = createTestLogger();
  const storage = new AgentStorage(path.join(root, "agents"), logger);
  const baseClient = createTestAgentClients().codex;
  if (!baseClient) {
    throw new Error("expected Codex test client");
  }
  let resumes = 0;
  const client: AgentClient = {
    provider: baseClient.provider,
    capabilities: baseClient.capabilities,
    createSession: async (config: AgentSessionConfig, launchContext?: AgentLaunchContext) =>
      await baseClient.createSession(config, launchContext),
    resumeSession: async (
      handle: AgentPersistenceHandle,
      overrides?: Partial<AgentSessionConfig>,
      launchContext?: AgentLaunchContext,
    ) => {
      resumes += 1;
      return await baseClient.resumeSession(handle, overrides, launchContext);
    },
    fetchCatalog: async (options) => await baseClient.fetchCatalog(options),
    isAvailable: async () => await baseClient.isAvailable(),
  };
  const agentId = "00000000-0000-4000-8000-000000000601";
  const managers: AgentManager[] = [];
  function startDaemon(): AgentManager {
    const manager = new AgentManager({ clients: { codex: client }, registry: storage, logger });
    managers.push(manager);
    return manager;
  }

  try {
    const manager = startDaemon();
    const agent = await manager.createAgent({ provider: "codex", cwd: root }, agentId, {
      workspaceId: "workspace-a",
    });
    await manager.runAgent(agent.id, "hello");
    const transcript = await manager.getTimeline(agent.id);
    expect(transcript.map((item) => item.type)).toContain("assistant_message");
    await manager.closeAgent(agent.id);
    await manager.flush();
    await storage.flush();

    const stored = await loadAgentHistory(agentId, {
      agentManager: manager,
      agentStorage: storage,
      logger,
    });
    expect(stored).toMatchObject({ kind: "stored", record: { id: agentId } });
    expect(await manager.getTimeline(agentId)).toEqual(transcript);
    expect(manager.getAgent(agentId)).toBeNull();
    // Stored history needs no provider, so it still reads once the provider is removed.
    await expect(
      loadAgentHistory(agentId, {
        agentManager: manager,
        agentStorage: storage,
        logger,
        validProviders: [],
      }),
    ).resolves.toMatchObject({ kind: "stored", record: { id: agentId } });
    expect(resumes).toBe(0);

    // A restarted daemon has no history in memory; the provider's own history is imported,
    // which needs the provider.
    const restarted = startDaemon();
    await expect(
      loadAgentHistory(agentId, {
        agentManager: restarted,
        agentStorage: storage,
        logger,
        validProviders: [],
      }),
    ).rejects.toThrow("references unavailable provider 'codex'");
    const loaded = await loadAgentHistory(agentId, {
      agentManager: restarted,
      agentStorage: storage,
      logger,
    });
    expect(loaded).toMatchObject({ kind: "live", agent: { id: agentId } });
    expect(resumes).toBe(1);
    expect((await restarted.getTimeline(agentId)).map((item) => item.type)).toEqual(
      transcript.map((item) => item.type),
    );

    await expect(
      loadAgentHistory("00000000-0000-4000-8000-000000000602", {
        agentManager: restarted,
        agentStorage: storage,
        logger,
      }),
    ).rejects.toBeInstanceOf(AgentNotFoundError);
  } finally {
    for (const manager of managers) {
      await manager.closeAgent(agentId).catch(() => undefined);
      await manager.flush().catch(() => undefined);
    }
    await storage.flush().catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  }
});

test.each([false, true])(
  "loads history after its working directory is removed (archived: %s)",
  async (archived) => {
    const root = await mkdtemp(path.join(tmpdir(), "agent-loading-missing-cwd-"));
    const worktree = path.join(root, "managed-worktree");
    await mkdir(worktree, { recursive: true });
    const logger = createTestLogger();
    const storage = new AgentStorage(path.join(root, "agents"), logger);
    const manager = new AgentManager({
      clients: createTestAgentClients(),
      registry: storage,
      logger,
    });

    const agentId = "00000000-0000-4000-8000-000000000501";

    try {
      const agent = await manager.createAgent({ provider: "codex", cwd: worktree }, agentId, {
        workspaceId: "workspace-worktree",
      });
      await startAgentRun(manager, agent.id, "what did you change", logger, {});
      // Dispatching a run does not finish it: the provider appends the reply to its
      // history afterwards, and the turn is finalized only once that append lands.
      // Archive after the turn is finalized so the transcript this test reads back is
      // already on disk when the worktree goes away.
      const finished = await manager.waitForAgentEvent(agent.id);
      expect(finished.status).toBe("idle");
      if (archived) await manager.archiveAgent(agent.id);
      await manager.closeAgent(agent.id);
      await manager.flush();
      await storage.flush();

      // Archiving the workspace removes the worktree it owned. The agent's history is
      // persisted and reading it must not depend on that directory still being there.
      await rm(worktree, { recursive: true, force: true });

      const loaded = await ensureAgentLoaded(agentId, {
        agentManager: manager,
        agentStorage: storage,
        logger,
        purpose: "history",
      });

      expect(loaded.id).toBe(agentId);
      // The manager kept the transcript when the agent closed, so the reply the agent gave
      // before the worktree went away is still readable.
      const replies = (await manager.getTimeline(agentId)).filter(
        (item) => item.type === "assistant_message",
      );
      expect(replies.length).toBeGreaterThan(0);
      expect(
        replies.every((item) => item.type === "assistant_message" && item.text.length > 0),
      ).toBe(true);
    } finally {
      await manager.closeAgent(agentId).catch(() => undefined);
      await manager.flush().catch(() => undefined);
      await storage.flush().catch(() => undefined);
      await rm(root, { recursive: true, force: true });
    }
  },
);

test("timeline requests read unarchived stored history with a deleted cwd", async () => {
  const ctx = await createDaemonTestContext();
  const cwd = await mkdtemp(path.join(tmpdir(), "timeline-deleted-cwd-"));
  try {
    const agent = await ctx.client.createAgent({ provider: "codex", cwd });
    await ctx.client.sendMessage(agent.id, "remember this conversation");
    await ctx.client.waitForFinish(agent.id, 15000);
    const before = await ctx.client.fetchAgentTimeline(agent.id);
    await ctx.daemon.daemon.agentManager.closeAgent(agent.id);
    await ctx.daemon.daemon.agentManager.flush();
    await rm(cwd, { recursive: true, force: true });
    const after = await ctx.client.fetchAgentTimeline(agent.id);
    expect(after.entries).toEqual(before.entries);
    expect(after.entries.length).toBeGreaterThan(0);
    await expect(ctx.client.sendMessage(agent.id, "continue")).rejects.toThrow(
      "Working directory does not exist",
    );
    await expect(ctx.client.createAgent({ provider: "codex", cwd })).rejects.toThrow(
      "Working directory does not exist",
    );
    await mkdir(cwd);
    await ctx.client.sendMessage(agent.id, "continue after restoring directory");
    expect((await ctx.client.waitForFinish(agent.id, 15000)).status).toBe("idle");
  } finally {
    await ctx.cleanup();
    await rm(cwd, { recursive: true, force: true });
  }
}, 30000);

test.each([
  {
    name: "with a provider session",
    persistence: { provider: "codex", sessionId: "legacy-session" },
  },
  { name: "without a provider session", persistence: null },
] satisfies Array<{ name: string; persistence: AgentPersistenceHandle | null }>)(
  "reading a closed agent $name before timeline migration does not broadcast a busy status",
  async ({ persistence }) => {
    const root = await mkdtemp(path.join(tmpdir(), "timeline-legacy-status-"));
    const agentId = "00000000-0000-4000-8000-000000000602";
    const now = new Date().toISOString();
    try {
      const storage = new AgentStorage(path.join(root, ".paseo", "agents"), createTestLogger());
      await storage.upsert({
        id: agentId,
        provider: "codex",
        cwd: root,
        createdAt: now,
        updatedAt: now,
        labels: {},
        lastStatus: "closed",
        archivedAt: null,
        persistence,
      });
      await storage.flush();
      const ctx = await createDaemonTestContext({
        paseoHomeRoot: root,
        agentClients: createTestAgentClients({
          historyEvents: [
            {
              type: "timeline",
              provider: "codex",
              item: { type: "user_message", text: "saved question" },
            },
          ],
        }),
      });
      try {
        const statuses = new Set<string>();
        const stop = ctx.client.on("agent_update", (message) => {
          if (message.payload.kind === "upsert" && message.payload.agent.id === agentId) {
            statuses.add(message.payload.agent.status);
          }
        });
        try {
          const page = await ctx.client.fetchAgentTimeline(agentId, {
            direction: "tail",
            limit: 50,
          });
          await ctx.client.fetchAgents();
          expect(page.entries.map(({ item }) => item)).toEqual(
            persistence
              ? [expect.objectContaining({ type: "user_message", text: "saved question" })]
              : [],
          );
          expect([...statuses]).toEqual(["idle"]);
        } finally {
          stop();
        }
      } finally {
        await ctx.cleanup();
      }
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  },
  30000,
);

test("timeline reads of stored history leave the provider closed until a prompt resumes it interactively", async () => {
  const clients = createTestAgentClients();
  const base = clients.codex!;
  const purposes: Array<AgentResumeSessionOptions | undefined> = [];
  const client: AgentClient = {
    provider: base.provider,
    capabilities: base.capabilities,
    createSession: (config, context) => base.createSession(config, context),
    resumeSession: (handle, overrides, context, options) => {
      purposes.push(options);
      return base.resumeSession(handle, overrides, context, options);
    },
    fetchCatalog: (options) => base.fetchCatalog(options),
    isAvailable: () => base.isAvailable(),
  };
  const ctx = await createDaemonTestContext({ agentClients: { codex: client } });
  const cwd = await mkdtemp(path.join(tmpdir(), "timeline-interactive-"));
  try {
    const agent = await ctx.client.createAgent({ provider: "codex", cwd });
    await ctx.daemon.daemon.agentManager.closeAgent(agent.id);
    await ctx.client.fetchAgentTimeline(agent.id);
    // The manager serves the stored timeline itself, so the read resumes no provider session.
    expect(purposes).toEqual([]);
    await ctx.client.sendMessage(agent.id, "continue after opening history");
    expect((await ctx.client.waitForFinish(agent.id, 15000)).status).toBe("idle");
    const timeline = await ctx.client.fetchAgentTimeline(agent.id);
    expect(timeline.entries.length).toBeGreaterThan(0);
    await ctx.daemon.daemon.agentManager.closeAgent(agent.id);
    await rm(cwd, { recursive: true, force: true });
    await ctx.client.fetchAgentTimeline(agent.id);
    await mkdir(cwd);
    const manager = ctx.daemon.daemon.agentManager;
    await Promise.all([
      manager.tryRunOutOfBand(agent.id, "first prompt"),
      manager.tryRunOutOfBand(agent.id, "second prompt"),
    ]);
    // The prompt resumed once, and the concurrent prompts after the removed-cwd read share one
    // resume. Every resume is interactive, so no history session needs replacing.
    expect(purposes).toEqual([{ purpose: "interactive" }, { purpose: "interactive" }]);
  } finally {
    await ctx.cleanup();
    await rm(cwd, { recursive: true, force: true });
  }
}, 30000);

test.each(["mode", "thinking", "rewind"])(
  "restored OMP history accepts %s before starting an interactive turn",
  async (setting) => {
    const { OmpAgentClient } = await import("./providers/omp/agent.js");
    const { FakeOmp } = await import("./providers/omp/test-utils/fake-omp.js");
    const { sendPreparedPromptToAgent } = await import("./agent-prompt.js");
    const root = await mkdtemp(path.join(tmpdir(), "history-mode-"));
    const cwd = path.join(root, "removed-worktree");
    const sessionFile = path.join(root, "session.jsonl");
    await writeFile(
      sessionFile,
      [
        { type: "session", id: "root", parentId: null },
        {
          type: "message",
          id: "user-1",
          parentId: "root",
          message: { role: "user", content: "saved question" },
        },
      ]
        .map((entry) => JSON.stringify(entry))
        .join("\n") + "\n",
    );
    const logger = createTestLogger();
    const storage = new AgentStorage(path.join(root, "agents"), logger);
    const runtime = new FakeOmp();
    const manager = new AgentManager({
      clients: {
        omp: new OmpAgentClient({
          logger,
          runtime,
          runtimeSettings: { command: { mode: "replace", argv: [process.execPath] } },
        }),
      },
      registry: storage,
      logger,
    });
    const agentId = "00000000-0000-4000-8000-000000000601";
    const now = new Date().toISOString();
    try {
      await storage.upsert({
        id: agentId,
        provider: "omp",
        cwd,
        createdAt: now,
        updatedAt: now,
        labels: {},
        lastStatus: "closed",
        archivedAt: null,
        persistence: {
          provider: "omp",
          sessionId: "history-mode",
          nativeHandle: sessionFile,
          metadata: { cwd },
        },
      });
      await ensureAgentLoaded(agentId, {
        agentManager: manager,
        agentStorage: storage,
        logger,
        purpose: "history",
      });
      expect(
        runtime.recordedLaunches.filter((launch) => launch.session === sessionFile),
      ).toHaveLength(0);
      await mkdir(cwd);
      if (setting === "rewind") {
        await manager.rewind(agentId, "user-1", "conversation");
        expect(runtime.latestSession().branchRequests).toEqual(["user-1"]);
      }
      if (setting === "thinking") {
        await manager.setAgentThinkingOption(agentId, "high");
        expect(manager.getAgent(agentId)?.config.thinkingOptionId).toBe("high");
        expect(runtime.latestSession().setThinkingLevelRequests).toContain("high");
      }
      await sendPreparedPromptToAgent({
        agentManager: manager,
        agentStorage: storage,
        agentId,
        logger,
        prompt: "continue",
        sessionMode: "full",
      });
      expect(
        runtime.recordedLaunches.filter((launch) => launch.session === sessionFile),
      ).toHaveLength(1);
      expect(manager.getAgent(agentId)?.currentModeId).toBe("full");
      // The run reads its timeline before the provider starts the turn.
      await vi.waitFor(() =>
        expect(runtime.latestSession().prompts).toEqual([
          expect.objectContaining({ message: "continue" }),
        ]),
      );
      runtime.latestSession().beginTurn();
      runtime.latestSession().finishTurn();
      await manager.waitForAgentEvent(agentId);
      await manager.archiveAgent(agentId);
      await manager.closeAgent(agentId);
      await ensureAgentLoaded(agentId, { agentManager: manager, agentStorage: storage, logger });
      const launchesBeforeModeChange = runtime.recordedLaunches.length;
      await expect(manager.setAgentMode(agentId, "full")).rejects.toThrow("Agent is archived");
      expect(runtime.recordedLaunches).toHaveLength(launchesBeforeModeChange);
    } finally {
      await manager.closeAgent(agentId).catch(() => undefined);
      await manager.flush();
      await storage.flush();
      await rm(root, { recursive: true, force: true });
    }
  },
  30000,
);

test("Worker refresh classifies stopped error sessions and read-only history views as next-start while rejecting unsettled or mismatched sessions", async () => {
  const root = await mkdtemp(path.join(tmpdir(), "agent-loading-worker-refresh-"));
  const logger = createTestLogger();
  const storage = new AgentStorage(path.join(root, "agents"), logger);
  const base = createTestAgentClients().codex!;
  const resumePurposes: Array<string | undefined> = [];
  const manager = new AgentManager({
    registry: storage,
    logger,
    resolveWorkerWorkspaceCwd: async () => root,
    clients: {
      codex: {
        provider: base.provider,
        capabilities: base.capabilities,
        createSession: base.createSession.bind(base),
        fetchCatalog: base.fetchCatalog.bind(base),
        isAvailable: base.isAvailable.bind(base),
        async resumeSession(handle, config, context, options) {
          resumePurposes.push(options?.purpose ?? "interactive");
          const session = await base.resumeSession(handle, config, context);
          session.canStopRuntime = async () => true;
          return session;
        },
      },
    },
  });

  const now = new Date().toISOString();
  const scope = { workspaceId: "wks_1", provider: "codex" as const, cwd: root };
  const makeRecord = (
    id: string,
    overrides: Partial<Awaited<ReturnType<AgentStorage["get"]>> & object> = {},
  ) => ({
    id,
    provider: "codex" as const,
    cwd: root,
    workspaceId: "wks_1",
    createdAt: now,
    updatedAt: now,
    labels: {},
    metadata: {},
    lastStatus: "error" as const,
    archivedAt: null,
    persistence: {
      provider: "codex" as const,
      sessionId: `native-${id}`,
      nativeHandle: `native-${id}`,
      metadata: { cwd: root },
    },
    ...overrides,
  });

  const errorStoppedId = "00000000-0000-4000-8000-000000000701";
  const historyErrorId = "00000000-0000-4000-8000-000000000702";
  const runningUnsettledId = "00000000-0000-4000-8000-000000000703";
  const internalId = "00000000-0000-4000-8000-000000000704";
  const missingHandleId = "00000000-0000-4000-8000-000000000705";
  const activeIdleId = "00000000-0000-4000-8000-000000000706";

  try {
    await storage.upsert(makeRecord(errorStoppedId, { lastStatus: "error" }));
    await storage.upsert(makeRecord(historyErrorId, { lastStatus: "error" }));
    await storage.upsert(makeRecord(runningUnsettledId, { lastStatus: "running" }));
    await storage.upsert(makeRecord(internalId, { lastStatus: "error", internal: true }));
    await storage.upsert(makeRecord(missingHandleId, { lastStatus: "error", persistence: null }));

    // 1. Stopped persisted session with lastStatus: error -> next-start without rewriting status or spawning runtime.
    await expect(
      manager.refreshWorkerAgentSession(errorStoppedId, () => false, false, scope),
    ).rejects.toBeInstanceOf(WorkerRefreshNextStartError);
    expect(manager.getAgent(errorStoppedId)).toBeNull();
    expect((await storage.get(errorStoppedId))?.lastStatus).toBe("error");
    expect(resumePurposes).toEqual([]);

    // Scope mismatch on stopped error session -> scope-changed (never next-start).
    await expect(
      manager.refreshWorkerAgentSession(errorStoppedId, () => false, false, {
        ...scope,
        workspaceId: "wks_other",
      }),
    ).rejects.toBeInstanceOf(WorkerRefreshScopeChangedError);

    // Pending delivery on stopped error session -> rejected as busy.
    await expect(
      manager.refreshWorkerAgentSession(errorStoppedId, () => true, false, scope),
    ).rejects.toBeInstanceOf(WorkerRefreshRejectedError);

    // Resuming the stopped session afterwards loads interactively through resumeSession.
    const resumed = await ensureAgentLoaded(errorStoppedId, {
      agentManager: manager,
      agentStorage: storage,
      logger,
      purpose: "interactive",
    });
    expect(resumed.id).toBe(errorStoppedId);
    expect(resumePurposes).toEqual(["interactive"]);
    await manager.closeAgent(errorStoppedId);

    // 2. Read-only historySessions view -> next-start without launching an interactive runtime.
    resumePurposes.length = 0;
    await ensureAgentLoaded(historyErrorId, {
      agentManager: manager,
      agentStorage: storage,
      logger,
      purpose: "history",
    });
    expect(resumePurposes).toEqual(["history"]);

    await expect(
      manager.refreshWorkerAgentSession(historyErrorId, () => false, false, scope),
    ).rejects.toBeInstanceOf(WorkerRefreshNextStartError);
    expect(resumePurposes).toEqual(["history"]);

    // History view with pending delivery -> rejected.
    await expect(
      manager.refreshWorkerAgentSession(historyErrorId, () => true, false, scope),
    ).rejects.toBeInstanceOf(WorkerRefreshRejectedError);

    // History view with scope drift -> scope-changed.
    await expect(
      manager.refreshWorkerAgentSession(historyErrorId, () => false, false, {
        ...scope,
        cwd: "/workspace/different",
      }),
    ).rejects.toBeInstanceOf(WorkerRefreshScopeChangedError);

    // 3. Unsettled running record with no live agent -> still rejected (not folded into next-start).
    await expect(
      manager.refreshWorkerAgentSession(runningUnsettledId, () => false, false, scope),
    ).rejects.toBeInstanceOf(WorkerRefreshRejectedError);

    // 4. Internal and missing-handle sessions -> still rejected.
    await expect(
      manager.refreshWorkerAgentSession(internalId, () => false, false, scope),
    ).rejects.toBeInstanceOf(WorkerRefreshRejectedError);
    await expect(
      manager.refreshWorkerAgentSession(missingHandleId, () => false, false, scope),
    ).rejects.toBeInstanceOf(WorkerRefreshRejectedError);

    // 5. Mixed sessions: active idle session still reloads normally while stopped & history return next-start.
    const created = await manager.createAgent({ provider: "codex", cwd: root }, activeIdleId, {
      workspaceId: "wks_1",
    });
    created.session!.canStopRuntime = async () => true;
    const reloaded = await manager.refreshWorkerAgentSession(
      activeIdleId,
      () => false,
      false,
      scope,
    );
    expect(reloaded.id).toBe(activeIdleId);
    expect(reloaded.session).not.toBe(created.session);

    // 6. Session replaced/closed while refresh is queued -> rejected instead of refreshing new session or folding to next-start.
    const closing = manager.closeAgent(activeIdleId);
    const queuedRefresh = manager.refreshWorkerAgentSession(
      activeIdleId,
      () => false,
      false,
      scope,
    );
    await expect(queuedRefresh).rejects.toBeInstanceOf(WorkerRefreshRejectedError);
    await closing;

    // 7. Stopped record transitions from error -> running between first and second registry read -> rejected (not next-start).
    const origGet = storage.get.bind(storage);
    let errorReadCount = 0;
    storage.get = async (id: string) => {
      const rec = await origGet(id);
      if (id === errorStoppedId && rec) {
        errorReadCount += 1;
        if (errorReadCount >= 2) {
          return { ...rec, lastStatus: "running" };
        }
      }
      return rec;
    };
    try {
      await expect(
        manager.refreshWorkerAgentSession(errorStoppedId, () => false, false, scope),
      ).rejects.toBeInstanceOf(WorkerRefreshRejectedError);
      expect(errorReadCount).toBe(2);
    } finally {
      storage.get = origGet;
    }
  } finally {
    await manager.closeAgent(errorStoppedId).catch(() => undefined);
    await manager.closeAgent(historyErrorId).catch(() => undefined);
    await manager.closeAgent(activeIdleId).catch(() => undefined);
    await manager.flush();
    await storage.flush();
    await rm(root, { recursive: true, force: true });
  }
});

test("loadWorkerAgentSession recreates unmaterialized empty Worker OMP sessions on invalid_launch but fails closed for non-empty sessions", async () => {
  const root = await mkdtemp(path.join(tmpdir(), "agent-loading-empty-omp-"));
  const logger = createTestLogger();
  const storage = new AgentStorage(path.join(root, "agents"), logger);
  const base = createTestAgentClient("omp");
  let createdCount = 0;
  let failCreate = false;
  let failResume = false;
  const ompClient: AgentClient = {
    provider: "omp",
    capabilities: base.capabilities,
    createSession: async (config, launchContext, options) => {
      if (failCreate) {
        throw new WorkerBridgeStartError(
          "invalid_launch",
          "Worker bridge START failed: invalid_launch",
        );
      }
      createdCount += 1;
      const session = await base.createSession(config, launchContext, options);
      const sessionId = `omp-session-${createdCount}`;
      const nativeHandle = `/run/omp-data/omp/sessions/--workspace--/${sessionId}.jsonl`;
      session.describePersistence = () => ({
        provider: "omp",
        sessionId,
        nativeHandle,
        metadata: { cwd: config.cwd },
      });
      return session;
    },
    resumeSession: async (handle, overrides, launchContext, options) => {
      if (failResume) {
        throw new WorkerBridgeStartError(
          "invalid_launch",
          "Worker bridge START failed: invalid_launch",
        );
      }
      return base.resumeSession(handle, overrides, launchContext, options);
    },
    fetchCatalog: async (options) => await base.fetchCatalog(options),
    isAvailable: async () => await base.isAvailable(),
  };
  const manager = new AgentManager({
    clients: { omp: ompClient },
    registry: storage,
    resolveWorkerWorkspaceCwd: async () => "/workspace/project",
    logger,
  });

  const emptyId = "00000000-0000-4000-8000-000000000701";
  const nonEmptyId = "00000000-0000-4000-8000-000000000702";
  const brokenExtId = "00000000-0000-4000-8000-000000000703";
  try {
    // 1. Empty OMP agent: never received a user message and timeline is empty -> recovers with fresh session, preserving createdAt.
    const createdEmpty = await manager.createAgent(
      { provider: "omp", cwd: "/workspace/project", title: "Empty OMP" },
      emptyId,
      { workspaceId: "wks_1", labels: { team: "ap" } },
    );
    const originalCreatedAt = createdEmpty.createdAt.toISOString();
    await manager.closeAgent(emptyId);
    await manager.flush();

    failResume = true;
    const recovered = await manager.loadWorkerAgentSession(emptyId, { purpose: "interactive" });
    expect(recovered.id).toBe(emptyId);
    expect(recovered.createdAt.toISOString()).toBe(originalCreatedAt);
    expect(recovered.labels).toEqual({ team: "ap" });
    expect(recovered.persistence?.sessionId).toBe("omp-session-2");
    await manager.flush();
    expect((await storage.get(emptyId))?.persistence?.sessionId).toBe("omp-session-2");

    // 2. Non-empty OMP agent (has timeline / lastUserMessageAt): MUST fail closed on invalid_launch.
    failResume = false;
    await manager.createAgent({ provider: "omp", cwd: "/workspace/project" }, nonEmptyId, {
      workspaceId: "wks_1",
    });
    await manager.runAgent(nonEmptyId, "hello");
    await manager.closeAgent(nonEmptyId);
    await manager.flush();

    failResume = true;
    const countBeforeNonEmpty = createdCount;
    await expect(
      manager.loadWorkerAgentSession(nonEmptyId, { purpose: "interactive" }),
    ).rejects.toBeInstanceOf(WorkerBridgeStartError);
    expect(createdCount).toBe(countBeforeNonEmpty);

    // 3. Empty OMP agent when fresh create ALSO fails invalid_launch (e.g. missing extension): surfaces invalid_launch.
    failResume = false;
    await manager.createAgent({ provider: "omp", cwd: "/workspace/project" }, brokenExtId, {
      workspaceId: "wks_1",
    });
    await manager.closeAgent(brokenExtId);
    await manager.flush();

    failResume = true;
    failCreate = true;
    await expect(
      manager.loadWorkerAgentSession(brokenExtId, { purpose: "interactive" }),
    ).rejects.toBeInstanceOf(WorkerBridgeStartError);
  } finally {
    await Promise.all([
      manager.closeAgent(emptyId).catch(() => undefined),
      manager.closeAgent(nonEmptyId).catch(() => undefined),
      manager.closeAgent(brokenExtId).catch(() => undefined),
    ]);
    await manager.flush().catch(() => undefined);
    await storage.flush().catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  }
});

test("loadAgentHistory serves stored Worker native timelines without spawning provider sessions and still enforces workspace checks", async () => {
  const root = await mkdtemp(path.join(tmpdir(), "agent-loading-worker-stored-history-"));
  const logger = createTestLogger();
  const storage = new AgentStorage(path.join(root, "agents"), logger);
  const base = createTestAgentClient("omp");
  let resumeCalls = 0;
  let workspaceAllowed = true;
  const ompClient: AgentClient = {
    provider: "omp",
    capabilities: base.capabilities,
    createSession: base.createSession.bind(base),
    resumeSession: async (...args) => {
      resumeCalls += 1;
      return base.resumeSession(...args);
    },
    fetchCatalog: base.fetchCatalog.bind(base),
    isAvailable: base.isAvailable.bind(base),
  };
  const manager = new AgentManager({
    clients: { omp: ompClient },
    registry: storage,
    resolveWorkerWorkspaceCwd: async () => {
      if (!workspaceAllowed) throw new Error("Untrusted Worker workspace");
      return "/workspace/project";
    },
    logger,
  });

  const agentId = "00000000-0000-4000-8000-000000000704";
  try {
    await manager.createAgent({ provider: "omp", cwd: "/workspace/project" }, agentId, {
      workspaceId: "wks_1",
    });
    await manager.runAgent(agentId, "hello");
    await manager.closeAgent(agentId);
    await manager.flush();

    const stored = await loadAgentHistory(agentId, {
      agentManager: manager,
      agentStorage: storage,
      logger,
      requirePersistence: true,
    });
    expect(stored).toMatchObject({ kind: "stored", record: { id: agentId } });
    expect(resumeCalls).toBe(0);
    expect(manager.getAgent(agentId)).toBeNull();

    // Workspace rejection is still enforced even when SQLite holds the timeline.
    workspaceAllowed = false;
    await expect(
      loadAgentHistory(agentId, {
        agentManager: manager,
        agentStorage: storage,
        logger,
        requirePersistence: true,
      }),
    ).rejects.toThrow("Untrusted Worker workspace");
    expect(resumeCalls).toBe(0);
  } finally {
    await manager.closeAgent(agentId).catch(() => undefined);
    await manager.flush().catch(() => undefined);
    await storage.flush().catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  }
});

test("loadWorkerAgentSession flushes newly materialized Codex thread persistence instead of rejecting live session", async () => {
  const root = await mkdtemp(path.join(tmpdir(), "agent-loading-codex-live-flush-"));
  const logger = createTestLogger();
  const storage = new AgentStorage(path.join(root, "agents"), logger);
  const base = createTestAgentClient("codex");
  let savedThreadId: string | null = null;
  let emitStreamEvent: ((event: import("./agent-sdk-types.js").AgentStreamEvent) => void) | null =
    null;
  const codexClient: AgentClient = {
    provider: "codex",
    capabilities: base.capabilities,
    createSession: async (config, launchContext, options) => {
      const session = await base.createSession(config, launchContext, options);
      const origSubscribe = session.subscribe.bind(session);
      session.subscribe = (callback) => {
        emitStreamEvent = callback;
        return origSubscribe(callback);
      };
      session.describePersistence = () =>
        savedThreadId ? { provider: "codex", sessionId: savedThreadId } : null;
      session.getRuntimeInfo = async () => ({
        provider: "codex",
        sessionId: savedThreadId,
        modeId: null,
        model: null,
      });
      return session;
    },
    resumeSession: base.resumeSession.bind(base),
    fetchCatalog: base.fetchCatalog.bind(base),
    isAvailable: base.isAvailable.bind(base),
  };
  const manager = new AgentManager({
    clients: { codex: codexClient },
    registry: storage,
    resolveWorkerWorkspaceCwd: async () => "/workspace/project",
    logger,
  });

  const agentId = "00000000-0000-4000-8000-000000000705";
  try {
    await manager.createAgent({ provider: "codex", cwd: "/workspace/project" }, agentId, {
      workspaceId: "wks_1",
    });
    expect((await storage.get(agentId))?.persistence).toBeNull();

    // Simulate Codex materializing its thread on first turn and calling loadWorkerAgentSession immediately without manual flush.
    savedThreadId = "thread-materialized-1";
    emitStreamEvent?.({
      type: "thread_started",
      provider: "codex",
      sessionId: savedThreadId,
    });

    const loaded = await manager.loadWorkerAgentSession(agentId, { purpose: "interactive" });
    expect(loaded.persistence?.sessionId).toBe(savedThreadId);
    expect((await storage.get(agentId))?.persistence?.sessionId).toBe(savedThreadId);

    // A genuine handle mismatch on disk must still fail closed.
    const stored = await storage.get(agentId);
    await storage.upsert({
      ...stored!,
      persistence: { provider: "codex", sessionId: "thread-other" },
    });
    await expect(
      manager.loadWorkerAgentSession(agentId, { purpose: "interactive" }),
    ).rejects.toThrow("Live agent no longer matches its saved native session");
  } finally {
    await manager.closeAgent(agentId).catch(() => undefined);
    await manager.flush().catch(() => undefined);
    await storage.flush().catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  }
});
