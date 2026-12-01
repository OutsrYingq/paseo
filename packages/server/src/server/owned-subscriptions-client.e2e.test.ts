import { WebSocket } from "ws";
import {
  DaemonClient as PublicDaemonClient,
  type WebSocketLike,
} from "@getpaseo/client/internal/daemon-client";
import { expect, test } from "vitest";
import { createPaseoApi } from "@getpaseo/client";
import { DaemonClient } from "./test-utils/daemon-client.js";
import { createTestPaseoDaemon, type TestPaseoDaemon } from "./test-utils/paseo-daemon.js";
import { mkdtemp, rm } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import pino from "pino";
import type { SessionOutboundMessage } from "@getpaseo/protocol/messages";
import { parseStoredAgentRecord } from "./agent/agent-storage.js";
import { resolveLogicalHostConfigs } from "./logical-host-config.js";
import { LogicalHost } from "./logical-hosts.js";
import {
  createPersistedProjectRecord,
  createPersistedWorkspaceRecord,
} from "./workspace-registry.js";

test("two SDK facades own combined agent lists and disposal preserves the other facade", async () => {
  const daemon = await createTestPaseoDaemon({ mcpEnabled: false });
  const client = new DaemonClient({
    url: `ws://127.0.0.1:${daemon.port}/ws`,
    appVersion: "0.8.0",
    capabilities: { owned_subscriptions: true },
  });
  const admin = new DaemonClient({ url: `ws://127.0.0.1:${daemon.port}/ws`, appVersion: "0.8.0" });
  const app = createPaseoApi(client);
  const plugin = createPaseoApi(client);
  try {
    await admin.connect();
    await client.connect();
    const agent = await admin.createAgent({
      provider: "codex",
      cwd: daemon.staticDir,
      title: "Before",
    });
    const appUpdates: unknown[] = [];
    const pluginUpdates: unknown[] = [];
    app.agents.subscribe((update) => appUpdates.push(update));
    plugin.agents.subscribe((update) => pluginUpdates.push(update));
    const broad = await app.agents.list({ scope: "active", subscribe: {} });
    const filtered = await plugin.agents.list({
      scope: "active",
      filter: { labels: { role: "orchestrator" } },
      page: { limit: 100 },
      subscribe: {},
    });
    expect(broad.subscriptionId).toEqual(expect.any(String));
    expect(filtered.subscriptionId).toEqual(expect.any(String));
    expect(broad.subscriptionId).not.toBe(filtered.subscriptionId);
    expect(filtered.entries).toEqual([]);
    await admin.updateAgent(agent.id, { name: "After" });
    await expect
      .poll(() => appUpdates)
      .toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            kind: "upsert",
            subscriptionId: broad.subscriptionId,
            agent: expect.objectContaining({ id: agent.id, title: "After" }),
          }),
        ]),
      );
    expect(appUpdates).not.toEqual(
      expect.arrayContaining([expect.objectContaining({ kind: "remove" })]),
    );
    expect(pluginUpdates).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          kind: "remove",
          subscriptionId: filtered.subscriptionId,
          agentId: agent.id,
        }),
      ]),
    );
    await plugin.dispose();
    const before = pluginUpdates.length;
    await admin.updateAgent(agent.id, { name: "Still observed" });
    await expect
      .poll(() => appUpdates)
      .toEqual(
        expect.arrayContaining([
          expect.objectContaining({ agent: expect.objectContaining({ title: "Still observed" }) }),
        ]),
      );
    expect(pluginUpdates).toHaveLength(before);
  } finally {
    await client.close();
    await admin.close();
    await daemon.close();
  }
});

test("public SDK scope cancellation during bootstrap releases the returned ID", async () => {
  const daemon = await createTestPaseoDaemon({ mcpEnabled: false });
  const client = new DaemonClient({ url: `ws://127.0.0.1:${daemon.port}/ws` });
  const lifetime = new AbortController();
  const api = createPaseoApi(client, { signal: lifetime.signal });
  try {
    await client.connect();
    const listing = api.agents.list({ subscribe: {} });
    lifetime.abort();
    await expect(listing).rejects.toThrow("released");
    await api.dispose();
    const { diagnostic } = await client.collectDiagnostics();
    expect(diagnostic).toContain("Source registrations: 0");
    expect(diagnostic).toContain("Producer listeners: 0");
    await expect(api.agents.list({ subscribe: {} })).rejects.toThrow("disposed");
  } finally {
    await client.close();
    await daemon.close();
  }
});

test("a restored public SDK timeline leaves missed history to the consumer", async () => {
  const daemon = await createTestPaseoDaemon({ mcpEnabled: false });
  const sockets: WebSocket[] = [];
  const makeClient = (observer: boolean) =>
    new PublicDaemonClient({
      url: `ws://127.0.0.1:${daemon.port}/ws`,
      clientId: observer ? "timeline-observer" : "timeline-actor",
      appVersion: "0.8.0",
      reconnect: { enabled: false },
      webSocketFactory: (url) => {
        const socket = new WebSocket(url);
        if (observer) {
          sockets.push(socket);
        }
        return socket as unknown as WebSocketLike;
      },
    });
  const observer = makeClient(true);
  const actor = makeClient(false);
  const api = createPaseoApi(observer);
  const received: unknown[] = [];
  try {
    await actor.connect();
    await observer.connect();
    const agent = await actor.createAgent({
      provider: "codex",
      cwd: daemon.staticDir,
      title: "Reconnect review",
    });
    const handle = api.agents.ref(agent.id);
    const subscription = handle.timeline.subscribe((event) => received.push(event));
    await subscription.ready;
    await actor.sendMessage(agent.id, "before-outage");
    await actor.waitForFinish(agent.id);
    await expect.poll(() => JSON.stringify(received)).toContain("before-outage");
    const cached = await handle.timeline.refetch();
    expect(cached.endCursor).not.toBeNull();
    const oldId = subscription.subscriptionId;
    sockets[0]!.terminate();
    await expect.poll(() => observer.getConnectionState().status).not.toBe("connected");
    await actor.sendMessage(agent.id, "during-outage");
    await actor.waitForFinish(agent.id);
    await observer.connect();
    await expect
      .poll(() => subscription.subscriptionId)
      .toSatisfy((id: unknown) => typeof id === "string" && id !== oldId);
    await expect.poll(() => JSON.stringify(received)).toContain("subscription_restored");
    expect(JSON.stringify(received)).not.toContain("during-outage");
    await actor.sendMessage(agent.id, "after-outage");
    await actor.waitForFinish(agent.id);
    await expect.poll(() => JSON.stringify(received)).toContain("after-outage");
    const history = await handle.timeline.refetch({
      direction: "after",
      cursor: cached.endCursor!,
      projection: "projected",
    });
    expect(JSON.stringify(history)).toContain("during-outage");
    expect(JSON.stringify(received)).not.toContain("during-outage");
  } finally {
    await api.dispose();
    await observer.close();
    await actor.close();
    await daemon.close();
  }
});

test("logical Hosts persist and deliver only their authenticated records", async () => {
  const passwordA = randomUUID(); // Eligible for both Authorization and the WS subprotocol.
  const passwordB = `${randomUUID()} password`; // Only the hello credential can carry it.
  const logicalHosts = resolveLogicalHostConfigs({
    PASEO_LOGICAL_HOSTS: JSON.stringify([
      {
        host: "a.test",
        hostname: "Worker A",
        scope: "a",
        serverId: "srv_worker_a",
        passwordEnv: "TEST_A",
      },
      {
        host: "b.test",
        hostname: "Worker B",
        scope: "b",
        serverId: "srv_worker_b",
        passwordEnv: "TEST_B",
      },
    ]),
    TEST_A: passwordA,
    TEST_B: passwordB,
  })!;
  const root = await mkdtemp(join(tmpdir(), "paseo-logical-hosts-"));
  const options = { logicalHosts, paseoHomeRoot: root, staticDir: root, cleanup: false };
  const workspaceId = "wks_shared";
  const agentId = "agt_shared";
  const projectId = "prj_shared";
  const timestamp = "2026-01-01T00:00:00.000Z";
  const clients: PublicDaemonClient[] = [];
  const makeClient = (
    port: number,
    host: string,
    password: string,
    clientId: string,
    sockets?: WebSocket[],
  ) => {
    const client = new PublicDaemonClient({
      url: `ws://127.0.0.1:${port}/ws`,
      clientId,
      appVersion: "0.18.2",
      password,
      reconnect: { enabled: false },
      webSocketFactory: (url, socketOptions) => {
        const socket = new WebSocket(url, socketOptions?.protocols, {
          headers: { ...socketOptions?.headers, Host: host },
        });
        sockets?.push(socket);
        return socket as unknown as WebSocketLike;
      },
    });
    clients.push(client);
    return client;
  };
  let daemon: TestPaseoDaemon | undefined;
  try {
    for (const entry of logicalHosts) {
      const scope = new LogicalHost(entry, join(root, ".paseo"), pino({ level: "silent" }));
      const cwd = "/workspace";
      await scope.projects.upsert(
        createPersistedProjectRecord({
          projectId,
          kind: "git",
          rootPath: cwd,
          displayName: entry.hostname,
          createdAt: timestamp,
          updatedAt: timestamp,
        }),
      );
      await scope.workspaces.upsert(
        createPersistedWorkspaceRecord({
          workspaceId,
          projectId,
          cwd,
          kind: "local_checkout",
          displayName: entry.hostname,
          title: entry.hostname,
          createdAt: timestamp,
          updatedAt: timestamp,
        }),
      );
      await scope.agents.upsert(
        parseStoredAgentRecord({
          id: agentId,
          workspaceId,
          cwd,
          provider: "codex",
          title: entry.hostname,
          createdAt: timestamp,
          updatedAt: timestamp,
          lastStatus: "running",
        }),
      );
    }
    daemon = await createTestPaseoDaemon(options);
    const aSockets: WebSocket[] = [];
    const a = makeClient(daemon.port, "a.test", passwordA, "same-client", aSockets);
    const b = makeClient(daemon.port, "b.test", passwordB, "same-client");
    const editor = makeClient(daemon.port, "a.test", passwordA, "separate-editor");
    const unknown = makeClient(daemon.port, "unknown.test", passwordA, "unknown-host");
    const wrong = makeClient(daemon.port, "b.test", passwordA, "wrong-password");
    await Promise.all([a.connect(), b.connect(), editor.connect()]);
    await expect(unknown.connect()).rejects.toThrow();
    await expect(wrong.connect()).rejects.toMatchObject({ reason: "incorrect_password" });
    expect(unknown.getLastServerInfoMessage()).toBeNull();
    expect(a.getLastServerInfoMessage()?.serverId).toBe("srv_worker_a");
    expect(b.getLastServerInfoMessage()?.serverId).toBe("srv_worker_b");
    expect(a.getLastServerInfoMessage()?.sourceId).not.toBe(b.getLastServerInfoMessage()?.sourceId);
    expect(a.getLastServerInfoMessage()?.features?.agentConfigApply).not.toBe(true);

    const aUpdates: SessionOutboundMessage[] = [];
    const bUpdates: SessionOutboundMessage[] = [];
    for (const [client, updates] of [
      [a, aUpdates],
      [b, bUpdates],
    ] as const) {
      client.subscribeRawMessages((message) => updates.push(message));
    }
    const aAgents = a.observeAgents({ scope: "active", sync: {} });
    const bAgents = b.observeAgents({ scope: "active", sync: {} });
    const aWorkspaces = a.observeWorkspaces({ sync: {} });
    const bWorkspaces = b.observeWorkspaces({ sync: {} });
    const [agentsA, agentsB, workspacesA, workspacesB] = await Promise.all([
      aAgents.ready,
      bAgents.ready,
      aWorkspaces.ready,
      bWorkspaces.ready,
      a.observeEvents(["status.daemon_config_changed"]).ready,
      b.observeEvents(["status.daemon_config_changed"]).ready,
    ]);
    expect(agentsA.entries.map(({ agent }) => [agent.id, agent.title])).toEqual([
      [agentId, "Worker A"],
    ]);
    expect(agentsB.entries.map(({ agent }) => [agent.id, agent.title])).toEqual([
      [agentId, "Worker B"],
    ]);
    expect(agentsA.entries[0]?.agent).toMatchObject({
      status: "closed",
      providerUnavailable: true,
    });
    expect(workspacesA.entries.map(({ id, title }) => [id, title])).toEqual([
      [workspaceId, "Worker A"],
    ]);
    expect(workspacesB.entries.map(({ id, title }) => [id, title])).toEqual([
      [workspaceId, "Worker B"],
    ]);

    const patch = (model: string, enabled: boolean) => ({
      agentProfiles: [{ id: "review", name: "Review", provider: "codex", model }],
      providers: {
        codex: { models: [{ id: model, label: model, isDefault: true }], paseoTools: { enabled } },
      },
    });
    const patchA = patch("model-a", true);
    const patchB = patch("model-b", false);
    await Promise.all([editor.patchDaemonConfig(patchA), b.patchDaemonConfig(patchB)]);
    await editor.updateAgent(agentId, { name: "renamed-agent-a" });
    await editor.setWorkspaceTitle(workspaceId, "renamed-workspace-a");
    await b.setWorkspaceTitle(workspaceId, "renamed-workspace-b");
    const expectUpdates = (
      updates: SessionOutboundMessage[],
      model: string,
      workspaceTitle: string,
    ) =>
      expect
        .poll(() => updates)
        .toEqual(
          expect.arrayContaining([
            expect.objectContaining({
              type: "status",
              payload: expect.objectContaining({
                status: "daemon_config_changed",
                config: expect.objectContaining({
                  agentProfiles: [expect.objectContaining({ name: "Review", model })],
                }),
              }),
            }),
            expect.objectContaining({
              type: "workspace_update",
              payload: expect.objectContaining({
                workspace: expect.objectContaining({ id: workspaceId, title: workspaceTitle }),
              }),
            }),
          ]),
        );
    await expectUpdates(aUpdates, "model-a", "renamed-workspace-a");
    await expectUpdates(bUpdates, "model-b", "renamed-workspace-b");
    await expect
      .poll(() => aUpdates)
      .toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            type: "agent_update",
            payload: expect.objectContaining({
              agent: expect.objectContaining({ id: agentId, title: "renamed-agent-a" }),
            }),
          }),
        ]),
      );
    expect(JSON.stringify(aUpdates)).not.toMatch(/model-b|renamed-workspace-b/);
    expect(JSON.stringify(bUpdates)).not.toMatch(/model-a|renamed-workspace-a|renamed-agent-a/);
    await expect(a.fetchAgentTimeline(agentId)).rejects.toThrow(/unavailable on a logical Host/);
    expect((await fetch(`http://127.0.0.1:${daemon.port}/api/status`)).status).toBe(404);

    const oldSubscription = aAgents.subscriptionId;
    aSockets[0]!.terminate();
    await expect.poll(() => a.isConnected).toBe(false);
    await a.connect();
    await expect
      .poll(() => aAgents.subscriptionId)
      .toSatisfy((id: unknown) => typeof id === "string" && id !== oldSubscription);
    await expect(a.getDaemonConfig()).resolves.toMatchObject({ config: patchA });
    await expect(b.getDaemonConfig()).resolves.toMatchObject({ config: patchB });

    await Promise.all(clients.map((client) => client.close()));
    await daemon.daemon.stop();
    daemon = undefined;
    daemon = await createTestPaseoDaemon(options);
    const restartedA = makeClient(daemon.port, "a.test", passwordA, "same-client");
    const restartedB = makeClient(daemon.port, "b.test", passwordB, "same-client");
    await Promise.all([restartedA.connect(), restartedB.connect()]);
    expect(restartedA.getLastServerInfoMessage()?.serverId).toBe("srv_worker_a");
    expect(restartedB.getLastServerInfoMessage()?.serverId).toBe("srv_worker_b");
    await expect(restartedA.getDaemonConfig()).resolves.toMatchObject({ config: patchA });
    await expect(restartedB.getDaemonConfig()).resolves.toMatchObject({ config: patchB });
    const [storedA, storedB, storedWorkspacesA, storedWorkspacesB] = await Promise.all([
      restartedA.fetchAgents({ scope: "active" }),
      restartedB.fetchAgents({ scope: "active" }),
      restartedA.fetchWorkspaces(),
      restartedB.fetchWorkspaces(),
    ]);
    expect(storedA.entries.map(({ agent }) => agent.title)).toEqual(["renamed-agent-a"]);
    expect(storedB.entries.map(({ agent }) => agent.title)).toEqual(["Worker B"]);
    expect(storedWorkspacesA.entries.map(({ title }) => title)).toEqual(["renamed-workspace-a"]);
    expect(storedWorkspacesB.entries.map(({ title }) => title)).toEqual(["renamed-workspace-b"]);
  } finally {
    await Promise.allSettled(clients.map((client) => client.close()));
    try {
      await daemon?.daemon.stop();
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  }
}, 30_000);
