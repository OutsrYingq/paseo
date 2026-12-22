import { copyFile, mkdir, readdir, readFile, writeFile } from "node:fs/promises";
import { get } from "node:https";
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import pino from "pino";
import { WebSocket } from "ws";
import {
  DaemonClient as PublicDaemonClient,
  type WebSocketLike,
} from "@getpaseo/client/internal/daemon-client";
import type { SessionOutboundMessage } from "@getpaseo/protocol/messages";
import { expect, test, vi } from "vitest";
import { createPaseoApi } from "@getpaseo/client";
import { createTempDir, removeTempDir } from "../test-utils/temp-dir.js";
import { AgentManager, type ManagedAgent } from "./agent/agent-manager.js";
import { parseStoredAgentRecord } from "./agent/agent-storage.js";
import { ApConversations } from "./ap-conversations.js";
import { CentralWorkerHosts, LogicalHost } from "./logical-hosts.js";
import { fingerprintRequest, MessageReceipts } from "./message-receipts/index.js";
import { PaseoAdmissionClient } from "./paseo-admission.js";
import { loadPersistedConfig } from "./persisted-config.js";
import { Session } from "./session.js";
import { DaemonClient } from "./test-utils/daemon-client.js";
import { createPaseoAdmissionFixture } from "./test-utils/paseo-admission-fixture.js";
import { createTestPaseoDaemon, type TestPaseoDaemon } from "./test-utils/paseo-daemon.js";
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
      cwd: daemon.workDir,
      title: "Before",
      labels: { role: "orchestrator" },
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
    expect(filtered.entries.map((entry) => entry.agent.id)).toEqual([agent.id]);
    await admin.updateAgent(agent.id, { name: "After", labels: { role: "worker" } });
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
    await expect
      .poll(() => pluginUpdates)
      .toEqual(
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
      cwd: daemon.workDir,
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

test("a missing accepted Run receipt is uncertain while an HTTP conflict stays a rejection", async () => {
  const root = await createTempDir("paseo-ap-receipt-", { cleanup: "manual" });
  const cp = await createPaseoAdmissionFixture(root);
  try {
    let status = 202;
    const worker = {
      workerId: "ctr-00000000000a",
      serverId: "srv_00000000000a",
      password: randomUUID(),
      workerProviders: ["omp"] as const,
      target: { url: "wss://worker.test/v1/process", podUid: "a", tlsServerName: "worker.test" },
      conversations: () => ({ status, output: { toJSON: () => undefined } }),
    };
    cp.workers.set("a.test", worker);
    const client = await PaseoAdmissionClient.create(cp.config);
    const api = new ApConversations((suffix, signal, payload) =>
      client.requestAgentConversations(worker, suffix, signal, payload),
    );
    const send = () =>
      api.startRun("c", { input: "hello", messageId: "m" }, new AbortController().signal);
    await expect(send()).rejects.toThrow("operation outcome is unknown");
    status = 409;
    await expect(send()).rejects.toThrow("conflicts with its current state");
  } finally {
    await cp.close();
    await removeTempDir(root);
  }
});

test("an unattached Worker generation retires after its last accepted operation settles", async () => {
  const root = await createTempDir("paseo-worker-drain-", { cleanup: "manual" });
  const cp = await createPaseoAdmissionFixture(root);
  const hosts = new CentralWorkerHosts(
    await PaseoAdmissionClient.create(cp.config),
    root,
    pino({ level: "silent" }),
  );
  const work = Promise.withResolvers<void>();
  try {
    const worker = {
      workerId: "ctr-00000000000a",
      serverId: "srv_00000000000a",
      password: randomUUID(),
      workerProviders: ["codex"] as const,
      target: { url: "wss://worker.test/v1/process", podUid: "a", tlsServerName: "worker.test" },
    };
    cp.workers.set("a.test", worker);
    const signal = new AbortController().signal;
    const first = await hosts.admit("a.test", worker.password, signal);
    first.host.track(work.promise);
    first.release();
    const resumed = await hosts.admit("a.test", worker.password, signal);
    expect(resumed.host).toBe(first.host);
    resumed.release();
    expect(first.host.signal.aborted).toBe(false);

    work.resolve();
    await work.promise;
    expect(first.host.signal.aborted).toBe(true);
    const reopened = await hosts.admit("a.test", worker.password, signal);
    expect(reopened.host).not.toBe(first.host);
    expect(reopened.host.identity.serverId).toBe(worker.serverId);
    reopened.release();
  } finally {
    work.resolve();
    await hosts.close();
    await cp.close();
    await removeTempDir(root);
  }
});

test("the Worker state stream retires released hosts and reclaims only permanently purged state", async () => {
  const root = await createTempDir("paseo-worker-purge-", { cleanup: "manual" });
  const cp = await createPaseoAdmissionFixture(root);
  const client = await PaseoAdmissionClient.create(cp.config);
  const hosts = new CentralWorkerHosts(client, root, pino({ level: "silent" }));
  const signal = new AbortController().signal;
  const worker = {
    workerId: "ctr-00000000000a",
    serverId: "srv_00000000000a",
    password: randomUUID(),
    workerProviders: ["codex"] as const,
    target: { url: "wss://worker.test/v1/process", podUid: "a", tlsServerName: "worker.test" },
  };
  const other = { ...worker, workerId: "ctr-00000000000b", serverId: "srv_00000000000b" };
  const binding = {
    podUid: "a",
    workspaceId: "work",
    cwd: "/workspace/work",
    workspaceCreatedAt: "2026-01-01T00:00:00.000Z",
    agentCreatedAt: "2026-01-01T00:00:00.000Z",
  };
  const heldRow = (id: string, text: string) => ({
    recipientId: "agent",
    id,
    enqueuedAt: "2026-01-01T00:00:00.000Z",
    text,
    attachments: [],
    source: null,
    unarchive: false,
    clearPendingPermissions: false,
    urgency: null,
    held: true,
    workerBinding: binding,
  });
  try {
    cp.workers.set("a.test", worker);
    cp.workers.set("b.test", other);
    const first = await hosts.admit("a.test", worker.password, signal);
    const second = await hosts.admit("b.test", other.password, signal);
    for (const admitted of [first, second]) {
      await admitted.host.workspaces.upsert(
        createPersistedWorkspaceRecord({
          workspaceId: binding.workspaceId,
          projectId: "prj_work",
          cwd: binding.cwd,
          kind: "directory",
          displayName: "Work",
          title: "Work",
          createdAt: binding.workspaceCreatedAt,
          updatedAt: binding.workspaceCreatedAt,
        }),
      );
      await admitted.host.agents.upsert(
        parseStoredAgentRecord({
          id: "agent",
          workspaceId: binding.workspaceId,
          cwd: binding.cwd,
          provider: "codex",
          title: "Agent",
          createdAt: binding.agentCreatedAt,
          updatedAt: binding.agentCreatedAt,
          lastStatus: "idle",
        }),
      );
    }
    await first.host.agentMessageQueueStore.enqueue(heldRow("held-a", "held on a"));
    await second.host.agentMessageQueueStore.enqueue(heldRow("held-b", "held on b"));

    const savedHome = join(root, "logical-hosts", `host-${worker.workerId}`);
    const savedFile = join(savedHome, "marker");
    await mkdir(savedHome, { recursive: true });
    await writeFile(savedFile, "preserved");
    cp.workers.set("a.test", { ...worker, released: true });
    cp.publishWorkerStates();
    await expect.poll(() => first.host.signal.reason).toContain("Worker is released");
    expect(await readFile(savedFile, "utf8")).toBe("preserved");
    expect(second.host.signal.aborted).toBe(false);
    first.release();

    // Waking the released Worker preserves its per-host SQLite held queue.
    cp.workers.set("a.test", { ...worker, target: { ...worker.target, podUid: "a-woken" } });
    const woken = await hosts.admit("a.test", worker.password, signal);
    const wokenRows = await woken.host.agentMessageQueueStore.listByRecipient("agent");
    expect(wokenRows.map((row) => row.id)).toEqual(["held-a"]);
    woken.release();

    // Permanently deleting Host A purges its directory (including paseo.db) while leaving Host B intact.
    cp.disconnectWorkerStateStreams();
    cp.workers.delete("a.test");
    await expect
      .poll(
        () =>
          readFile(savedFile, "utf8").then(
            () => "exists",
            (err: NodeJS.ErrnoException) => err.code,
          ),
        { timeout: 5_000 },
      )
      .toBe("ENOENT");
    const otherRows = await second.host.agentMessageQueueStore.listByRecipient("agent");
    expect(otherRows.map((row) => row.id)).toEqual(["held-b"]);
    second.release();
  } finally {
    await hosts.close();
    await cp.close();
    await removeTempDir(root);
  }
});

test("CP admission scopes records and subscriptions across reconnect and Pod replacement", async () => {
  const passwordA = randomUUID(); // Eligible for both Authorization and the WS subprotocol.
  const passwordB = `${randomUUID()} password`; // Only the hello credential can carry it.
  const entries = [
    {
      host: "a.test",
      scope: "ctr-00000000000a",
      serverId: "srv_00000000000a",
      hostname: "Worker A",
      password: passwordA,
    },
    {
      host: "b.test",
      scope: "ctr-00000000000b",
      serverId: "srv_00000000000b",
      hostname: "Worker B",
      password: passwordB,
    },
  ] as const;
  const root = await createTempDir("paseo-logical-hosts-", { cleanup: "manual" });
  const cp = await createPaseoAdmissionFixture(root);
  const listenerTLSDirectory = join(root, "central-listener-tls");
  await cp.workerCertificate(listenerTLSDirectory, "workerops");
  await Promise.all([
    copyFile(join(listenerTLSDirectory, "server.pem"), join(listenerTLSDirectory, "tls.crt")),
    copyFile(join(listenerTLSDirectory, "server.key"), join(listenerTLSDirectory, "tls.key")),
  ]);
  const ca = await readFile(join(listenerTLSDirectory, "ca.pem"));
  const tls = { ca, servername: "workerops.test" };
  const httpStatus = (port: number, path: string) =>
    new Promise<number | undefined>((resolve, reject) => {
      get(`https://127.0.0.1:${port}${path}`, tls, (res) => {
        res.resume();
        resolve(res.statusCode);
      }).on("error", reject);
    });
  const options = {
    paseoAdmission: { ...cp.config, listenerTLSDirectory },
    paseoHomeRoot: root,
    workDir: root,
    cleanup: false,
  };
  const workspaceId = "wks_shared";
  const agentId = "agt_shared";
  const archivedAgentId = "agt_previously_archived";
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
      url: `wss://127.0.0.1:${port}/ws`,
      clientId,
      appVersion: "0.22.2",
      password,
      reconnect: { enabled: false },
      webSocketFactory: (url, socketOptions) => {
        const socket = new WebSocket(url, socketOptions?.protocols, {
          ...tls,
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
    daemon = await createTestPaseoDaemon(options);
    expect(await httpStatus(daemon.port, "/api/health")).toBe(200);
    expect(cp.admitCount).toBe(0);
    for (const entry of entries) {
      cp.workers.set(entry.host, {
        workerId: entry.scope,
        serverId: entry.serverId,
        password: entry.password,
        workerProviders: entry.host === "a.test" ? ["codex"] : ["codex", "omp"],
        target: {
          url: "wss://worker.test:4601/v1/process",
          podUid: entry.scope,
          tlsServerName: "worker.test",
        },
      });
      const scope = new LogicalHost(entry, join(root, ".paseo"), pino({ level: "silent" }));
      try {
        const cwd = "/workspace";
        await scope.projects.upsert(
          createPersistedProjectRecord({
            projectId,
            kind: "non_git",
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
            kind: "directory",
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
            lastStatus: "idle",
          }),
        );
        await scope.agents.upsert(
          parseStoredAgentRecord({
            id: archivedAgentId,
            workspaceId,
            cwd,
            provider: "codex",
            title: "Earlier conversation",
            createdAt: timestamp,
            updatedAt: timestamp,
            archivedAt: timestamp,
            lastStatus: "closed",
          }),
        );
      } finally {
        await scope.close();
      }
    }
    const aSockets: WebSocket[] = [];
    const a = makeClient(daemon.port, "a.test", passwordA, "same-client", aSockets);
    const b = makeClient(daemon.port, "b.test", passwordB, "same-client");
    const editor = makeClient(daemon.port, "a.test", passwordA, "separate-editor");
    const unknown = makeClient(daemon.port, "unknown.test", passwordA, "unknown-host");
    const wrong = makeClient(daemon.port, "b.test", passwordA, "wrong-password");
    const released = makeClient(daemon.port, "b.test", passwordB, "released-worker");
    const workerB = cp.workers.get("b.test")!;
    cp.workers.set("b.test", { ...workerB, released: true });
    await expect(wrong.connect()).rejects.toMatchObject({ reason: "incorrect_password" });
    await expect(released.connect()).rejects.toThrow(
      /Worker is released. Wake it in AgentPlatform/,
    );
    expect(released.getLastServerInfoMessage()).toBeNull();
    await expect(unknown.connect()).rejects.toThrow();
    cp.workers.set("b.test", workerB);
    await Promise.all([a.connect(), b.connect(), editor.connect()]);
    expect(unknown.getLastServerInfoMessage()).toBeNull();
    expect(a.getLastServerInfoMessage()?.serverId).toBe(entries[0].serverId);
    const sourceA = a.getLastServerInfoMessage()?.sourceId;
    expect(sourceA).toEqual(expect.any(String));
    expect(b.getLastServerInfoMessage()?.serverId).toBe(entries[1].serverId);
    expect(a.getLastServerInfoMessage()?.sourceId).not.toBe(b.getLastServerInfoMessage()?.sourceId);
    const workerFeatures = a.getLastServerInfoMessage()!.features!;
    expect(workerFeatures.agentConfigApply).toBe(true);
    expect(workerFeatures.agentMessageQueue).toBe(true);
    expect(workerFeatures.daemonToolsConfig).toBeUndefined();
    expect(workerFeatures.skillManagement).toBeUndefined();
    await expect(a.getDaemonConfig()).resolves.toMatchObject({
      config: {
        tools: {
          enabled: true,
          groups: { orchestration: true, schedules: false, changeRequests: false, browser: false },
        },
        mcp: { enabled: false, injectIntoAgents: true },
        browserTools: { enabled: false },
        appendSystemPrompt: "",
      },
    });
    await expect(
      a.patchDaemonConfig({ mcp: { enabled: true, injectIntoAgents: false } }),
    ).rejects.toThrow(/Unsupported daemon configuration/);
    await expect(a.patchDaemonConfig({ usage: { enabled: true } })).rejects.toThrow(
      /Unsupported daemon configuration/,
    );
    await expect(a.getDaemonConfig()).resolves.toMatchObject({
      config: { mcp: { enabled: false, injectIntoAgents: true } },
    });

    const providerEnablement = async (client: PublicDaemonClient) =>
      Object.fromEntries(
        (await client.getProvidersSnapshot()).entries.map(({ provider, enabled, status }) => {
          expect(status).not.toBe("loading");
          return [provider, enabled];
        }),
      );
    expect(a.getLastServerInfoMessage()?.features?.providersSnapshot).toBe(true);
    await expect(providerEnablement(a)).resolves.toEqual({ codex: true });
    await expect(providerEnablement(b)).resolves.toEqual({ codex: true, omp: true });
    await expect(a.patchDaemonConfig({ providers: { omp: { enabled: true } } })).rejects.toThrow(
      /not installed on this Worker/,
    );
    const disabledB = await b.patchDaemonConfig({ providers: { omp: { enabled: false } } });
    expect(disabledB.config.providers).toEqual({
      codex: { enabled: true },
      omp: { enabled: false },
    });
    await expect(providerEnablement(b)).resolves.toEqual({ codex: true, omp: false });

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
    const patchA = {
      ...patch("model-a", true),
      mcp: { injectIntoAgents: false },
      browserTools: { enabled: true },
      appendSystemPrompt: "Worker A instructions",
    };
    const patchB = {
      ...patch("model-b", false),
      mcp: { injectIntoAgents: true },
      browserTools: { enabled: false },
      appendSystemPrompt: "",
    };
    const [savedA] = await Promise.all([
      editor.patchDaemonConfig(patchA),
      b.patchDaemonConfig(patchB),
    ]);
    expect(savedA.config).toMatchObject({ ...patchA, mcp: { ...patchA.mcp, enabled: false } });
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
    const projectName = "Orchard maintainer";
    await expect(editor.renameProject(projectId, ` ${projectName} `)).resolves.toEqual({
      customName: projectName,
    });
    const { pinnedAt } = await editor.setWorkspacePinned(workspaceId, true);
    await expect
      .poll(() => aUpdates)
      .toContainEqual(
        expect.objectContaining({
          type: "workspace_update",
          payload: expect.objectContaining({
            workspace: expect.objectContaining({ id: workspaceId, pinnedAt }),
          }),
        }),
      );
    await editor.markWorkspaceUnread(workspaceId);
    await expect
      .poll(async () => (await a.fetchAgent({ agentId }))?.agent.requiresAttention)
      .toBe(true);
    await editor.clearAgentAttention(agentId);
    await expect
      .poll(async () => (await a.fetchAgent({ agentId }))?.agent.requiresAttention)
      .toBe(false);
    await editor.markWorkspaceUnread(workspaceId);
    await editor.clearWorkspaceAttention(workspaceId);
    await expect
      .poll(async () => (await a.fetchAgent({ agentId }))?.agent.requiresAttention)
      .toBe(false);
    const history = await a.fetchAgentHistory({ search: projectName, page: { limit: 1 } });
    expect(history.entries.map(({ agent }) => agent.id)).toEqual([agentId]);
    expect(history.pageInfo.nextCursor).toEqual(expect.any(String));
    const older = await a.fetchAgentHistory({
      search: projectName,
      page: { limit: 1, cursor: history.pageInfo.nextCursor! },
    });
    expect(older.entries.map(({ agent }) => [agent.id, agent.archivedAt])).toEqual([
      [archivedAgentId, timestamp],
    ]);
    expect((await b.fetchAgentHistory({ search: projectName })).entries).toEqual([]);
    await expect(a.readFile("/workspace/unregistered", "file")).rejects.toThrow(
      /workspace not found/,
    );
    expect(await httpStatus(daemon.port, "/api/status")).toBe(404);

    const oldSubscription = aAgents.subscriptionId;
    aSockets[0]!.terminate();
    await expect.poll(() => a.isConnected).toBe(false);
    await a.connect();
    await expect
      .poll(() => aAgents.subscriptionId)
      .toSatisfy((id: unknown) => typeof id === "string" && id !== oldSubscription);
    await expect(a.getDaemonConfig()).resolves.toMatchObject({ config: patchA });
    await expect(b.getDaemonConfig()).resolves.toMatchObject({ config: patchB });

    // A password change applies to fresh admission. Existing same-Pod sessions stay connected.
    const rotatedPassword = randomUUID();
    const previous = cp.workers.get("a.test")!;
    cp.workers.set("a.test", { ...previous, password: rotatedPassword });
    const rotated = makeClient(daemon.port, "a.test", rotatedPassword, "same-client");
    await rotated.connect();
    const stale = makeClient(daemon.port, "a.test", previous.password, "same-client");
    await expect(stale.connect()).rejects.toThrow();
    expect(a.isConnected).toBe(true);
    expect(editor.isConnected).toBe(true);
    await expect(rotated.getDaemonConfig()).resolves.toMatchObject({ config: patchA });
    expect(b.isConnected).toBe(true);

    const replacement = cp.workers.get("a.test")!;
    cp.workers.set("a.test", {
      ...replacement,
      target: { ...replacement.target, podUid: "replacement" },
    });
    const replaced = makeClient(daemon.port, "a.test", rotatedPassword, "same-client");
    await replaced.connect();
    await expect.poll(() => rotated.isConnected).toBe(false);
    await expect.poll(() => a.isConnected).toBe(false);
    await expect.poll(() => editor.isConnected).toBe(false);
    expect(replaced.getLastServerInfoMessage()?.sourceId).toBe(sourceA);
    await expect(replaced.getDaemonConfig()).resolves.toMatchObject({ config: patchA });

    const current = cp.workers.get("a.test")!;
    cp.workers.set("a.test", { ...current, released: true });
    cp.publishWorkerStates();
    await expect.poll(() => replaced.isConnected).toBe(false);
    expect(replaced.lastError).toContain("Worker is released");
    const releasedClient = makeClient(daemon.port, "a.test", rotatedPassword, "released");
    await expect(releasedClient.connect()).rejects.toThrow();
    expect(b.isConnected).toBe(true);
    cp.workers.set("a.test", current);

    await Promise.all(clients.map((client) => client.close()));
    await daemon.daemon.stop();
    daemon = undefined;
    daemon = await createTestPaseoDaemon(options);
    const restartedA = makeClient(daemon.port, "a.test", rotatedPassword, "same-client");
    const restartedB = makeClient(daemon.port, "b.test", passwordB, "same-client");
    await Promise.all([restartedA.connect(), restartedB.connect()]);
    expect(restartedA.getLastServerInfoMessage()?.serverId).toBe(entries[0].serverId);
    expect(restartedB.getLastServerInfoMessage()?.serverId).toBe(entries[1].serverId);
    await expect(restartedA.getDaemonConfig()).resolves.toMatchObject({ config: patchA });
    await expect(restartedB.getDaemonConfig()).resolves.toMatchObject({
      config: { ...patchB, providers: { ...patchB.providers, omp: { enabled: false } } },
    });
    const clearedA = await restartedA.patchDaemonConfig({ appendSystemPrompt: "" });
    expect(clearedA.config).toMatchObject({ ...patchA, appendSystemPrompt: "" });
    await expect(providerEnablement(restartedB)).resolves.toEqual({ codex: true, omp: false });
    const resetB = await restartedB.patchDaemonConfig({ removeProviders: ["omp"] });
    expect(resetB.config.providers?.omp).toEqual({ enabled: true });
    await expect(providerEnablement(restartedB)).resolves.toEqual({ codex: true, omp: true });
    const storedBProviders = loadPersistedConfig(
      join(root, ".paseo", "logical-hosts", `host-${entries[1].scope}`),
    ).agents?.providers;
    expect(storedBProviders).toEqual(patchB.providers);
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
    expect(storedWorkspacesA.entries[0]).toMatchObject({
      projectDisplayName: "Orchard maintainer",
      pinnedAt: expect.any(String),
    });
    await expect(restartedA.removeProject(projectId)).resolves.toEqual({
      removedWorkspaceIds: [workspaceId],
    });
    expect((await restartedA.fetchWorkspaces()).entries).toEqual([]);
    expect(
      (await restartedA.fetchAgentHistory({ search: "Orchard maintainer" })).entries.map(
        ({ agent }) => [agent.id, agent.archivedAt],
      ),
    ).toEqual([
      [agentId, expect.any(String)],
      [archivedAgentId, timestamp],
    ]);
    expect((await restartedB.fetchWorkspaces()).entries.map(({ id }) => id)).toEqual([workspaceId]);

    // An installed-set change alone fences the old Host even when the Pod did not change.
    cp.workers.set("a.test", { ...current, workerProviders: ["omp", "codex"] });
    const mixed = makeClient(daemon.port, "a.test", rotatedPassword, "mixed-provider-client");
    await mixed.connect();
    await expect(providerEnablement(mixed)).resolves.toEqual({ codex: true, omp: true });
    await expect.poll(() => restartedA.isConnected).toBe(false);

    expect(restartedB.isConnected).toBe(true);
  } finally {
    await Promise.allSettled(clients.map((client) => client.close()));
    try {
      await daemon?.daemon.stop();
    } finally {
      await cp.close();
      await removeTempDir(root);
    }
  }
}, 30_000);

test("AP directory evidence is socket-local and a sent frame can precede rendering", async () => {
  const root = await createTempDir("paseo-ap-socket-", { cleanup: "manual" });
  const cp = await createPaseoAdmissionFixture(root);
  const listenerTLSDirectory = join(root, "listener");
  const delivered = vi.spyOn(Session.prototype, "recordDeliveredAgentState");
  const sockets: WebSocket[] = [];
  const clients: PublicDaemonClient[] = [];
  const writes: string[] = [];
  let daemon: TestPaseoDaemon | undefined;
  let activeRunId = "r1";
  const conversation = { conversationId: "c", definitionId: "profile" };
  try {
    await cp.workerCertificate(listenerTLSDirectory, "workerops");
    await Promise.all([
      copyFile(join(listenerTLSDirectory, "server.pem"), join(listenerTLSDirectory, "tls.crt")),
      copyFile(join(listenerTLSDirectory, "server.key"), join(listenerTLSDirectory, "tls.key")),
    ]);
    const ca = await readFile(join(listenerTLSDirectory, "ca.pem"));
    const password = randomUUID();
    cp.workers.set("a.test", {
      workerId: "ctr-00000000000a",
      serverId: "srv_00000000000a",
      password,
      workerProviders: ["omp"],
      target: { url: "wss://worker.test/v1/process", podUid: "a", tlsServerName: "worker.test" },
      conversations: (suffix, method) => {
        if (method === "POST") {
          writes.push(suffix);
          return suffix === `/c/runs/${activeRunId}/cancel`
            ? { status: 200, output: { status: "accepted" } }
            : { status: 409, output: {} };
        }
        if (suffix === "") return { status: 200, output: { conversations: [conversation] } };
        if (suffix === "/definitions?includeCommands=false")
          return { status: 200, output: { definitions: [] } };
        if (suffix === "/c?delta=1") {
          return {
            status: 200,
            output: {
              ...conversation,
              activeRunId,
              cursor: 0,
              snapshotCursor: 0,
              runs: [],
              events: [],
            },
          };
        }
        if (activeRunId === "r2" && suffix === "/c/events?after=0&delta=1") {
          return {
            status: 200,
            output: {
              cursor: 2,
              events: [
                { type: "run", seq: 1, id: "r1", runId: "r1", status: "succeeded" },
                { type: "run", seq: 2, id: "r2", runId: "r2", status: "running" },
              ],
            },
          };
        }
        const cursor = Number(new URLSearchParams(suffix.split("?")[1]).get("after"));
        return { status: 200, output: { cursor, events: [] } };
      },
    });
    daemon = await createTestPaseoDaemon({
      paseoAdmission: { ...cp.config, listenerTLSDirectory },
      paseoHomeRoot: root,
      workDir: root,
      cleanup: false,
    });
    for (let i = 0; i < 2; i++) {
      const client = new PublicDaemonClient({
        url: `wss://127.0.0.1:${daemon.port}/ws`,
        clientId: "two-sockets",
        appVersion: "0.22.2",
        password,
        reconnect: { enabled: false },
        webSocketFactory: (url, options) => {
          const socket = new WebSocket(url, options?.protocols, {
            ca,
            servername: "workerops.test",
            headers: { ...options?.headers, Host: "a.test" },
          });
          sockets.push(socket);
          return socket as unknown as WebSocketLike;
        },
      });
      clients.push(client);
      await client.connect();
    }
    const [first, second] = clients as [PublicDaemonClient, PublicDaemonClient];
    const list = { scope: "active", includeBackground: true } as const;
    await expect.poll(async () => (await first.fetchAgents(list)).entries.length).toBe(1);
    const [
      {
        agent: { id },
      },
    ] = (await first.fetchAgents(list)).entries;
    expect((await first.fetchAgentTimeline(id)).agent?.activeTurn?.turnId).toBe("r1");
    await expect(second.cancelAgent(id)).rejects.toThrow("conflicts");
    expect(writes).toEqual([]);

    expect((await second.fetchAgents(list)).entries[0]?.agent.activeTurn?.turnId).toBe("r1");
    activeRunId = "r2";
    await expect(second.cancelAgent(id)).rejects.toThrow("conflicts");
    expect((await second.fetchAgentTimeline(id)).agent?.activeTurn?.turnId).toBe("r2");
    await expect(first.cancelAgent(id)).rejects.toThrow("conflicts");
    expect(writes).toEqual(["/c/runs/r1/cancel", "/c/runs/r1/cancel"]);

    // Pause the client read side while keeping the same physical socket writable.
    sockets[0]!.pause();
    let receivedR2 = false;
    const directory = first.fetchAgents({ ...list, requestId: "held-r2" }).then((page) => {
      receivedR2 = true;
      return page;
    });
    void directory.catch(() => {});
    await expect
      .poll(() =>
        delivered.mock.calls.some(
          ([, message]) =>
            message.type === "fetch_agents_response" &&
            message.payload.requestId === "held-r2" &&
            message.payload.entries[0]?.agent.activeTurn?.turnId === "r2",
        ),
      )
      .toBe(true);
    const stop = first.cancelAgent(id);
    void stop.catch(() => {});
    await expect.poll(() => writes.at(-1)).toBe("/c/runs/r2/cancel");
    expect(receivedR2).toBe(false);
    sockets[0]!.resume();
    await expect(stop).resolves.toBeUndefined();
    expect((await directory).entries[0]?.agent.activeTurn?.turnId).toBe("r2");
  } finally {
    delivered.mockRestore();
    for (const socket of sockets) socket.resume();
    await Promise.allSettled(clients.map((client) => client.close()));
    await daemon?.close();
    await cp.close();
    await removeTempDir(root);
  }
}, 30_000);

test("AP ops-runtime refresh_active_agent and refresh_scoped_active_agent wire protocol round-trip", async () => {
  const root = await createTempDir("paseo-ops-refresh-", { cleanup: "manual" });
  const cp = await createPaseoAdmissionFixture(root);
  const scopeId = "ctr-00000000000a";
  const serverId = "srv_00000000000a";
  const password = randomUUID();
  const workspaceId = "wks_ops";
  const agentId = "agt_ops_codex";
  const timestamp = "2026-01-01T00:00:00.000Z";
  let daemon: TestPaseoDaemon | undefined;
  let ws: WebSocket | undefined;
  const refreshSpy = vi.spyOn(AgentManager.prototype, "refreshWorkerAgentSession");
  const timelineSpy = vi.spyOn(AgentManager.prototype, "getTimeline");
  try {
    cp.workers.set("ops.test", {
      workerId: scopeId,
      serverId,
      password,
      workerProviders: ["codex"],
      target: {
        url: "wss://worker.test:4601/v1/process",
        podUid: "pod-ops",
        tlsServerName: "worker.test",
      },
    });
    const host = new LogicalHost(
      { scope: scopeId, serverId, hostname: "ops.test" },
      join(root, ".paseo"),
      pino({ level: "silent" }),
    );
    try {
      await host.projects.upsert(
        createPersistedProjectRecord({
          projectId: "prj_ops",
          kind: "non_git",
          rootPath: "/workspace",
          displayName: "Ops",
          createdAt: timestamp,
          updatedAt: timestamp,
        }),
      );
      await host.workspaces.upsert(
        createPersistedWorkspaceRecord({
          workspaceId,
          projectId: "prj_ops",
          cwd: "/workspace",
          kind: "directory",
          displayName: "Ops",
          title: "Ops",
          createdAt: timestamp,
          updatedAt: timestamp,
        }),
      );
      await host.agents.upsert(
        parseStoredAgentRecord({
          id: agentId,
          workspaceId,
          cwd: "/workspace",
          provider: "codex",
          title: "Ops Codex",
          createdAt: timestamp,
          updatedAt: timestamp,
          lastStatus: "idle",
          persistence: {
            provider: "codex",
            sessionId: "thread-ops-1",
            metadata: {},
          },
        }),
      );
    } finally {
      await host.close();
    }

    daemon = await createTestPaseoDaemon({
      paseoAdmission: cp.config,
      paseoHomeRoot: root,
      workDir: root,
      cleanup: false,
    });

    ws = new WebSocket(`ws://127.0.0.1:${daemon.port}/ws`, {
      headers: { Host: "ops.test" },
    });
    await new Promise<void>((resolve, reject) => {
      ws!.once("open", () => resolve());
      ws!.once("error", reject);
    });

    const frames: Array<{
      type?: string;
      message?: { type?: string; payload?: Record<string, unknown> };
    }> = [];
    ws.on("message", (raw) => {
      frames.push(JSON.parse(String(raw)));
    });
    ws.send(
      JSON.stringify({
        type: "hello",
        protocolVersion: 1,
        clientId: "ops-runtime-0.17.4",
        clientType: "cli",
        appVersion: "0.17.4",
        auth: { kind: "password", password },
      }),
    );
    await expect
      .poll(() =>
        frames.some(
          (frame) =>
            frame.type === "session" &&
            frame.message?.type === "status" &&
            frame.message.payload?.status === "server_info",
        ),
      )
      .toBe(true);

    const request = async (message: Record<string, unknown>) => {
      const requestId = String(message.requestId);
      ws!.send(JSON.stringify({ type: "session", message }));
      let reply: { type?: string; payload?: Record<string, unknown> } | undefined;
      await expect
        .poll(() => {
          reply = frames.find(
            (frame) =>
              frame.type === "session" &&
              (frame.message?.type === "status" || frame.message?.type === "rpc_error") &&
              frame.message.payload?.requestId === requestId,
          )?.message;
          return reply;
        })
        .toBeDefined();
      return reply!;
    };

    // 1. Missing/ineligible agent -> agent_refresh_rejected
    const rejected = await request({
      type: "refresh_active_agent_request",
      agentId: "agt_missing",
      requestId: "req-rejected",
    });
    expect(rejected).toMatchObject({
      type: "rpc_error",
      payload: {
        requestId: "req-rejected",
        requestType: "refresh_active_agent_request",
        code: "agent_refresh_rejected",
      },
    });

    // 2. Persisted stopped Codex agent (unscoped) -> agent_refresh_next_start
    const nextStart = await request({
      type: "refresh_active_agent_request",
      agentId,
      requestId: "req-next-start",
    });
    expect(nextStart).toMatchObject({
      type: "rpc_error",
      payload: {
        requestId: "req-next-start",
        requestType: "refresh_active_agent_request",
        code: "agent_refresh_next_start",
      },
    });

    // 3. Scoped refresh with mismatched expected scope -> agent_refresh_scope_changed
    const scopeChanged = await request({
      type: "refresh_scoped_active_agent_request",
      agentId,
      requestId: "req-scope-changed",
      expected: {
        provider: "codex",
        workspaceId,
        cwd: "/workspace/other",
      },
    });
    expect(scopeChanged).toMatchObject({
      type: "rpc_error",
      payload: {
        requestId: "req-scope-changed",
        requestType: "refresh_scoped_active_agent_request",
        code: "agent_refresh_scope_changed",
      },
    });

    // 4. Scoped refresh on a live idle runtime -> status: agent_refreshed
    refreshSpy.mockResolvedValueOnce({ id: agentId } as ManagedAgent);
    timelineSpy.mockResolvedValueOnce([]);
    const refreshed = await request({
      type: "refresh_scoped_active_agent_request",
      agentId,
      requestId: "req-refreshed",
      expected: {
        provider: "codex",
        workspaceId,
        cwd: "/workspace",
      },
    });
    expect(refreshed).toMatchObject({
      type: "status",
      payload: {
        status: "agent_refreshed",
        agentId,
        requestId: "req-refreshed",
        timelineSize: 0,
      },
    });
  } finally {
    refreshSpy.mockRestore();
    timelineSpy.mockRestore();
    ws?.terminate();
    await daemon?.close();
    await cp.close();
    await removeTempDir(root);
  }
}, 30_000);

test("Central writes v0.18.2-compatible completed message receipts that prevent duplicate execution on rollback", async () => {
  const root = await createTempDir("paseo-rollback-receipt-", { cleanup: "manual" });
  const receiptsDir = join(root, "logical-hosts", "host-ctr-00000000000a", "agent-requests");
  try {
    const agentId = "agt_rollback";
    const messageId = "msg-rollback-1";
    // Exact v0.18.2 request fingerprint input constructed by sendWorkerMessage().
    const v0182Request = {
      prompt: "deploy release",
      uploadedImages: ["img-upload-1"],
      sessionMode: "auto",
      activeTurnBehavior: "queue",
    };
    const expectedFingerprint = fingerprintRequest(v0182Request);

    // Central v0.22.2 writes completed receipt on delivery.
    const centralReceipts = new MessageReceipts(receiptsDir);
    await centralReceipts.markPending(agentId, messageId, expectedFingerprint);
    await centralReceipts.complete({
      agentId,
      messageId,
      fingerprint: expectedFingerprint,
    });

    // Verify exact v0.18.2 JSON file format on disk.
    const files = (await readdir(receiptsDir)).filter((name) => name.endsWith(".json"));
    expect(files).toHaveLength(1);
    const persisted = JSON.parse(await readFile(join(receiptsDir, files[0]!), "utf8"));
    expect(persisted).toEqual({
      fingerprint: expectedFingerprint,
      agentId,
      state: "completed",
    });

    // Rollback: a fresh MessageReceipts instance reading the same directory sees `completed`
    // and refuses duplicate execution for the same messageId + request.
    const rolledBackReceipts = new MessageReceipts(receiptsDir);
    expect(await rolledBackReceipts.getState(agentId, messageId, expectedFingerprint)).toBe(
      "completed",
    );
    const execute = vi.fn(async () => undefined);
    await rolledBackReceipts.send({
      agentId,
      messageId,
      request: v0182Request,
      send: execute,
    });
    expect(execute).not.toHaveBeenCalled();

    // A conflicting payload under the same messageId still fails closed.
    await expect(
      rolledBackReceipts.send({
        agentId,
        messageId,
        request: { ...v0182Request, prompt: "different prompt" },
        send: execute,
      }),
    ).rejects.toThrow("agent_request_key_conflict");
    expect(execute).not.toHaveBeenCalled();
  } finally {
    await removeTempDir(root);
  }
});
