import { mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import pino from "pino";
import { expect, test, vi } from "vitest";
import type { WorkerQueueBinding } from "./agent/agent-messages/store.js";
import { isPaseoToolEnabled, resolvePaseoToolPolicy } from "./agent/paseo-tool-policy.js";
import { createWorkerPaseoToolCatalog } from "./agent/tools/worker-paseo-tools.js";
import { CentralWorkerHosts, LogicalHost } from "./logical-hosts.js";
import { fingerprintMessageRequest } from "./message-receipts/index.js";
import type { PaseoAdmission, PaseoWorkerSnapshot } from "./paseo-admission.js";
import { AdmissionError } from "./paseo-admission.js";
import { createPersistedWorkspaceRecord } from "./workspace-registry.js";

const a = "ctr-00000000000a";
const b = "ctr-00000000000b";
const connected = (podUid: string, revision = 1) => ({
  state: "connected" as const,
  podUid,
  revision,
});

function admission(
  workerId: string,
  sequence: number,
  podUid = workerId,
  revision = 1,
  epoch = 1,
): PaseoAdmission {
  return {
    workerId,
    version: { epoch, sequence },
    revision,
    serverId: `srv_${workerId.slice(4)}`,
    target: { url: "wss://worker.test/v1/process", tlsServerName: "worker.test", podUid },
    workerProviders: ["codex"],
    permissions: ["daemon.read"],
  };
}

function controlPlane(
  requestAgentConversations: ConstructorParameters<
    typeof CentralWorkerHosts
  >[0]["requestAgentConversations"] = async () => {
    throw new Error("Unexpected AP conversation request");
  },
) {
  let next = Promise.withResolvers<PaseoWorkerSnapshot | null | undefined>();
  let stateApplied = Promise.withResolvers<void>();
  const admissions = new Map<string, Promise<PaseoAdmission>>();
  const purgeChecked = Promise.withResolvers<void>();
  return {
    client: {
      requestAgentConversations,
      admit(authority: string) {
        const pending = admissions.get(authority);
        if (!pending) throw new Error(`Unexpected admission for ${authority}`);
        return pending;
      },
      bridgeTarget({ target }: PaseoAdmission) {
        return {
          ...target,
          workerCaFile: "unused",
          clientCertFile: "unused",
          clientKeyFile: "unused",
        };
      },
      async *watchWorkerStates(signal: AbortSignal) {
        const abort = () => next.resolve(undefined);
        signal.addEventListener("abort", abort, { once: true });
        try {
          while (!signal.aborted) {
            const state = await next.promise;
            if (state === undefined) return;
            next = Promise.withResolvers<PaseoWorkerSnapshot | null | undefined>();
            yield state;
            stateApplied.resolve();
          }
        } finally {
          signal.removeEventListener("abort", abort);
        }
      },
      async purgedWorkers(ids: ReadonlySet<string>) {
        purgeChecked.resolve();
        return { version: { epoch: 1, sequence: 10 }, workerIds: [...ids] };
      },
    },
    admissions,
    purgeChecked: purgeChecked.promise,
    async heartbeat() {
      stateApplied = Promise.withResolvers<void>();
      next.resolve(null);
      await stateApplied.promise;
    },
    async publish(sequence: number, workers: PaseoWorkerSnapshot["workers"], epoch = 1) {
      stateApplied = Promise.withResolvers<void>();
      next.resolve({ version: { epoch, sequence }, workers });
      await stateApplied.promise;
    },
  };
}

function createWorkerHost(
  root: string,
  scope: string,
  podUid: string,
  providers: PaseoAdmission["workerProviders"] = ["codex", "omp"],
) {
  return new LogicalHost(
    { scope, serverId: `srv_${scope.slice(4)}`, hostname: `${scope}.test` },
    root,
    pino({ level: "silent" }),
    {
      providers,
      target: {
        url: "wss://worker.test/v1/process",
        tlsServerName: "worker.test",
        podUid,
        workerCaFile: "unused",
        clientCertFile: "unused",
        clientKeyFile: "unused",
      },
    },
  );
}

for (const [change, worker] of [
  ["Release", { state: "released", revision: 2 }],
  ["Purge", undefined],
  ["Pod replacement", connected("replacement")],
] as const) {
  test(`a delayed admission cannot create a Host after ${change}`, async () => {
    const root = await mkdtemp(join(tmpdir(), "paseo-worker-late-admission-"));
    const cp = controlPlane();
    const old = Promise.withResolvers<PaseoAdmission>();
    cp.admissions.set(a, old.promise);
    const hosts = new CentralWorkerHosts(cp.client, root, pino({ level: "silent" }));
    try {
      const pending = hosts.admit(a, "password", new AbortController().signal);
      await cp.publish(2, worker ? { [a]: worker } : {});
      old.resolve(admission(a, 1));
      await expect(pending).rejects.toThrow("Stale Worker admission");
    } finally {
      await hosts.close();
      await rm(root, { recursive: true, force: true });
    }
  });
}

test("an admission waiting for the old Host to drain is checked against the next Release", async () => {
  const root = await mkdtemp(join(tmpdir(), "paseo-worker-recheck-"));
  const cp = controlPlane();
  const hosts = new CentralWorkerHosts(cp.client, root, pino({ level: "silent" }));
  const drain = Promise.withResolvers<void>();
  const signal = new AbortController().signal;
  try {
    cp.admissions.set(a, Promise.resolve(admission(a, 1)));
    const first = await hosts.admit(a, "password", signal);
    first.host.track(drain.promise);
    const closing = Promise.withResolvers<void>();
    first.host.signal.addEventListener("abort", () => closing.resolve(), { once: true });
    cp.admissions.set(a, Promise.resolve(admission(a, 2, "replacement")));
    const waiting = hosts.admit(a, "password", signal);
    await closing.promise;
    await cp.publish(3, { [a]: { state: "released", revision: 2 } });
    drain.resolve();
    await expect(waiting).rejects.toThrow("Stale Worker admission");
    first.release();
  } finally {
    drain.resolve();
    await hosts.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("only current lifecycle evidence retires a woken Host across CP restart", async () => {
  const root = await mkdtemp(join(tmpdir(), "paseo-worker-fence-"));
  const cp = controlPlane();
  const hosts = new CentralWorkerHosts(cp.client, root, pino({ level: "silent" }));
  const signal = new AbortController().signal;
  try {
    cp.admissions.set(a, Promise.resolve(admission(a, 5, "woken", 3)));
    const current = await hosts.admit(a, "password", signal);
    await cp.publish(4, { [a]: { state: "released", revision: 2 } });
    await cp.publish(6, { [a]: { state: "unreachable", podUid: "woken", revision: 3 } });
    await cp.publish(1, { [a]: { state: "unknown", revision: 3 } }, 2);
    await cp.publish(7, { [a]: { state: "released", revision: 4 } });
    expect(current.host.signal.aborted).toBe(false);
    cp.admissions.set(a, Promise.resolve(admission(a, 8, "woken", 3)));
    await expect(hosts.admit(a, "password", signal)).rejects.toThrow("Stale Worker admission");
    await cp.publish(2, { [a]: { state: "released", revision: 4 } }, 2);
    expect(current.host.signal.aborted).toBe(true);
    current.release();
  } finally {
    await hosts.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("a heartbeat retries a failed purge confirmation without another lifecycle transition", async () => {
  const root = await mkdtemp(join(tmpdir(), "paseo-worker-purge-retry-"));
  const cp = controlPlane();
  const confirm = cp.client.purgedWorkers;
  let calls = 0;
  cp.client.purgedWorkers = async (ids) => {
    if (++calls === 1) throw new Error("CP temporarily unavailable");
    return confirm(ids);
  };
  const home = join(root, "logical-hosts", "host-" + a);
  await mkdir(home, { recursive: true });
  const file = join(home, "marker");
  await writeFile(file, "retained");
  const hosts = new CentralWorkerHosts(cp.client, root, pino({ level: "silent" }));
  try {
    await cp.publish(1, {});
    await expect.poll(() => calls).toBe(1);
    expect(await readFile(file, "utf8")).toBe("retained");
    await cp.heartbeat();
    await expect
      .poll(() =>
        readFile(file).then(
          () => "present",
          (error) => error.code,
        ),
      )
      .toBe("ENOENT");
    expect(calls).toBe(2);
  } finally {
    await hosts.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("a blocked Worker drain cannot stop another Worker's revocation or purge", async () => {
  const root = await mkdtemp(join(tmpdir(), "paseo-worker-drain-"));
  const cp = controlPlane();
  const hosts = new CentralWorkerHosts(cp.client, root, pino({ level: "silent" }));
  const gate = Promise.withResolvers<void>();
  const signal = new AbortController().signal;
  try {
    cp.admissions.set(a, Promise.resolve(admission(a, 1)));
    cp.admissions.set(b, Promise.resolve(admission(b, 2)));
    const first = await hosts.admit(a, "password", signal);
    const second = await hosts.admit(b, "password", signal);
    await mkdir(first.host.home, { recursive: true });
    await mkdir(second.host.home, { recursive: true });
    const firstFile = join(first.host.home, "marker");
    const secondFile = join(second.host.home, "marker");
    await writeFile(firstFile, "original");
    await writeFile(secondFile, "second");
    const writer = first.host.track(gate.promise.then(() => writeFile(firstFile, "drained")));

    await cp.publish(3, { [a]: { state: "released", revision: 2 }, [b]: connected(b) });
    expect(first.host.signal.aborted).toBe(true);
    expect(second.host.signal.aborted).toBe(false);
    await cp.publish(4, {});
    expect(second.host.signal.aborted).toBe(true);
    await cp.purgeChecked;
    await expect
      .poll(() =>
        readFile(secondFile, "utf8").then(
          () => "present",
          (error) => error.code,
        ),
      )
      .toBe("ENOENT");
    expect(await readFile(firstFile, "utf8")).toBe("original");
    cp.admissions.set(a, Promise.resolve(admission(a, 5, a, 3)));
    await expect(hosts.admit(a, "password", signal)).rejects.toThrow("Stale Worker admission");

    gate.resolve();
    await writer;
    await hosts.close();
    await expect(readFile(firstFile, "utf8")).rejects.toMatchObject({ code: "ENOENT" });
    first.release();
    second.release();
  } finally {
    gate.resolve();
    await hosts.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("conversation capability can recover on the same Host and a lone discovery notification retries", async () => {
  const home = await mkdtemp(join(tmpdir(), "paseo-worker-conversation-host-"));
  const conversation = { conversationId: "c", definitionId: "profile" };
  let lists = 0;
  let revisionPublished = false;
  let failures = 0;
  let definitionsStatus = 200;
  let definitions = [
    { definitionId: "profile", model: "test" },
    { definitionId: "other", model: "test" },
  ];
  const cp = controlPlane(async (_target, suffix) => {
    if (suffix === "/definitions?includeCommands=false")
      return { status: definitionsStatus, output: { definitions } };
    expect(suffix).toBe("");
    lists++;
    if (!revisionPublished) return { status: 200, output: { conversations: [] } };
    if (failures++ === 0) throw new AdmissionError("temporarily_unavailable");
    if (failures === 2) return { status: 503, output: {} };
    return { status: 200, output: { conversations: [conversation] } };
  });
  const hosts = new CentralWorkerHosts(cp.client, home, pino({ level: "silent" }));
  const signal = new AbortController().signal;
  const open = (sequence: number, version?: "1", podUid = a) => {
    cp.admissions.set(
      a,
      Promise.resolve({
        ...admission(a, sequence, podUid),
        workerProviders: ["codex", "omp"],
        agentConversationsVersion: version,
      }),
    );
    return hosts.admit(a, "password", signal);
  };
  try {
    const { host } = await open(1);
    const { terminals } = host;
    const registered = () =>
      host.getWorkerRuntime()!.providerSnapshotManager.hasProvider("ap-custom");
    expect(registered()).toBe(false);
    expect((await open(2, "1")).host).toBe(host);
    expect(registered()).toBe(true);
    expect((await open(3)).host).toBe(host);
    expect(registered()).toBe(true);
    expect((await open(4, "1")).host).toBe(host);
    expect(registered()).toBe(true);
    const directory = host.getWorkerRuntime()!.conversationDirectory!;
    const profiles = await directory.profiles(signal);
    expect(profiles).toMatchObject([
      { id: "ap-custom:profile", model: "test", options: { definitionId: "profile" } },
      { id: "ap-custom:other", model: "test", options: { definitionId: "other" } },
    ]);
    definitionsStatus = 503;
    expect(await directory.profiles(signal)).toEqual(profiles);
    definitionsStatus = 403;
    await expect(directory.profiles(signal)).rejects.toThrow("not authorized");
    definitionsStatus = 200;
    definitions = [];
    expect(await directory.profiles(signal)).toEqual([]);
    expect(host.terminals).toBe(terminals);
    expect(host.signal.aborted).toBe(false);

    const firstObserved = Promise.withResolvers<void>();
    const changes: string[] = [];
    host.onAgentChange((record) => {
      changes.push(record.persistence!.sessionId!);
      firstObserved.resolve();
    });
    // Wait until admission discovery has drained before delivering the sole revision.
    await vi.waitFor(() => expect(lists).toBeGreaterThan(0));
    const previousLists = lists;
    revisionPublished = true;
    await cp.publish(5, { [a]: { ...connected(a), agentConversationsRevision: 1 } });
    await firstObserved.promise;
    expect(lists - previousLists).toBe(3);
    expect(changes).toEqual(["c"]);
    expect((await host.agents.listAll()).map((record) => record.persistence?.sessionId)).toEqual([
      "c",
    ]);

    expect((await open(6, "1", "replacement")).host).not.toBe(host);
    expect(host.signal.aborted).toBe(true);
  } finally {
    await hosts.close();
    await rm(home, { recursive: true, force: true });
  }
});

test("warmUpNativeProviderCatalogs warms installed native providers sequentially without ap-custom and stops on host retire", async () => {
  const home = await mkdtemp(join(tmpdir(), "paseo-worker-warmup-order-"));
  const cp = controlPlane();
  const hosts = new CentralWorkerHosts(cp.client, home, pino({ level: "silent" }));
  try {
    cp.admissions.set(
      a,
      Promise.resolve({
        ...admission(a, 1),
        workerProviders: ["codex", "omp"],
        agentConversationsVersion: "1",
      }),
    );
    const { host, release } = await hosts.admit(a, "password", new AbortController().signal);
    const runtime = host.getWorkerRuntime()!;
    expect(runtime.providerSnapshotManager.hasProvider("ap-custom")).toBe(true);

    const events: string[] = [];
    const firstGate = Promise.withResolvers<void>();
    const spy = vi
      .spyOn(runtime.providerSnapshotManager, "warmUpSnapshotForCwd")
      .mockImplementation(async (options) => {
        const provider = options.providers?.join(",") ?? "all";
        events.push(`start:${provider}`);
        if (provider === "omp") await firstGate.promise;
        events.push(`end:${provider}`);
      });

    const warmUp = runtime.warmUpNativeProviderCatalogs();
    await vi.waitFor(() => expect(events).toEqual(["start:omp"]));
    firstGate.resolve();
    await warmUp;
    expect(events).toEqual(["start:omp", "end:omp", "start:codex", "end:codex"]);
    expect(spy).toHaveBeenCalledTimes(2);

    // Retiring the Host before the second provider stops further warmup calls.
    events.length = 0;
    const retireGate = Promise.withResolvers<void>();
    spy.mockImplementationOnce(async () => {
      events.push("start:omp-retiring");
      await retireGate.promise;
    });
    const retiringWarmUp = runtime.warmUpNativeProviderCatalogs();
    await vi.waitFor(() => expect(events).toEqual(["start:omp-retiring"]));
    host.stopAccepting("retired");
    retireGate.resolve();
    await retiringWarmUp;
    expect(events).toEqual(["start:omp-retiring"]);
    release();
  } finally {
    await hosts.close();
    await rm(home, { recursive: true, force: true });
  }
});

test("each LogicalHost opens an isolated paseo.db and purge closes handles cleanly before removing it", async () => {
  const root = await mkdtemp(join(tmpdir(), "paseo-worker-sqlite-isolation-"));
  const cp = controlPlane();
  const hosts = new CentralWorkerHosts(cp.client, root, pino({ level: "silent" }));
  const signal = new AbortController().signal;
  try {
    cp.admissions.set(a, Promise.resolve(admission(a, 1)));
    cp.admissions.set(b, Promise.resolve(admission(b, 2)));
    const first = await hosts.admit(a, "password", signal);
    const second = await hosts.admit(b, "password", signal);

    await expect(stat(join(first.host.home, "paseo.db"))).resolves.toMatchObject({});
    await expect(stat(join(second.host.home, "paseo.db"))).resolves.toMatchObject({});

    const sharedAgentId = "agent-shared";
    const sharedMessageId = "msg-shared";
    await first.host.agentMessageQueueStore.enqueue({
      id: sharedMessageId,
      recipientId: sharedAgentId,
      enqueuedAt: new Date().toISOString(),
      text: "only on A",
      attachments: [],
      source: null,
      unarchive: true,
      clearPendingPermissions: false,
      urgency: null,
      held: false,
    });
    await second.host.agentMessageQueueStore.enqueue({
      id: sharedMessageId,
      recipientId: sharedAgentId,
      enqueuedAt: new Date().toISOString(),
      text: "only on B",
      attachments: [],
      source: null,
      unarchive: true,
      clearPendingPermissions: false,
      urgency: null,
      held: false,
    });

    expect((await first.host.agentMessageQueueStore.listByRecipient(sharedAgentId))[0]?.text).toBe(
      "only on A",
    );
    expect((await second.host.agentMessageQueueStore.listByRecipient(sharedAgentId))[0]?.text).toBe(
      "only on B",
    );

    // Permanently purge Host A while Host B remains connected.
    await cp.publish(3, { [b]: connected(b) });
    await cp.purgeChecked;
    await expect
      .poll(() =>
        stat(join(first.host.home, "paseo.db")).then(
          () => "present",
          (error: NodeJS.ErrnoException) => error.code,
        ),
      )
      .toBe("ENOENT");
    expect((await second.host.agentMessageQueueStore.listByRecipient(sharedAgentId))[0]?.text).toBe(
      "only on B",
    );
    first.release();
    second.release();
  } finally {
    await hosts.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("patchConfig supports daemon.tools with legacy sync, rejects unsupported groups, and isolates hosts", async () => {
  const root = await mkdtemp(join(tmpdir(), "paseo-worker-tools-config-"));
  const hostA = createWorkerHost(root, a, "pod-a");
  const hostB = createWorkerHost(root, b, "pod-b");
  const nonWorker = new LogicalHost(
    { scope: "local", serverId: "srv_local000000", hostname: "local" },
    root,
    pino({ level: "silent" }),
  );
  try {
    expect(hostA.configStore.get().tools).toEqual({
      enabled: true,
      groups: {
        orchestration: true,
        schedules: false,
        changeRequests: false,
        browser: false,
      },
    });
    expect(hostA.configStore.get().mcp.injectIntoAgents).toBe(true);
    expect(hostA.configStore.get().browserTools?.enabled).toBe(false);

    // Unsupported groups and non-worker hosts are rejected fail-closed.
    expect(() => hostA.patchConfig({ tools: { groups: { schedules: true } } })).toThrow(
      "Unsupported daemon configuration for this logical Host",
    );
    expect(() => hostA.patchConfig({ tools: { groups: { schedules: false } } })).toThrow(
      "Unsupported daemon configuration for this logical Host",
    );
    expect(() => hostA.patchConfig({ tools: { groups: { changeRequests: true } } })).toThrow(
      "Unsupported daemon configuration for this logical Host",
    );
    expect(() =>
      hostA.patchConfig({
        tools: { groups: { unknownGroup: true } as unknown as { browser: boolean } },
      }),
    ).toThrow("Unsupported daemon configuration for this logical Host");
    expect(() => nonWorker.patchConfig({ tools: { enabled: true } })).toThrow(
      "Unsupported daemon configuration for this logical Host",
    );

    const runtimeA = hostA.getWorkerRuntime()!;
    const runtimeB = hostB.getWorkerRuntime()!;
    const catalogA = createWorkerPaseoToolCatalog({
      agentManager: runtimeA.agentManager,
      agentMessages: runtimeA.agentMessages,
      providerSnapshotManager: runtimeA.providerSnapshotManager,
      host: hostA,
      browserGrants: runtimeA.browserGrants,
      logger: pino({ level: "silent" }),
    });
    const catalogB = createWorkerPaseoToolCatalog({
      agentManager: runtimeB.agentManager,
      agentMessages: runtimeB.agentMessages,
      providerSnapshotManager: runtimeB.providerSnapshotManager,
      host: hostB,
      browserGrants: runtimeB.browserGrants,
      logger: pino({ level: "silent" }),
    });

    // Enable browser on Host A only.
    await hostA.patchConfig({ tools: { groups: { browser: true } } });
    expect(hostA.configStore.get().tools).toEqual({
      enabled: true,
      groups: { orchestration: true, schedules: false, changeRequests: false, browser: true },
    });
    expect(hostA.configStore.get().browserTools?.enabled).toBe(true);
    expect(catalogA.tools.has("browser_list_tabs")).toBe(true);
    expect(catalogB.tools.has("browser_list_tabs")).toBe(false);

    // Turn off master switch on Host A and verify bidirectional sync + catalog + execution enforcement.
    await hostA.patchConfig({ tools: { enabled: false } });
    expect(hostA.configStore.get().mcp.injectIntoAgents).toBe(false);
    expect(catalogA.tools.size).toBe(0);
    await expect(catalogA.executeTool("browser_list_tabs", {})).rejects.toThrow(
      "Paseo tools are disabled on this Worker Host",
    );
    // Host B remains unaffected.
    expect(hostB.configStore.get().tools?.enabled).toBe(true);
    expect(catalogB.tools.has("list_profiles")).toBe(true);

    // Legacy mcp / browserTools patch mirrors back to daemon.tools.
    await hostA.patchConfig({ mcp: { injectIntoAgents: true }, browserTools: { enabled: false } });
    expect(hostA.configStore.get().tools).toEqual({
      enabled: true,
      groups: { orchestration: true, schedules: false, changeRequests: false, browser: false },
    });
    expect(catalogA.tools.has("list_profiles")).toBe(true);
    expect(catalogA.tools.has("browser_list_tabs")).toBe(false);
    await expect(catalogA.executeTool("browser_list_tabs", {})).rejects.toThrow(
      "Browser tools are disabled on this Worker Host",
    );
  } finally {
    await Promise.all([hostA.close(), hostB.close(), nonWorker.close()]);
    await rm(root, { recursive: true, force: true });
  }
});

test("legacy workerBrowser=false migrates to disabledTools and persists across restarts", async () => {
  const root = await mkdtemp(join(tmpdir(), "paseo-worker-legacy-browser-"));
  const hostDir = join(root, "logical-hosts", `host-${a}`);
  await mkdir(hostDir, { recursive: true });
  await writeFile(
    join(hostDir, "config.json"),
    JSON.stringify({
      daemon: {
        browserTools: { enabled: true },
      },
      agents: {
        providers: {
          codex: { paseoTools: { workerBrowser: false } },
          omp: { paseoTools: { workerBrowser: true } },
        },
      },
    }),
  );

  let host = createWorkerHost(root, a, "pod-a");
  try {
    expect(host.configStore.get().tools?.groups?.browser).toBe(true);
    const codexPolicy = resolvePaseoToolPolicy("codex", host.configStore.get().providers);
    const ompPolicy = resolvePaseoToolPolicy("omp", host.configStore.get().providers);
    expect(isPaseoToolEnabled(codexPolicy, "browser_list_tabs")).toBe(false);
    expect(isPaseoToolEnabled(codexPolicy, "browser_click")).toBe(false);
    expect(isPaseoToolEnabled(codexPolicy, "list_profiles")).toBe(true);
    expect(isPaseoToolEnabled(ompPolicy, "browser_list_tabs")).toBe(true);

    // Client writes attempting to set retired workerBrowser are rejected strictly.
    expect(() =>
      host.patchConfig({
        providers: {
          codex: { paseoTools: { workerBrowser: true } } as never,
        },
      }),
    ).toThrow();

    // Persist another config change, restart the Host, and verify codex remains denied.
    await host.patchConfig({ appendSystemPrompt: "remember-me" });
    await host.close();

    host = createWorkerHost(root, a, "pod-a");
    expect(host.configStore.get().tools?.groups?.browser).toBe(true);
    const reloadedCodex = resolvePaseoToolPolicy("codex", host.configStore.get().providers);
    const reloadedOmp = resolvePaseoToolPolicy("omp", host.configStore.get().providers);
    expect(isPaseoToolEnabled(reloadedCodex, "browser_list_tabs")).toBe(false);
    expect(isPaseoToolEnabled(reloadedOmp, "browser_list_tabs")).toBe(true);
  } finally {
    await host.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("same-Pod pending queued message recovers once, cross-Pod live queue drops (must-not-replay), and Stop held survives", async () => {
  const root = await mkdtemp(join(tmpdir(), "paseo-worker-queue-recovery-"));
  const workspaceId = "wks_0000000000000001";
  const agentId = "agent-1";
  const now = new Date().toISOString();

  let host = createWorkerHost(root, a, "pod-1", ["codex"]);
  let binding: WorkerQueueBinding;
  try {
    const workspace = createPersistedWorkspaceRecord({
      workspaceId,
      serverId: host.identity.serverId,
      projectId: "proj-1",
      displayName: "Workspace",
      cwd: "/workspace",
      kind: "directory",
      createdAt: now,
      updatedAt: now,
    });
    await host.workspaces.upsert(workspace);
    await host.agents.upsert({
      id: agentId,
      provider: "codex",
      cwd: "/workspace",
      workspaceId,
      config: {},
      createdAt: now,
      updatedAt: now,
      persistence: { provider: "codex", sessionId: "thr-1" },
    });
    await host.agents.flush();

    binding = {
      podUid: "pod-1",
      workspaceId,
      cwd: "/workspace",
      workspaceCreatedAt: workspace.createdAt,
      agentCreatedAt: now,
    };

    // 1. Seed a queued live message + pre-existing pending receipt (not yet dispatched across boundary).
    const samePodMsgId = "msg-same-pod-pending";
    const samePodFingerprint = fingerprintMessageRequest({
      prompt: "recover on same pod",
      sessionMode: undefined,
      activeTurnBehavior: "queue",
    });
    await host.getWorkerRuntime()!.messageReceipts.markPending(
      agentId,
      samePodMsgId,
      samePodFingerprint,
    );
    await host.agentMessageQueueStore.enqueue({
      id: samePodMsgId,
      recipientId: agentId,
      enqueuedAt: now,
      text: "recover on same pod",
      attachments: [],
      source: null,
      unarchive: true,
      clearPendingPermissions: false,
      urgency: null,
      held: false,
      fingerprint: samePodFingerprint,
      workerBinding: binding,
    });
    await host.close();

    // Restart Central on the SAME podUid: message recovers, executes once, receipt becomes completed.
    host = createWorkerHost(root, a, "pod-1", ["codex"]);
    const runtimeSamePod = host.getWorkerRuntime()!;
    const dispatchedPrompts: unknown[] = [];
    vi.spyOn(runtimeSamePod.agentManager, "getAgent").mockReturnValue({
      id: agentId,
      provider: "codex",
      cwd: "/workspace",
      workspaceId,
    } as never);
    vi.spyOn(runtimeSamePod.agentManager, "hasInFlightRun").mockReturnValue(false);
    vi.spyOn(runtimeSamePod.agentManager, "tryRunOutOfBand").mockResolvedValue(false);
    vi.spyOn(runtimeSamePod.agentManager, "reloadStalePluginSession").mockResolvedValue(undefined);
    vi.spyOn(runtimeSamePod.agentManager, "streamAgent").mockImplementation(
      (_id, prompt, _opts, promptStart) => {
        dispatchedPrompts.push(prompt);
        promptStart?.bind({
          token: "tok-1",
          kind: "foreground",
          notificationOnly: false,
          notificationOnlySources: null,
          holdsRewind: false,
          stagedEvents: [],
          start: { status: "started", turnId: "turn-1" },
          turnStartedPromise: Promise.resolve(),
          resolveTurnStarted: () => {},
          settled: false,
          settledPromise: new Promise<void>(() => {}),
          resolveSettled: () => {},
        });
        return (async function* () {})();
      },
    );

    await host.start();
    await vi.waitFor(() => expect(dispatchedPrompts).toEqual(["recover on same pod"]));
    await vi.waitFor(async () => {
      expect(
        await runtimeSamePod.messageReceipts.getState(agentId, samePodMsgId, samePodFingerprint),
      ).toBe("completed");
      expect((await runtimeSamePod.agentMessages.list(agentId)).items).toEqual([]);
    });

    // 2. Seed a live message, a Stop-held message, and an interrupted dispatching message on pod-1.
    const liveMsgId = "msg-must-not-replay";
    const heldMsgId = "msg-stop-held";
    const dispatchingMsgId = "msg-indeterminate-dispatching";
    const dispatchingFingerprint = fingerprintMessageRequest({
      prompt: "maybe ran on pod-1",
      sessionMode: undefined,
      activeTurnBehavior: "queue",
    });
    await host.agentMessageQueueStore.enqueue({
      id: liveMsgId,
      recipientId: agentId,
      enqueuedAt: now,
      text: "must not replay across pod switch",
      attachments: [],
      source: null,
      unarchive: true,
      clearPendingPermissions: false,
      urgency: null,
      held: false,
      workerBinding: binding,
    });
    await host.agentMessageQueueStore.enqueue({
      id: heldMsgId,
      recipientId: agentId,
      enqueuedAt: now,
      text: "held across rollover",
      attachments: [],
      source: null,
      unarchive: true,
      clearPendingPermissions: false,
      urgency: null,
      held: true,
      workerBinding: binding,
    });
    await host.agentMessageQueueStore.enqueue({
      id: dispatchingMsgId,
      recipientId: agentId,
      enqueuedAt: now,
      text: "maybe ran on pod-1",
      attachments: [],
      source: null,
      unarchive: true,
      clearPendingPermissions: false,
      urgency: null,
      held: false,
      fingerprint: dispatchingFingerprint,
      workerBinding: binding,
    });
    await host.agentMessageQueueStore.markDispatching(agentId, [dispatchingMsgId], now);
    await host.close();

    // Restart Central on a NEW podUid ("pod-2") while Worker history read fails (unreachable).
    host = createWorkerHost(root, a, "pod-2", ["codex"]);
    const runtimeNewPod = host.getWorkerRuntime()!;
    const replayedPrompts: unknown[] = [];
    vi.spyOn(runtimeNewPod.agentManager, "streamAgent").mockImplementation((_id, prompt) => {
      replayedPrompts.push(prompt);
      return (async function* () {})();
    });

    await host.start();
    await vi.waitFor(async () => {
      const list = await runtimeNewPod.agentMessages.list(agentId);
      expect(list.held).toBe(true);
      expect(list.items.map((item) => ({ id: item.id, held: item.held }))).toEqual([
        { id: heldMsgId, held: true },
      ]);
    });
    // Neither the cross-Pod live message nor the indeterminate dispatching message replayed.
    expect(replayedPrompts).toEqual([]);
    expect(
      await runtimeNewPod.messageReceipts.getState(
        agentId,
        dispatchingMsgId,
        dispatchingFingerprint,
      ),
    ).toBe("pending");
    await expect(
      runtimeNewPod.messageReceipts.accept({
        agentId,
        messageId: dispatchingMsgId,
        request: {
          prompt: "maybe ran on pod-1",
          sessionMode: undefined,
          activeTurnBehavior: "queue",
        },
        admit: async () => {
          throw new Error("Should not admit an indeterminate retry");
        },
      }),
    ).rejects.toThrow("agent_request_outcome_unknown");
  } finally {
    await host.close();
    await rm(root, { recursive: true, force: true });
  }
});
