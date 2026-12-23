import { mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { deflateSync } from "node:zlib";
import pino from "pino";
import { expect, test, vi } from "vitest";
import { createTempDir, removeTempDir } from "../test-utils/temp-dir.js";
import type { WorkerQueueBinding } from "./agent/agent-messages/store.js";
import { isPaseoToolEnabled, resolvePaseoToolPolicy } from "./agent/paseo-tool-policy.js";
import { buildAgentPrompt, resolveAgentPrompt } from "./agent/prompt-attachments.js";
import { createWorkerPaseoToolCatalog } from "./agent/tools/worker-paseo-tools.js";
import { CentralWorkerHosts, LogicalHost } from "./logical-hosts.js";
import { fingerprintMessageRequest } from "./message-receipts/index.js";
import {
  WorkerAuthority,
  workerAdmission,
  type PaseoAdmission,
  type PaseoWorkerSnapshot,
} from "./paseo-admission.js";
import { AdmissionError } from "./paseo-admission.js";
import { hasPendingWorkerSend, trackWorkerSend } from "./session/worker/worker-refresh-session.js";
import { sendWorkerMessage } from "./worker-message-send.js";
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

    // Unsupported groups enabling is rejected fail-closed; benign `false` stays pinned off.
    expect(() => hostA.patchConfig({ tools: { groups: { schedules: true } } })).toThrow(
      "Unsupported daemon configuration for this logical Host",
    );
    expect(() => hostA.patchConfig({ tools: { groups: { changeRequests: true } } })).toThrow(
      "Unsupported daemon configuration for this logical Host",
    );
    await hostA.patchConfig({ tools: { groups: { schedules: false, changeRequests: false } } });
    expect(hostA.configStore.get().tools.groups.schedules).toBe(false);
    expect(hostA.configStore.get().tools.groups.changeRequests).toBe(false);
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
    expect(isPaseoToolEnabled(codexPolicy, "browser_navigate")).toBe(false);
    expect(isPaseoToolEnabled(codexPolicy, "browser_reload")).toBe(false);
    expect(isPaseoToolEnabled(codexPolicy, "browser_back")).toBe(false);
    expect(isPaseoToolEnabled(codexPolicy, "browser_forward")).toBe(false);
    expect(isPaseoToolEnabled(codexPolicy, "browser_screenshot")).toBe(false);
    expect(isPaseoToolEnabled(codexPolicy, "list_profiles")).toBe(true);
    expect(isPaseoToolEnabled(ompPolicy, "browser_list_tabs")).toBe(true);
    expect(isPaseoToolEnabled(ompPolicy, "browser_navigate")).toBe(true);
    expect(isPaseoToolEnabled(ompPolicy, "browser_screenshot")).toBe(true);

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
    await host
      .getWorkerRuntime()!
      .messageReceipts.markPending(agentId, samePodMsgId, samePodFingerprint);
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

test("queued Worker withdraw emits zero unhandledRejections, client disconnect keeps Host alive until drain, and rollover retry hits durable pending receipt", async () => {
  const root = await createTempDir("paseo-worker-cr-regression-", { cleanup: "manual" });
  const unhandled: unknown[] = [];
  const onUnhandled = (reason: unknown) => unhandled.push(reason);
  process.on("unhandledRejection", onUnhandled);
  let idleFired = false;
  let host = new LogicalHost(
    { workerId: a, scope: a, serverId: "srv_a", hostname: a },
    root,
    pino({ level: "silent" }),
    {
      target: {
        url: "wss://worker.test/v1/process",
        tlsServerName: "worker.test",
        podUid: "pod-1",
        workerCaFile: "unused",
        clientCertFile: "unused",
        clientKeyFile: "unused",
      },
      providers: ["codex"],
    },
    () => {
      idleFired = true;
    },
  );
  try {
    await host.start();
    const runtime = host.getWorkerRuntime()!;
    const now = new Date().toISOString();
    const workspaceId = "wks_0000000000000002";
    await host.workspaces.upsert(
      createPersistedWorkspaceRecord({
        workspaceId,
        serverId: host.identity.serverId,
        projectId: "proj-1",
        displayName: "App Workspace",
        cwd: "/workspace/app",
        kind: "directory",
        createdAt: now,
        updatedAt: now,
      }),
    );
    await host.agents.upsert({
      id: "agent-1",
      provider: "codex",
      cwd: "/workspace/app",
      workspaceId,
      config: {},
      createdAt: now,
      updatedAt: now,
      persistence: { provider: "codex", sessionId: "thr-cr" },
    });
    await host.agents.flush();

    const releaseSession = host.retainSession();
    let inFlight = true;
    vi.spyOn(runtime.agentManager, "hasInFlightRun").mockImplementation(() => inFlight);
    const dispatchedPrompts: unknown[] = [];
    vi.spyOn(runtime.agentManager, "getAgent").mockReturnValue({
      id: "agent-1",
      provider: "codex",
      cwd: "/workspace/app",
      workspaceId,
      lifecycle: "running",
      title: "Worker agent",
    } as never);
    vi.spyOn(runtime.agentManager, "streamAgent").mockImplementation(
      (_id, prompt, _opts, promptStart) => {
        dispatchedPrompts.push(prompt);
        promptStart?.bind({
          token: "tok-drain",
          kind: "foreground",
          notificationOnly: false,
          notificationOnlySources: null,
          holdsRewind: false,
          stagedEvents: [],
          start: { status: "started", turnId: "turn-drain" },
          turnStartedPromise: Promise.resolve(),
          resolveTurnStarted: () => {},
          settled: false,
          settledPromise: new Promise<void>(() => {}),
          resolveSettled: () => {},
        });
        return (async function* () {})();
      },
    );

    const authority = {
      host,
      workerId: a,
      podUid: "pod-1",
      signal: host.signal,
      assertAllowed: () => {},
    };
    const promptWithdraw = await resolveAgentPrompt({ paseoHome: host.home, text: "withdraw me" });
    const promptDrain = await resolveAgentPrompt({
      paseoHome: host.home,
      text: "drain after disconnect",
    });
    const promptRollover = await resolveAgentPrompt({
      paseoHome: host.home,
      text: "rollover retry",
    });

    // 1. Admit and withdraw a queued Worker message: zero unhandledRejection!
    await workerAdmission.run(authority, () =>
      sendWorkerMessage({
        host,
        agentId: "agent-1",
        msg: {
          type: "send_agent_message_request",
          requestId: "r-w",
          agentId: "agent-1",
          messageId: "m-withdraw",
          text: "withdraw me",
          activeTurnBehavior: "queue",
        },
        prompt: promptWithdraw,
        agentManager: runtime.agentManager,
        agentMessages: runtime.agentMessages,
        messageReceipts: runtime.messageReceipts,
        prepare: async () => {},
        logger: pino({ level: "silent" }),
      }),
    );
    await runtime.agentMessages.withdraw("agent-1", "m-withdraw");
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(unhandled).toEqual([]);

    // 2. Admit a queued message, disconnect the final client, verify Host does NOT go idle until drain!
    await workerAdmission.run(authority, () =>
      sendWorkerMessage({
        host,
        agentId: "agent-1",
        msg: {
          type: "send_agent_message_request",
          requestId: "r-d",
          agentId: "agent-1",
          messageId: "m-drain",
          text: "drain after disconnect",
          activeTurnBehavior: "queue",
        },
        prompt: promptDrain,
        agentManager: runtime.agentManager,
        agentMessages: runtime.agentMessages,
        messageReceipts: runtime.messageReceipts,
        prepare: async () => {},
        logger: pino({ level: "silent" }),
      }),
    );
    // Disconnect the last client while turn is still running -> Host MUST stay alive.
    releaseSession();
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(idleFired).toBe(false);

    // Finish active turn -> queued message drains and Host then becomes idle.
    inFlight = false;
    runtime.agentMessages.notifyTurnEnded("agent-1");
    await vi.waitFor(() => expect(dispatchedPrompts).toContain("drain after disconnect"));
    await vi.waitFor(() => expect(idleFired).toBe(true));

    // 3. Admit a queued message on pod-1 (persists durable pending receipt), rollover to pod-2,
    //    and verify same-messageId retry rejects with agent_request_outcome_unknown!
    inFlight = true;
    await workerAdmission.run(authority, () =>
      sendWorkerMessage({
        host,
        agentId: "agent-1",
        msg: {
          type: "send_agent_message_request",
          requestId: "r-r1",
          agentId: "agent-1",
          messageId: "m-rollover",
          text: "rollover retry",
          activeTurnBehavior: "queue",
        },
        prompt: promptRollover,
        agentManager: runtime.agentManager,
        agentMessages: runtime.agentMessages,
        messageReceipts: runtime.messageReceipts,
        prepare: async () => {},
        logger: pino({ level: "silent" }),
      }),
    );
    await host.close();

    host = createWorkerHost(root, a, "pod-2", ["codex"]);
    await host.start();
    const runtimePod2 = host.getWorkerRuntime()!;
    await vi.waitFor(async () => {
      const list = await runtimePod2.agentMessages.list("agent-1");
      expect(list.items).toEqual([]);
    });
    const authorityPod2 = {
      host,
      workerId: a,
      podUid: "pod-2",
      signal: host.signal,
      assertAllowed: () => {},
    };
    await expect(
      workerAdmission.run(authorityPod2, () =>
        sendWorkerMessage({
          host,
          agentId: "agent-1",
          msg: {
            type: "send_agent_message_request",
            requestId: "r-r2",
            agentId: "agent-1",
            messageId: "m-rollover",
            text: "rollover retry",
            activeTurnBehavior: "queue",
          },
          prompt: promptRollover,
          agentManager: runtimePod2.agentManager,
          agentMessages: runtimePod2.agentMessages,
          messageReceipts: runtimePod2.messageReceipts,
          prepare: async () => {},
          logger: pino({ level: "silent" }),
        }),
      ),
    ).rejects.toThrow("agent_request_outcome_unknown");
  } finally {
    process.off("unhandledRejection", onUnhandled);
    await host.close();
    await removeTempDir(root);
  }
});

test("resolveAgentPrompt preserves exact v0.18.2 raw-bytes fingerprintPrompt even when inline image exceeds 2000px", async () => {
  const root = await createTempDir("paseo-fingerprint-img-", { cleanup: "manual" });
  try {
    // Build a valid minimal 2100x1 RGB PNG (triggers >2000px preprocessImages clamp).
    const width = 2100;
    const height = 1;
    const rawScanline = Buffer.alloc(1 + width * 3, 0);
    const crcTable = new Uint32Array(256);
    for (let i = 0; i < 256; i++) {
      let c = i;
      for (let k = 0; k < 8; k++) c = c & 1 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
      crcTable[i] = c >>> 0;
    }
    const pngChunk = (type: string, data: Buffer) => {
      const len = Buffer.alloc(4);
      len.writeUInt32BE(data.length, 0);
      const typeBuf = Buffer.from(type, "ascii");
      let crc = 0xffffffff;
      for (const byteVal of Buffer.concat([typeBuf, data])) {
        crc = crcTable[(crc ^ byteVal) & 0xff]! ^ (crc >>> 8);
      }
      const crcBuf = Buffer.alloc(4);
      crcBuf.writeUInt32BE((crc ^ 0xffffffff) >>> 0, 0);
      return Buffer.concat([len, typeBuf, data, crcBuf]);
    };
    const ihdr = Buffer.alloc(13);
    ihdr.writeUInt32BE(width, 0);
    ihdr.writeUInt32BE(height, 4);
    ihdr[8] = 8; // bit depth
    ihdr[9] = 2; // RGB
    const png = Buffer.concat([
      Buffer.from([137, 80, 78, 71, 13, 10, 26, 10]),
      pngChunk("IHDR", ihdr),
      pngChunk("IDAT", deflateSync(rawScanline)),
      pngChunk("IEND", Buffer.alloc(0)),
    ]);
    const originalBase64 = png.toString("base64");

    const resolved = await resolveAgentPrompt({
      paseoHome: root,
      text: "inspect wide image",
      images: [{ data: originalBase64, mimeType: "image/png" }],
    });
    const legacyPrompt = buildAgentPrompt("inspect wide image", [
      { data: originalBase64, mimeType: "image/png" },
    ]);
    expect(
      fingerprintMessageRequest({
        prompt: resolved.fingerprintPrompt,
        sessionMode: undefined,
        activeTurnBehavior: "queue",
      }),
    ).toBe(
      fingerprintMessageRequest({
        prompt: legacyPrompt,
        sessionMode: undefined,
        activeTurnBehavior: "queue",
      }),
    );
  } finally {
    await removeTempDir(root);
  }
});

test("Worker fail_unknown recovery ignores rejected timeline rows with matching clientMessageId", async () => {
  const root = await createTempDir("paseo-rejected-row-", { cleanup: "manual" });
  const workspaceId = "wks_0000000000000003";
  const agentId = "agent-rej";
  const msgId = "m-rejected-prompt";
  const now = new Date().toISOString();
  const fp = fingerprintMessageRequest({
    prompt: "rejected attempt",
    sessionMode: undefined,
    activeTurnBehavior: "queue",
  });
  let host = createWorkerHost(root, a, "pod-1", ["codex"]);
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
      persistence: { provider: "codex", sessionId: "thr-rej" },
    });
    await host.agents.flush();
    await host.agentMessageQueueStore.enqueue({
      id: msgId,
      recipientId: agentId,
      enqueuedAt: now,
      text: "rejected attempt",
      attachments: [],
      source: null,
      unarchive: true,
      clearPendingPermissions: false,
      urgency: null,
      held: false,
      fingerprint: fp,
      workerBinding: {
        podUid: "pod-1",
        workspaceId,
        cwd: "/workspace",
        workspaceCreatedAt: workspace.createdAt,
        agentCreatedAt: now,
      },
    });
    await host.agentMessageQueueStore.markDispatching(agentId, [msgId], now);
    await host.close();

    host = createWorkerHost(root, a, "pod-1", ["codex"]);
    const runtime = host.getWorkerRuntime()!;
    vi.spyOn(runtime.agentManager, "hasStoredHistory").mockResolvedValue(true);
    vi.spyOn(runtime.agentManager, "getTimelineRows").mockResolvedValue([
      {
        seq: 1,
        epoch: "e1",
        item: { type: "user_message", text: "rejected attempt", clientMessageId: msgId },
        rejected: true,
      } as never,
    ]);
    await host.start();
    await vi.waitFor(async () => {
      expect(await runtime.messageReceipts.getState(agentId, msgId, fp)).toBe("pending");
    });
    expect(await runtime.messageReceipts.getState(agentId, msgId, fp)).not.toBe("completed");
  } finally {
    await host.close();
    await removeTempDir(root);
  }
});

test("Stop-held Worker queue releases Host idle lease and AP refresh busy lock after markHeld persists, preserves held item across reconnect, and re-tracks on release", async () => {
  const root = await createTempDir("paseo-stop-held-idle-", { cleanup: "manual" });
  const workspaceId = "wks_0000000000000004";
  const agentId = "agent-held-idle";
  const msgId = "m-held-idle";
  const now = new Date().toISOString();
  let idleCount = 0;

  let host = new LogicalHost(
    { workerId: a, scope: a, serverId: "srv_a", hostname: a },
    root,
    pino({ level: "silent" }),
    {
      target: {
        url: "wss://worker.test/v1/process",
        tlsServerName: "worker.test",
        podUid: "pod-1",
        workerCaFile: "unused",
        clientCertFile: "unused",
        clientKeyFile: "unused",
      },
      providers: ["codex"],
    },
    () => {
      idleCount += 1;
    },
  );
  try {
    await host.start();
    const runtime = host.getWorkerRuntime()!;
    await host.workspaces.upsert(
      createPersistedWorkspaceRecord({
        workspaceId,
        serverId: host.identity.serverId,
        projectId: "proj-1",
        displayName: "Workspace",
        cwd: "/workspace/app",
        kind: "directory",
        createdAt: now,
        updatedAt: now,
      }),
    );
    await host.agents.upsert({
      id: agentId,
      provider: "codex",
      cwd: "/workspace/app",
      workspaceId,
      config: {},
      createdAt: now,
      updatedAt: now,
      persistence: { provider: "codex", sessionId: "thr-held-idle" },
    });
    await host.agents.flush();

    const releaseSession = host.retainSession();
    vi.spyOn(runtime.agentManager, "hasInFlightRun").mockReturnValue(true);
    vi.spyOn(runtime.agentManager, "getAgent").mockReturnValue({
      id: agentId,
      provider: "codex",
      cwd: "/workspace/app",
      workspaceId,
      lifecycle: "running",
      title: "Worker agent",
    } as never);

    const authority = {
      host,
      workerId: a,
      podUid: "pod-1",
      signal: host.signal,
      assertAllowed: () => {},
    };
    const promptHeld = await resolveAgentPrompt({
      paseoHome: host.home,
      text: "stay held after stop",
    });
    const admission = host.admitSend(agentId, () =>
      workerAdmission.run(authority, () =>
        sendWorkerMessage({
          host,
          agentId,
          msg: {
            type: "send_agent_message_request",
            requestId: "r-held-1",
            agentId,
            messageId: msgId,
            text: "stay held after stop",
            activeTurnBehavior: "queue",
          },
          prompt: promptHeld,
          agentManager: runtime.agentManager,
          agentMessages: runtime.agentMessages,
          messageReceipts: runtime.messageReceipts,
          prepare: async () => {},
          logger: pino({ level: "silent" }),
        }),
      ),
    );
    trackWorkerSend(runtime.agentManager, agentId, admission);
    await admission;

    // While actively queued (not held): AP refresh sees busy, and disconnecting client does NOT idle-retire Host.
    expect(
      hasPendingWorkerSend(runtime.agentManager, agentId) ||
        runtime.agentMessages.hasPending(agentId),
    ).toBe(true);
    releaseSession();
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(idleCount).toBe(0);

    // User clicks Stop -> queue moves to held and persists -> AP refresh is unblocked AND Host becomes idle!
    runtime.agentMessages.holdRecipient(agentId);
    expect(hasPendingWorkerSend(runtime.agentManager, agentId)).toBe(false);
    expect(runtime.agentMessages.hasPending(agentId)).toBe(false);
    await vi.waitFor(() => expect(idleCount).toBe(1), { timeout: 5_000 });
    await host.close();

    // Reopen Host on same Pod -> held message survives in SQLite and does NOT auto-execute.
    let idleCount2 = 0;
    host = new LogicalHost(
      { workerId: a, scope: a, serverId: "srv_a", hostname: a },
      root,
      pino({ level: "silent" }),
      {
        target: {
          url: "wss://worker.test/v1/process",
          tlsServerName: "worker.test",
          podUid: "pod-1",
          workerCaFile: "unused",
          clientCertFile: "unused",
          clientKeyFile: "unused",
        },
        providers: ["codex"],
      },
      () => {
        idleCount2 += 1;
      },
    );
    const runtime2 = host.getWorkerRuntime()!;
    let inFlight2 = false;
    const dispatchedPrompts: unknown[] = [];
    vi.spyOn(runtime2.agentManager, "hasInFlightRun").mockImplementation(() => inFlight2);
    vi.spyOn(runtime2.agentManager, "getAgent").mockReturnValue({
      id: agentId,
      provider: "codex",
      cwd: "/workspace/app",
      workspaceId,
      lifecycle: "idle",
      title: "Worker agent",
    } as never);
    vi.spyOn(runtime2.agentManager, "streamAgent").mockImplementation(
      (_id, prompt, _opts, promptStart) => {
        dispatchedPrompts.push(prompt);
        promptStart?.bind({
          token: "tok-held-release",
          kind: "foreground",
          notificationOnly: false,
          notificationOnlySources: null,
          holdsRewind: false,
          stagedEvents: [],
          start: { status: "started", turnId: "turn-held-release" },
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
    const listAfterRestart = await runtime2.agentMessages.list(agentId);
    expect(listAfterRestart.held).toBe(true);
    expect(listAfterRestart.items.map((item) => item.id)).toEqual([msgId]);
    expect(dispatchedPrompts).toEqual([]);
    expect(runtime2.agentMessages.hasPending(agentId)).toBe(false);

    // Explicitly release held while a turn is running -> Host re-tracks active lease until drained, then executes once!
    inFlight2 = true;
    const releaseSession2 = host.retainSession();
    await runtime2.agentMessages.releaseHeld(agentId);
    expect(runtime2.agentMessages.hasPending(agentId)).toBe(true);
    releaseSession2();
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(idleCount2).toBe(0);

    inFlight2 = false;
    runtime2.agentMessages.notifyTurnEnded(agentId);
    await vi.waitFor(() => expect(dispatchedPrompts).toEqual(["stay held after stop"]), {
      timeout: 5_000,
    });
    await vi.waitFor(() => expect(idleCount2).toBe(1), { timeout: 5_000 });
  } finally {
    await host.close();
    await removeTempDir(root);
  }
});

test("Stop markHeld persistence failure keeps Host alive, avoids shutdown deadlock, and prevents auto-replay after Host rebuild", async () => {
  const root = await createTempDir("paseo-stop-markheld-fail-", { cleanup: "manual" });
  const workspaceId = "wks_0000000000000005";
  const agentId = "agent-markheld-fail";
  const msgId = "m-markheld-fail";
  const now = new Date().toISOString();
  let idleCount = 0;

  let host = new LogicalHost(
    { workerId: a, scope: a, serverId: "srv_a", hostname: a },
    root,
    pino({ level: "silent" }),
    {
      target: {
        url: "wss://worker.test/v1/process",
        tlsServerName: "worker.test",
        podUid: "pod-1",
        workerCaFile: "unused",
        clientCertFile: "unused",
        clientKeyFile: "unused",
      },
      providers: ["codex"],
    },
    () => {
      idleCount += 1;
    },
  );
  try {
    await host.start();
    const runtime = host.getWorkerRuntime()!;
    await host.workspaces.upsert(
      createPersistedWorkspaceRecord({
        workspaceId,
        serverId: host.identity.serverId,
        projectId: "proj-1",
        displayName: "Workspace",
        cwd: "/workspace/app",
        kind: "directory",
        createdAt: now,
        updatedAt: now,
      }),
    );
    await host.agents.upsert({
      id: agentId,
      provider: "codex",
      cwd: "/workspace/app",
      workspaceId,
      config: {},
      createdAt: now,
      updatedAt: now,
      persistence: { provider: "codex", sessionId: "thr-markheld-fail" },
    });
    await host.agents.flush();

    const releaseSession = host.retainSession();
    vi.spyOn(runtime.agentManager, "hasInFlightRun").mockReturnValue(true);
    vi.spyOn(runtime.agentManager, "getAgent").mockReturnValue({
      id: agentId,
      provider: "codex",
      cwd: "/workspace/app",
      workspaceId,
      lifecycle: "running",
      title: "Worker agent",
    } as never);

    const authority = {
      host,
      workerId: a,
      podUid: "pod-1",
      signal: host.signal,
      assertAllowed: () => {},
    };
    const promptHeld = await resolveAgentPrompt({
      paseoHome: host.home,
      text: "must stay held on markHeld failure",
    });
    await host.admitSend(agentId, () =>
      workerAdmission.run(authority, () =>
        sendWorkerMessage({
          host,
          agentId,
          msg: {
            type: "send_agent_message_request",
            requestId: "r-mf-1",
            agentId,
            messageId: msgId,
            text: "must stay held on markHeld failure",
            activeTurnBehavior: "queue",
          },
          prompt: promptHeld,
          agentManager: runtime.agentManager,
          agentMessages: runtime.agentMessages,
          messageReceipts: runtime.messageReceipts,
          prepare: async () => {},
          logger: pino({ level: "silent" }),
        }),
      ),
    );

    // Fault-inject markHeld persistence failure -> fallback guard confirms durability, yet Host idle lease stays held!
    vi.spyOn(host.agentMessageQueueStore, "markHeld").mockRejectedValue(new Error("SQLITE_BUSY"));
    expect(await runtime.agentMessages.holdRecipient(agentId)).toBe(true);
    releaseSession();
    await new Promise((resolve) => setTimeout(resolve, 40));
    expect(idleCount).toBe(0);

    // Forced Host shutdown MUST NOT deadlock even while markHeld continues failing.
    await host.close();

    // Rebuild Host on the same Pod -> SQLite still had held=0, yet durable hold guard forces restore_held (NO auto-replay!).
    host = createWorkerHost(root, a, "pod-1", ["codex"]);
    const runtimeRebuilt = host.getWorkerRuntime()!;
    const dispatchedPrompts: unknown[] = [];
    vi.spyOn(runtimeRebuilt.agentManager, "hasInFlightRun").mockReturnValue(false);
    vi.spyOn(runtimeRebuilt.agentManager, "getAgent").mockReturnValue({
      id: agentId,
      provider: "codex",
      cwd: "/workspace/app",
      workspaceId,
      lifecycle: "idle",
      title: "Worker agent",
    } as never);
    vi.spyOn(runtimeRebuilt.agentManager, "streamAgent").mockImplementation(
      (_id, prompt, _opts, promptStart) => {
        dispatchedPrompts.push(prompt);
        promptStart?.bind({
          token: "tok-mf-release",
          kind: "foreground",
          notificationOnly: false,
          notificationOnlySources: null,
          holdsRewind: false,
          stagedEvents: [],
          start: { status: "started", turnId: "turn-mf-release" },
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
    await new Promise((resolve) => setTimeout(resolve, 40));
    const listAfterRebuild = await runtimeRebuilt.agentMessages.list(agentId);
    expect(listAfterRebuild.held).toBe(true);
    expect(listAfterRebuild.items.map((item) => ({ id: item.id, held: item.held }))).toEqual([
      { id: msgId, held: true },
    ]);
    expect(dispatchedPrompts).toEqual([]);

    // Explicit release still executes once cleanly.
    await runtimeRebuilt.agentMessages.releaseHeld(agentId);
    await vi.waitFor(
      () => expect(dispatchedPrompts).toEqual(["must stay held on markHeld failure"]),
      {
        timeout: 5_000,
      },
    );
  } finally {
    await host.close();
    await removeTempDir(root);
  }
});

test("partial promote of held queue [M1, M2, M3] dispatches [M1, M2], keeps M3 held in memory/SQLite without active lease, and survives disconnect/reconnect unchanged", async () => {
  const root = await createTempDir("paseo-partial-promote-", { cleanup: "manual" });
  const workspaceId = "wks_0000000000000006";
  const agentId = "agent-partial-promote";
  const now = new Date().toISOString();
  let idleCount = 0;

  let host = new LogicalHost(
    { workerId: a, scope: a, serverId: "srv_a", hostname: a },
    root,
    pino({ level: "silent" }),
    {
      target: {
        url: "wss://worker.test/v1/process",
        tlsServerName: "worker.test",
        podUid: "pod-1",
        workerCaFile: "unused",
        clientCertFile: "unused",
        clientKeyFile: "unused",
      },
      providers: ["codex"],
    },
    () => {
      idleCount += 1;
    },
  );
  try {
    await host.start();
    const runtime = host.getWorkerRuntime()!;
    await host.workspaces.upsert(
      createPersistedWorkspaceRecord({
        workspaceId,
        serverId: host.identity.serverId,
        projectId: "proj-1",
        displayName: "Workspace",
        cwd: "/workspace/app",
        kind: "directory",
        createdAt: now,
        updatedAt: now,
      }),
    );
    await host.agents.upsert({
      id: agentId,
      provider: "codex",
      cwd: "/workspace/app",
      workspaceId,
      config: {},
      createdAt: now,
      updatedAt: now,
      persistence: { provider: "codex", sessionId: "thr-pp" },
    });
    await host.agents.flush();

    const releaseSession = host.retainSession();
    let inFlight = true;
    const dispatchedPrompts: unknown[] = [];
    vi.spyOn(runtime.agentManager, "hasInFlightRun").mockImplementation(() => inFlight);
    vi.spyOn(runtime.agentManager, "canSteer").mockReturnValue(true);
    vi.spyOn(runtime.agentManager, "steerOrReplaceActiveTurn").mockResolvedValue({
      status: "not_running",
    });
    vi.spyOn(runtime.agentManager, "getAgent").mockImplementation(
      () =>
        ({
          id: agentId,
          provider: "codex",
          cwd: "/workspace/app",
          workspaceId,
          lifecycle: inFlight ? "running" : "idle",
          title: "Worker agent",
        }) as never,
    );
    vi.spyOn(runtime.agentManager, "streamAgent").mockImplementation(
      (_id, prompt, _opts, promptStart) => {
        dispatchedPrompts.push(prompt);
        promptStart?.bind({
          token: `tok-pp-${dispatchedPrompts.length}`,
          kind: "foreground",
          notificationOnly: false,
          notificationOnlySources: null,
          holdsRewind: false,
          stagedEvents: [],
          start: { status: "started", turnId: `turn-pp-${dispatchedPrompts.length}` },
          turnStartedPromise: Promise.resolve(),
          resolveTurnStarted: () => {},
          settled: false,
          settledPromise: new Promise<void>(() => {}),
          resolveSettled: () => {},
        });
        return (async function* () {})();
      },
    );

    const authority = {
      host,
      workerId: a,
      podUid: "pod-1",
      signal: host.signal,
      assertAllowed: () => {},
    };
    const tinyPngBase64 =
      "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aRX0AAAAASUVORK5CYII=";
    for (const [id, text, images] of [
      ["m1", "first held image", [{ data: tinyPngBase64, mimeType: "image/png" }]],
      ["m2", "second held text", undefined],
      ["m3", "third stays held", undefined],
    ] as const) {
      const prompt = await resolveAgentPrompt({
        paseoHome: host.home,
        text,
        ...(images ? { images: [...images] } : {}),
      });
      await host.admitSend(agentId, () =>
        workerAdmission.run(authority, () =>
          sendWorkerMessage({
            host,
            agentId,
            msg: {
              type: "send_agent_message_request",
              requestId: `req-${id}`,
              agentId,
              messageId: id,
              text,
              ...(images ? { images: [...images] } : {}),
              activeTurnBehavior: "queue",
            },
            prompt,
            agentManager: runtime.agentManager,
            agentMessages: runtime.agentMessages,
            messageReceipts: runtime.messageReceipts,
            prepare: async () => {},
            logger: pino({ level: "silent" }),
          }),
        ),
      );
    }

    // Stop cancels the running turn and holds all 3 messages.
    inFlight = false;
    expect(await runtime.agentMessages.holdRecipient(agentId)).toBe(true);
    const stateAfterStop = await runtime.agentMessages.list(agentId);
    expect(stateAfterStop.held).toBe(true);
    expect(stateAfterStop.items.map((item) => ({ id: item.id, held: item.held }))).toEqual([
      { id: "m1", held: true },
      { id: "m2", held: true },
      { id: "m3", held: true },
    ]);

    // Promote M2 -> separateImagePrompts runs M1 (image) alone first, then M2 alone after turn 1,
    // leaving M3 held in memory & SQLite without active lease!
    const promoted = await runtime.agentMessages.promote(agentId, "m2", "steer");
    expect(promoted.status).toBe("promoted");
    if (promoted.status === "promoted") {
      expect(await promoted.dispatched).toEqual(["m1"]);
    }
    expect(dispatchedPrompts).toHaveLength(1);
    expect(JSON.stringify(dispatchedPrompts[0])).toContain("first held image");
    expect(JSON.stringify(dispatchedPrompts[0])).not.toContain("second held text");

    // Turn 1 ends -> M2 dispatches ALONE (MUST NOT sweep trailing held M3!).
    runtime.agentMessages.notifyTurnEnded(agentId);
    await vi.waitFor(() => expect(dispatchedPrompts).toHaveLength(2), { timeout: 5_000 });
    expect(JSON.stringify(dispatchedPrompts[1])).toContain("second held text");
    expect(JSON.stringify(dispatchedPrompts[1])).not.toContain("third stays held");

    // Turn 2 ends -> M3 stays held, inbox returns to held, hasPending is false, and disconnecting client lets Host idle-retire!
    runtime.agentMessages.notifyTurnEnded(agentId);
    await new Promise((resolve) => setTimeout(resolve, 40));
    expect(dispatchedPrompts).toHaveLength(2);

    const afterPromote = await runtime.agentMessages.list(agentId);
    expect(afterPromote.held).toBe(true);
    expect(afterPromote.items.map((item) => ({ id: item.id, held: item.held }))).toEqual([
      { id: "m3", held: true },
    ]);
    expect(runtime.agentMessages.hasPending(agentId)).toBe(false);

    releaseSession();
    await vi.waitFor(() => expect(idleCount).toBe(1), { timeout: 5_000 });
    await host.close();

    // Reconnect/reopen Host on same Pod -> M3 is still held and does NOT auto-execute!
    host = createWorkerHost(root, a, "pod-1", ["codex"]);
    const runtimeReconnected = host.getWorkerRuntime()!;
    const reconnectedPrompts: unknown[] = [];
    vi.spyOn(runtimeReconnected.agentManager, "hasInFlightRun").mockReturnValue(false);
    vi.spyOn(runtimeReconnected.agentManager, "streamAgent").mockImplementation((_id, prompt) => {
      reconnectedPrompts.push(prompt);
      return (async function* () {})();
    });
    await host.start();
    await new Promise((resolve) => setTimeout(resolve, 40));

    const afterReconnect = await runtimeReconnected.agentMessages.list(agentId);
    expect(afterReconnect.held).toBe(true);
    expect(afterReconnect.items.map((item) => ({ id: item.id, held: item.held }))).toEqual([
      { id: "m3", held: true },
    ]);
    expect(reconnectedPrompts).toEqual([]);
  } finally {
    await host.close();
    await removeTempDir(root);
  }
});

test("Worker queue isolates batches by WorkerAuthority and re-attaches Desktop browser authority on explicit held resume after reconnect", async () => {
  const root = await createTempDir("paseo-authority-isolation-", { cleanup: "manual" });
  const workspaceId = "wks_0000000000000007";
  const agentId = "agent-authority";
  const now = new Date().toISOString();

  const executedBy: string[] = [];
  const makeDesktopClient = (
    id: string,
    target: { browserGrants: { receiveResponse: Function } },
  ) => ({
    id,
    hostKind: "desktop app" as const,
    supportedCommands: ["list_tabs"] as const,
    sendBrowserAutomationRequest: (request: { requestId: string }) => {
      executedBy.push(id);
      queueMicrotask(() => {
        target.browserGrants.receiveResponse(
          {
            type: "browser.automation.execute.response",
            payload: {
              requestId: request.requestId,
              ok: true,
              result: {
                command: "list_tabs",
                tabs: [
                  {
                    browserId: "11111111-1111-4111-8111-111111111111",
                    title: id,
                    url: "https://example.internal",
                    isActive: true,
                    isLoading: false,
                  },
                ],
              },
            },
          },
          [id],
        );
      });
    },
  });

  let host = createWorkerHost(root, a, "pod-1", ["codex"]);
  try {
    await host.start();
    const runtime = host.getWorkerRuntime()!;
    await host.workspaces.upsert(
      createPersistedWorkspaceRecord({
        workspaceId,
        serverId: host.identity.serverId,
        projectId: "proj-1",
        displayName: "Workspace",
        cwd: "/workspace/app",
        kind: "directory",
        createdAt: now,
        updatedAt: now,
      }),
    );
    await host.agents.upsert({
      id: agentId,
      provider: "codex",
      cwd: "/workspace/app",
      workspaceId,
      config: {},
      createdAt: now,
      updatedAt: now,
      persistence: { provider: "codex", sessionId: "thr-auth" },
    });
    await host.agents.flush();

    const authorityA = new WorkerAuthority(host, [
      "daemon.read",
      "workspace.read",
      "workspace.write",
    ]);
    const authorityB = new WorkerAuthority(host, [
      "daemon.read",
      "workspace.read",
      "workspace.write",
    ]);
    runtime.browserGrants.registerDesktop(
      authorityA,
      makeDesktopClient("desktop-A", runtime) as never,
      new AbortController().signal,
    );
    runtime.browserGrants.registerDesktop(
      authorityB,
      makeDesktopClient("desktop-B", runtime) as never,
      new AbortController().signal,
    );

    let inFlight = true;
    const runs: Array<{
      prompt: unknown;
      authority: WorkerAuthority | undefined;
      desktopId: unknown;
    }> = [];
    vi.spyOn(runtime.agentManager, "hasInFlightRun").mockImplementation(() => inFlight);
    vi.spyOn(runtime.agentManager, "canSteer").mockReturnValue(true);
    vi.spyOn(runtime.agentManager, "steerOrReplaceActiveTurn").mockResolvedValue({
      status: "not_running",
    });
    vi.spyOn(runtime.agentManager, "getAgent").mockImplementation(
      () =>
        ({
          id: agentId,
          provider: "codex",
          cwd: "/workspace/app",
          workspaceId,
          lifecycle: inFlight ? "running" : "idle",
          title: "Worker agent",
        }) as never,
    );
    vi.spyOn(runtime.agentManager, "streamAgent").mockImplementation(
      (_id, prompt, _opts, promptStart) => {
        const activeAuthority = workerAdmission.getStore();
        const entry: {
          prompt: unknown;
          authority: WorkerAuthority | undefined;
          desktopId: unknown;
        } = {
          prompt,
          authority: activeAuthority,
          desktopId: undefined,
        };
        runs.push(entry);
        promptStart?.bind({
          token: `tok-auth-${runs.length}`,
          kind: "foreground",
          notificationOnly: false,
          notificationOnlySources: null,
          holdsRewind: false,
          stagedEvents: [],
          start: { status: "started", turnId: `turn-auth-${runs.length}` },
          turnStartedPromise: Promise.resolve(),
          resolveTurnStarted: () => {},
          settled: false,
          settledPromise: new Promise<void>(() => {}),
          resolveSettled: () => {},
        });
        return (async function* () {})();
      },
    );

    // 1. Desktop A queues two plain-text prompts (coalesced), Desktop B queues one (isolated batch).
    for (const [auth, id, text] of [
      [authorityA, "a-1", "from desktop A part 1"],
      [authorityA, "a-2", "from desktop A part 2"],
      [authorityB, "b-1", "from desktop B"],
    ] as const) {
      const prompt = await resolveAgentPrompt({ paseoHome: host.home, text });
      await host.admitSend(agentId, () =>
        workerAdmission.run(auth, () =>
          sendWorkerMessage({
            host,
            agentId,
            msg: {
              type: "send_agent_message_request",
              requestId: `req-${id}`,
              agentId,
              messageId: id,
              text,
              activeTurnBehavior: "queue",
            },
            prompt,
            agentManager: runtime.agentManager,
            agentMessages: runtime.agentMessages,
            messageReceipts: runtime.messageReceipts,
            prepare: async () => {},
            logger: pino({ level: "silent" }),
          }),
        ),
      );
    }

    // Turn 1 drains Desktop A's coalesced batch under authorityA (desktop-A), NOT merged with Desktop B.
    inFlight = false;
    runtime.agentMessages.notifyTurnEnded(agentId);
    await vi.waitFor(() => expect(runs).toHaveLength(1), { timeout: 5_000 });
    expect(String(runs[0]?.prompt)).toContain("from desktop A part 1");
    expect(String(runs[0]?.prompt)).toContain("from desktop A part 2");
    expect(String(runs[0]?.prompt)).not.toContain("from desktop B");
    expect(runs[0]?.authority).toBe(authorityA);
    const resA = await runtime.browserGrants.execute(
      runs[0]!.authority!,
      { workspaceId, cwd: "/workspace/app", command: { command: "list_tabs", args: {} } },
      () => {},
    );
    expect(resA).toMatchObject({
      ok: true,
      result: { command: "list_tabs", tabs: [{ title: "desktop-A" }] },
    });

    // Turn 2 drains Desktop B's batch under authorityB (desktop-B).
    runtime.agentMessages.notifyTurnEnded(agentId);
    await vi.waitFor(() => expect(runs).toHaveLength(2), { timeout: 5_000 });
    expect(String(runs[1]?.prompt)).toContain("from desktop B");
    expect(runs[1]?.authority).toBe(authorityB);
    const resB = await runtime.browserGrants.execute(
      runs[1]!.authority!,
      { workspaceId, cwd: "/workspace/app", command: { command: "list_tabs", args: {} } },
      () => {},
    );
    expect(resB).toMatchObject({
      ok: true,
      result: { command: "list_tabs", tabs: [{ title: "desktop-B" }] },
    });

    // 1b. Desktop B promoting a non-held prefix must NOT overwrite Desktop A's live authority
    //     or coalesce Desktop A + Desktop B into one turn.
    inFlight = true;
    for (const [auth, id, text] of [
      [authorityA, "p-a", "live from desktop A"],
      [authorityB, "p-b", "live from desktop B"],
    ] as const) {
      const prompt = await resolveAgentPrompt({ paseoHome: host.home, text });
      await host.admitSend(agentId, () =>
        workerAdmission.run(auth, () =>
          sendWorkerMessage({
            host,
            agentId,
            msg: {
              type: "send_agent_message_request",
              requestId: `req-${id}`,
              agentId,
              messageId: id,
              text,
              activeTurnBehavior: "queue",
            },
            prompt,
            agentManager: runtime.agentManager,
            agentMessages: runtime.agentMessages,
            messageReceipts: runtime.messageReceipts,
            prepare: async () => {},
            logger: pino({ level: "silent" }),
          }),
        ),
      );
    }
    const beforePromote = await runtime.agentMessages.list(agentId);
    expect(beforePromote.items.map((item) => item.id)).toEqual(["p-a", "p-b"]);
    inFlight = false;
    const promoted = await workerAdmission.run(authorityB, () =>
      runtime.agentMessages.promote(agentId, "p-b", "steer"),
    );
    expect(promoted.status).toBe("promoted");
    if (promoted.status === "promoted") {
      expect(await promoted.dispatched).toEqual(["p-a"]);
    }
    await vi.waitFor(() => expect(runs).toHaveLength(3), { timeout: 5_000 });
    expect(String(runs[2]?.prompt)).toContain("live from desktop A");
    expect(String(runs[2]?.prompt)).not.toContain("live from desktop B");
    expect(runs[2]?.authority).toBe(authorityA);

    runtime.agentMessages.notifyTurnEnded(agentId);
    await vi.waitFor(() => expect(runs).toHaveLength(4), { timeout: 5_000 });
    expect(String(runs[3]?.prompt)).toContain("live from desktop B");
    expect(runs[3]?.authority).toBe(authorityB);

    // 2. Desktop A queues a browser task -> Stop -> Host closes (idle retire) -> Desktop A reconnects
    //    and re-registers browser -> explicit releaseHeld re-attaches new Desktop authority!
    inFlight = true;
    const browserPrompt = await resolveAgentPrompt({
      paseoHome: host.home,
      text: "check my browser tab after reconnect",
    });
    await host.admitSend(agentId, () =>
      workerAdmission.run(authorityA, () =>
        sendWorkerMessage({
          host,
          agentId,
          msg: {
            type: "send_agent_message_request",
            requestId: "req-browser-held",
            agentId,
            messageId: "m-browser-held",
            text: "check my browser tab after reconnect",
            activeTurnBehavior: "queue",
          },
          prompt: browserPrompt,
          agentManager: runtime.agentManager,
          agentMessages: runtime.agentMessages,
          messageReceipts: runtime.messageReceipts,
          prepare: async () => {},
          logger: pino({ level: "silent" }),
        }),
      ),
    );
    expect(await runtime.agentMessages.holdRecipient(agentId)).toBe(true);
    await host.close();

    // Rebuild Host (simulating idle retirement + Desktop reconnect).
    host = createWorkerHost(root, a, "pod-1", ["codex"]);
    const runtimeReconnected = host.getWorkerRuntime()!;
    const authorityReconnected = new WorkerAuthority(host, [
      "daemon.read",
      "workspace.read",
      "workspace.write",
    ]);
    runtimeReconnected.browserGrants.registerDesktop(
      authorityReconnected,
      makeDesktopClient("desktop-A-reconnected", runtimeReconnected) as never,
      new AbortController().signal,
    );

    const reconnectedRuns: Array<{ prompt: unknown; authority: WorkerAuthority | undefined }> = [];
    vi.spyOn(runtimeReconnected.agentManager, "hasInFlightRun").mockReturnValue(false);
    vi.spyOn(runtimeReconnected.agentManager, "getAgent").mockReturnValue({
      id: agentId,
      provider: "codex",
      cwd: "/workspace/app",
      workspaceId,
      lifecycle: "idle",
      title: "Worker agent",
    } as never);
    vi.spyOn(runtimeReconnected.agentManager, "streamAgent").mockImplementation(
      (_id, prompt, _opts, promptStart) => {
        reconnectedRuns.push({ prompt, authority: workerAdmission.getStore() });
        promptStart?.bind({
          token: "tok-auth-reconnected",
          kind: "foreground",
          notificationOnly: false,
          notificationOnlySources: null,
          holdsRewind: false,
          stagedEvents: [],
          start: { status: "started", turnId: "turn-auth-reconnected" },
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
    // Background start restores as held and NEVER auto-dispatches or auto-binds an online Desktop.
    await new Promise((resolve) => setTimeout(resolve, 30));
    expect(reconnectedRuns).toEqual([]);

    // User explicitly resumes from reconnected Desktop -> executes with desktop-A-reconnected!
    await workerAdmission.run(authorityReconnected, () =>
      runtimeReconnected.agentMessages.releaseHeld(agentId),
    );
    await vi.waitFor(() => expect(reconnectedRuns).toHaveLength(1), { timeout: 5_000 });
    expect(String(reconnectedRuns[0]?.prompt)).toContain("check my browser tab after reconnect");
    expect(reconnectedRuns[0]?.authority).toBe(authorityReconnected);
    const resReconnected = await runtimeReconnected.browserGrants.execute(
      reconnectedRuns[0]!.authority!,
      { workspaceId, cwd: "/workspace/app", command: { command: "list_tabs", args: {} } },
      () => {},
    );
    expect(resReconnected).toMatchObject({
      ok: true,
      result: { command: "list_tabs", tabs: [{ title: "desktop-A-reconnected" }] },
    });

    // 3. Re-queue a held image prompt -> Stop -> Host closes (idle retire) -> Desktop reconnects ->
    //    a failed new queue admission must NOT reopen or rebind it, while a valid new queue request
    //    via sendWorkerMessage rebinds the held message to the reconnected Desktop in FIFO order
    //    (even when separateImagePrompts dispatches the held message in its own turn ahead of it).
    let reconnectedInFlight = true;
    vi.spyOn(runtimeReconnected.agentManager, "hasInFlightRun").mockImplementation(
      () => reconnectedInFlight,
    );
    const tinyPngBase64 =
      "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aRX0AAAAASUVORK5CYII=";
    const heldImagePrompt = await resolveAgentPrompt({
      paseoHome: host.home,
      text: "inspect screenshot on browser after queue reopen",
      images: [{ data: tinyPngBase64, mimeType: "image/png" }],
    });
    await host.admitSend(agentId, () =>
      workerAdmission.run(authorityReconnected, () =>
        sendWorkerMessage({
          host,
          agentId,
          msg: {
            type: "send_agent_message_request",
            requestId: "req-browser-held-newq",
            agentId,
            messageId: "m-browser-held-newq",
            text: "inspect screenshot on browser after queue reopen",
            images: [{ data: tinyPngBase64, mimeType: "image/png" }],
            activeTurnBehavior: "queue",
          },
          prompt: heldImagePrompt,
          agentManager: runtimeReconnected.agentManager,
          agentMessages: runtimeReconnected.agentMessages,
          messageReceipts: runtimeReconnected.messageReceipts,
          prepare: async () => {},
          logger: pino({ level: "silent" }),
        }),
      ),
    );
    expect(await runtimeReconnected.agentMessages.holdRecipient(agentId)).toBe(true);
    await host.close();

    host = createWorkerHost(root, a, "pod-1", ["codex"]);
    const runtimeReconnected2 = host.getWorkerRuntime()!;
    const authorityReconnected2 = new WorkerAuthority(host, [
      "daemon.read",
      "workspace.read",
      "workspace.write",
    ]);
    runtimeReconnected2.browserGrants.registerDesktop(
      authorityReconnected2,
      makeDesktopClient("desktop-A-reconnected-2", runtimeReconnected2) as never,
      new AbortController().signal,
    );

    const newQueueRuns: Array<{ prompt: unknown; authority: WorkerAuthority | undefined }> = [];
    vi.spyOn(runtimeReconnected2.agentManager, "hasInFlightRun").mockReturnValue(false);
    vi.spyOn(runtimeReconnected2.agentManager, "getAgent").mockReturnValue({
      id: agentId,
      provider: "codex",
      cwd: "/workspace/app",
      workspaceId,
      lifecycle: "idle",
      title: "Worker agent",
    } as never);
    vi.spyOn(runtimeReconnected2.agentManager, "streamAgent").mockImplementation(
      (_id, prompt, _opts, promptStart) => {
        newQueueRuns.push({ prompt, authority: workerAdmission.getStore() });
        promptStart?.bind({
          token: `tok-auth-newq-${newQueueRuns.length}`,
          kind: "foreground",
          notificationOnly: false,
          notificationOnlySources: null,
          holdsRewind: false,
          stagedEvents: [],
          start: { status: "started", turnId: `turn-auth-newq-${newQueueRuns.length}` },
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
    // Failed new queue admission must leave the held message paused without dispatching.
    const emptyPrompt = await resolveAgentPrompt({ paseoHome: host.home, text: "   " });
    await expect(
      host.admitSend(agentId, () =>
        workerAdmission.run(authorityReconnected2, () =>
          sendWorkerMessage({
            host,
            agentId,
            msg: {
              type: "send_agent_message_request",
              requestId: "req-empty-fail",
              agentId,
              messageId: "m-empty-fail",
              text: "   ",
              activeTurnBehavior: "queue",
            },
            prompt: emptyPrompt,
            agentManager: runtimeReconnected2.agentManager,
            agentMessages: runtimeReconnected2.agentMessages,
            messageReceipts: runtimeReconnected2.messageReceipts,
            prepare: async () => {},
            logger: pino({ level: "silent" }),
          }),
        ),
      ),
    ).rejects.toThrow("Agent message is empty");
    await new Promise((resolve) => setTimeout(resolve, 30));
    expect(newQueueRuns).toEqual([]);
    expect((await runtimeReconnected2.agentMessages.list(agentId)).held).toBe(true);

    // Valid new queue request reopens the held message in FIFO order under authorityReconnected2.
    const followUpPrompt = await resolveAgentPrompt({
      paseoHome: host.home,
      text: "then summarize the page",
    });
    await host.admitSend(agentId, () =>
      workerAdmission.run(authorityReconnected2, () =>
        sendWorkerMessage({
          host,
          agentId,
          msg: {
            type: "send_agent_message_request",
            requestId: "req-new-queue",
            agentId,
            messageId: "m-new-queue",
            text: "then summarize the page",
            activeTurnBehavior: "queue",
          },
          prompt: followUpPrompt,
          agentManager: runtimeReconnected2.agentManager,
          agentMessages: runtimeReconnected2.agentMessages,
          messageReceipts: runtimeReconnected2.messageReceipts,
          prepare: async () => {},
          logger: pino({ level: "silent" }),
        }),
      ),
    );

    // Turn 1: held image prompt runs ALONE first under desktop-A-reconnected-2.
    await vi.waitFor(() => expect(newQueueRuns).toHaveLength(1), { timeout: 5_000 });
    expect(JSON.stringify(newQueueRuns[0]?.prompt)).toContain(
      "inspect screenshot on browser after queue reopen",
    );
    expect(JSON.stringify(newQueueRuns[0]?.prompt)).not.toContain("then summarize the page");
    expect(newQueueRuns[0]?.authority).toBe(authorityReconnected2);
    const resReconnected2 = await runtimeReconnected2.browserGrants.execute(
      newQueueRuns[0]!.authority!,
      { workspaceId, cwd: "/workspace/app", command: { command: "list_tabs", args: {} } },
      () => {},
    );
    expect(resReconnected2).toMatchObject({
      ok: true,
      result: { command: "list_tabs", tabs: [{ title: "desktop-A-reconnected-2" }] },
    });

    // Turn 2: new queue follow-up runs second under authorityReconnected2.
    runtimeReconnected2.agentMessages.notifyTurnEnded(agentId);
    await vi.waitFor(() => expect(newQueueRuns).toHaveLength(2), { timeout: 5_000 });
    expect(String(newQueueRuns[1]?.prompt)).toContain("then summarize the page");
    expect(newQueueRuns[1]?.authority).toBe(authorityReconnected2);
    expect(executedBy).toEqual([
      "desktop-A",
      "desktop-B",
      "desktop-A-reconnected",
      "desktop-A-reconnected-2",
    ]);
  } finally {
    await host.close();
    await removeTempDir(root);
  }
});

test("LogicalHost.close settles in-flight Worker run instead of deadlocking when abandoned session.close rejects", async () => {
  const root = await createTempDir("paseo-rollover-shutdown-", { cleanup: "manual" });
  const workspaceId = "wks_0000000000000008";
  const now = new Date().toISOString();
  const host = createWorkerHost(root, a, "pod-1", ["codex"]);
  try {
    await host.start();
    const runtime = host.getWorkerRuntime()!;
    await host.workspaces.upsert(
      createPersistedWorkspaceRecord({
        workspaceId,
        serverId: host.identity.serverId,
        projectId: "proj-1",
        displayName: "Workspace",
        cwd: "/workspace/app",
        kind: "directory",
        createdAt: now,
        updatedAt: now,
      }),
    );

    const authority = new WorkerAuthority(host, [
      "daemon.read",
      "workspace.read",
      "workspace.write",
    ]);
    const subscribers = new Set<(event: unknown) => void>();
    let resolveTurnStarted!: () => void;
    const turnStarted = new Promise<void>((resolve) => {
      resolveTurnStarted = resolve;
    });
    const fakeSession = {
      provider: "codex" as const,
      id: "thr-rollover",
      capabilities: {
        supportsStreaming: true,
        supportsSessionPersistence: true,
        supportsDynamicModes: false,
        supportsMcpServers: false,
        supportsReasoningStream: false,
        supportsToolInvocations: true,
        supportsInteractivePermissions: false,
        supportsMidTurnSteer: false,
      },
      subscribe: (cb: (event: unknown) => void) => {
        subscribers.add(cb);
        return () => subscribers.delete(cb);
      },
      startTurn: async () => {
        for (const cb of subscribers) {
          cb({ type: "turn_started", provider: "codex", turnId: "turn-hold" });
        }
        resolveTurnStarted();
        return { turnId: "turn-hold" };
      },
      interrupt: async () => {},
      close: async () => {
        throw new Error("Worker Pod was replaced before FINISHED; process outcome may be unknown");
      },
      respondToPermission: async () => {},
      describePersistence: () => ({ provider: "codex" as const, sessionId: "thr-rollover" }),
    };

    const codexClient = (
      runtime.agentManager as unknown as {
        clients: Map<string, { createSession: Function }>;
      }
    ).clients.get("codex")!;
    vi.spyOn(codexClient, "createSession").mockResolvedValue(fakeSession as never);

    const created = await workerAdmission.run(authority, () =>
      runtime.agentManager.createAgent(
        {
          provider: "codex",
          cwd: "/workspace/app",
        },
        undefined,
        { workspaceId },
      ),
    );

    const stream = runtime.agentManager.streamAgent(created.id, "hold");
    const drained = workerAdmission.run(authority, async () => {
      const events: unknown[] = [];
      for await (const event of stream) events.push(event);
      return events;
    });
    await turnStarted;
    await vi.waitFor(
      () => expect(runtime.agentManager.getAgent(created.id)?.lifecycle).toBe("running"),
      { timeout: 5_000 },
    );

    // Simulate Pod rollover retirement: host.close() MUST complete promptly rather than
    // deadlocking on host.operations waiting for pendingRun.settledPromise.
    const closeResult = await Promise.race([
      host.close().then(() => "closed" as const),
      new Promise<"timeout">((resolve) => setTimeout(() => resolve("timeout"), 2_000)),
    ]);
    expect(closeResult).toBe("closed");
    const events = await drained;
    expect(events.some((e) => (e as { type?: string }).type === "turn_canceled")).toBe(true);
    // A failed shutdown close must not publish a resumable "closed" lifecycle state.
    expect(runtime.agentManager.getAgent(created.id)?.lifecycle).not.toBe("closed");

    // Replacement Pod generation on the same home must open cleanly without SQLite lock errors.
    const replacementHost = createWorkerHost(root, a, "pod-2", ["codex"]);
    try {
      await replacementHost.start();
    } finally {
      await replacementHost.close();
    }
  } finally {
    await removeTempDir(root);
  }
});
