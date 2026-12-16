import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import pino from "pino";
import { expect, test, vi } from "vitest";
import { CentralWorkerHosts } from "./logical-hosts.js";
import type { PaseoAdmission, PaseoWorkerSnapshot } from "./paseo-admission.js";
import { AdmissionError } from "./paseo-admission.js";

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
