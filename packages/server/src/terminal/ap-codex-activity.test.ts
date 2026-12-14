import { EventEmitter, once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import type { IncomingMessage, ServerResponse } from "node:http";
import { createServer } from "node:https";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import {
  createPaseoAdmissionFixture,
  type PaseoAdmissionFixture,
} from "../server/test-utils/paseo-admission-fixture.js";
import { bindWorkerBridgeTarget } from "../server/worker-bridge-tls.js";
import { AP_CODEX_ACTIVITY, createApCodexActivity } from "./ap-codex-activity.js";
import type { TerminalWorkerConnection } from "./terminal-worker-client.js";

const recordedDelays: number[] = [];
let autoResolveDelays = true;
const pendingDelays: Array<{ ms: number; resolve: () => void; reject: (err: unknown) => void }> =
  [];

vi.mock("node:timers/promises", async (importOriginal) => ({
  ...(await importOriginal<typeof import("node:timers/promises")>()),
  setTimeout(ms: number, _value: undefined, options?: { signal?: AbortSignal }) {
    recordedDelays.push(ms);
    const signal = options?.signal;
    if (signal?.aborted) return Promise.reject(signal.reason);
    if (autoResolveDelays) {
      return new Promise<void>((resolve, reject) => {
        const onAbort = () => {
          clearImmediate(handle);
          reject(signal?.reason);
        };
        const handle = setImmediate(() => {
          signal?.removeEventListener("abort", onAbort);
          resolve();
        });
        signal?.addEventListener("abort", onAbort, { once: true });
      });
    }
    return new Promise<void>((resolve, reject) => {
      const entry = {
        ms,
        resolve: () => {
          signal?.removeEventListener("abort", onAbort);
          resolve();
        },
        reject: (err: unknown) => {
          signal?.removeEventListener("abort", onAbort);
          reject(err);
        },
      };
      const onAbort = () => {
        const index = pendingDelays.indexOf(entry);
        if (index !== -1) pendingDelays.splice(index, 1);
        reject(signal?.reason);
      };
      signal?.addEventListener("abort", onAbort, { once: true });
      pendingDelays.push(entry);
    });
  },
}));

class FakeWorkerConnection extends EventEmitter implements TerminalWorkerConnection {
  connected = true;
  readonly workerPid = 100;

  send() {
    return true;
  }

  disconnect() {
    if (!this.connected) return;
    this.connected = false;
    this.emit("close");
  }
}

const VALID_KEY_1 = "ABCDEFGHIJKLMNOPQRSTUVWXYZ";
const VALID_KEY_2 = "234567ABCDEFGHIJKLMNOPQRST";
const VALID_TOKEN = "a".repeat(43);

let home: string;
let fixture: PaseoAdmissionFixture;

beforeEach(async () => {
  recordedDelays.length = 0;
  pendingDelays.length = 0;
  autoResolveDelays = true;
  home = await mkdtemp(join(tmpdir(), "paseo-codex-activity-"));
  fixture = await createPaseoAdmissionFixture(home);
});

afterEach(async () => {
  vi.restoreAllMocks();
  await fixture?.close();
  if (home) await rm(home, { recursive: true, force: true });
});

async function startActivityServer(
  onActivity: (req: IncomingMessage, res: ServerResponse, attempt: number) => void,
) {
  const dir = join(home, `worker-${Math.random().toString(16).slice(2, 10)}`);
  await fixture.workerCertificate(dir, "pod-one");
  const [ca, cert, key] = await Promise.all(
    ["ca.pem", "server.pem", "server.key"].map((file) => readFile(join(dir, file))),
  );
  let activityRequests = 0;
  const openResponses = new Set<ServerResponse>();
  const server = createServer(
    { ca, cert, key, requestCert: true, rejectUnauthorized: true, minVersion: "TLSv1.3" },
    (req, res) => {
      if (req.url === "/v1/terminal/codex-hooks") {
        if (req.method === "HEAD" || req.method === "PUT" || req.method === "DELETE") {
          res.writeHead(204, { "x-ap-terminal-codex-activity": AP_CODEX_ACTIVITY });
          res.end();
          return;
        }
      }
      if (req.url === "/v1/terminal/activity" && req.method === "GET") {
        activityRequests++;
        openResponses.add(res);
        res.once("close", () => openResponses.delete(res));
        onActivity(req, res, activityRequests);
        return;
      }
      res.writeHead(404);
      res.end();
    },
  );
  const listening = once(server, "listening");
  server.listen(0, "127.0.0.1");
  await listening;
  const baseUrl = `https://127.0.0.1:${(server.address() as AddressInfo).port}`;
  const files = fixture.config.bridgeDirectory;
  const authority = new AbortController();
  const target = bindWorkerBridgeTarget(
    {
      url: baseUrl.replace("https:", "wss:") + "/v1/process",
      podUid: "pod-one",
      tlsServerName: "pod-one.test",
      workerCaFile: join(files, "worker-ca.pem"),
      clientCertFile: join(files, "client.pem"),
      clientKeyFile: join(files, "client.key"),
    },
    authority.signal,
  );
  return {
    url: `${baseUrl}/v1/terminal`,
    target,
    authority,
    get activityRequests() {
      return activityRequests;
    },
    async close() {
      authority.abort();
      for (const res of openResponses) res.destroy();
      const closed = once(server, "close");
      server.close();
      server.closeAllConnections();
      await closed;
    },
  };
}

test("backs off exponentially on 200 empty EOF and resets only after a valid report or >=5s open stream", async () => {
  let fakeNow = 1_000;
  vi.spyOn(Date, "now").mockImplementation(() => fakeNow);

  const applied: Array<[string, string]> = [];
  const ctx = await startActivityServer((_req, res, attempt) => {
    res.writeHead(200, { "content-type": "application/x-ndjson" });
    if (attempt <= 6) {
      // Immediate 200 empty EOF must NOT reset backoff.
      res.end();
      return;
    }
    if (attempt === 7) {
      // Apply a valid report then close -> resets backoff to 250ms.
      res.write(
        `${JSON.stringify({ terminalId: "term-1", token: VALID_TOKEN, state: "running" })}\n`,
      );
      res.end();
      return;
    }
    if (attempt === 8) {
      // Empty EOF after reset -> grows to 500ms next.
      res.end();
      return;
    }
    if (attempt === 9) {
      // Flush headers so the client records openedAt, then stay open >= 5_000ms before EOF.
      res.flushHeaders();
      setTimeout(() => {
        fakeNow += 5_000;
        res.end();
      }, 25);
      return;
    }
    // Keep attempt 10 open until close.
  });

  const worker = new FakeWorkerConnection();
  const owner = {
    validateTerminalActivityToken: () => "valid" as const,
    setTerminalActivity: async (terminalId: string, state: string) => {
      applied.push([terminalId, state]);
    },
  };
  const activity = createApCodexActivity({
    url: ctx.url,
    workerId: "ctr-000000000001",
    target: ctx.target,
    signal: ctx.authority.signal,
  });

  try {
    await activity.apply(true);
    activity.bind(worker, VALID_KEY_1, owner);

    await expect.poll(() => ctx.activityRequests).toBe(10);
    expect(applied).toEqual([["term-1", "working"]]);
    expect(recordedDelays).toEqual([
      250, // after attempt 1 empty EOF
      500, // after attempt 2 empty EOF
      1_000, // after attempt 3 empty EOF
      2_000, // after attempt 4 empty EOF
      5_000, // after attempt 5 empty EOF
      5_000, // after attempt 6 empty EOF (capped)
      250, // after attempt 7 valid report (reset)
      500, // after attempt 8 empty EOF
      250, // after attempt 9 >=5s open stream (reset)
    ]);
  } finally {
    activity.close();
    await ctx.close();
  }
});

test.each([401, 403, 404, 405, 409])(
  "stops reconnecting immediately on non-retryable HTTP %i and resumes on apply(true) or rebind",
  async (statusCode) => {
    let rejectStatus: number | null = statusCode;
    const applied: Array<[string, string]> = [];
    const ctx = await startActivityServer((_req, res) => {
      if (rejectStatus !== null) {
        res.writeHead(rejectStatus);
        res.end();
        return;
      }
      res.writeHead(200, { "content-type": "application/x-ndjson" });
      res.write(`${JSON.stringify({ terminalId: "term-1", token: VALID_TOKEN, state: "idle" })}\n`);
    });

    const worker = new FakeWorkerConnection();
    const owner = {
      validateTerminalActivityToken: () => "valid" as const,
      setTerminalActivity: async (terminalId: string, state: string) => {
        applied.push([terminalId, state]);
      },
    };
    const activity = createApCodexActivity({
      url: ctx.url,
      workerId: "ctr-000000000001",
      target: ctx.target,
      signal: ctx.authority.signal,
    });

    try {
      await activity.apply(true);
      activity.bind(worker, VALID_KEY_1, owner);

      await expect.poll(() => ctx.activityRequests).toBe(1);
      await new Promise((resolve) => setTimeout(resolve, 40));
      expect(ctx.activityRequests).toBe(1);
      expect(recordedDelays).toEqual([]);

      // Re-enabling via apply(true) (for 409) or re-binding starts a fresh stream.
      rejectStatus = null;
      if (statusCode === 409) {
        await activity.apply(true);
      } else {
        activity.bind(worker, VALID_KEY_2, owner);
      }
      await expect.poll(() => applied).toEqual([["term-1", "idle"]]);
    } finally {
      activity.close();
      await ctx.close();
    }
  },
);

test("generation isolation guards stale in-flight setTerminalActivity RPCs and cleans up close listeners on rebind", async () => {
  const firstRpcStarted = Promise.withResolvers<void>();
  const releaseFirstRpc = Promise.withResolvers<void>();
  const calls: Array<{ owner: string; terminalId: string; state: string }> = [];
  const seenKeys: string[] = [];

  const ctx = await startActivityServer((req, res) => {
    const key = String(req.headers["x-ap-terminal-activity-stream"] ?? "");
    seenKeys.push(key);
    res.writeHead(200, { "content-type": "application/x-ndjson" });
    if (key === VALID_KEY_1) {
      // Two lines in one chunk: line 1 blocks inside setTerminalActivity while bind() replaces the stream.
      res.write(
        `${JSON.stringify({ terminalId: "term-1", token: VALID_TOKEN, state: "running" })}\n` +
          `${JSON.stringify({ terminalId: "term-1", token: VALID_TOKEN, state: "idle" })}\n`,
      );
      return;
    }
    res.write(
      `${JSON.stringify({ terminalId: "term-1", token: VALID_TOKEN, state: "needs-input" })}\n`,
    );
  });

  const worker1 = new FakeWorkerConnection();
  const worker2 = new FakeWorkerConnection();
  // Model ordered v7 IPC on worker1 (sent -> committed in FIFO order -> ACK may return late)
  // vs isolated per-connection owner state on worker2.
  const worker1Committed: string[] = [];
  const worker1State = new Map<string, string>();
  const worker2State = new Map<string, string>();
  const acked: string[] = [];
  const owner1 = {
    validateTerminalActivityToken: () => "valid" as const,
    setTerminalActivity: async (terminalId: string, state: string) => {
      calls.push({ owner: "owner1", terminalId, state });
      // Ordered v7 channel commits this state before any later request on worker1,
      // while its ACK stays in flight until releaseFirstRpc resolves.
      worker1Committed.push(`owner1:${state}`);
      worker1State.set(terminalId, state);
      if (calls.length === 1) {
        firstRpcStarted.resolve();
        await releaseFirstRpc.promise;
      }
      acked.push(`owner1:${state}`);
    },
  };
  const owner1Rotated = {
    validateTerminalActivityToken: () => "valid" as const,
    setTerminalActivity: async (terminalId: string, state: string) => {
      calls.push({ owner: "owner1Rotated", terminalId, state });
      worker1Committed.push(`owner1Rotated:${state}`);
      worker1State.set(terminalId, state);
      acked.push(`owner1Rotated:${state}`);
    },
  };
  const owner2 = {
    validateTerminalActivityToken: () => "valid" as const,
    setTerminalActivity: async (terminalId: string, state: string) => {
      calls.push({ owner: "owner2", terminalId, state });
      worker2State.set(terminalId, state);
      acked.push(`owner2:${state}`);
    },
  };
  const activity = createApCodexActivity({
    url: ctx.url,
    workerId: "ctr-000000000001",
    target: ctx.target,
    signal: ctx.authority.signal,
  });

  try {
    await activity.apply(true);
    activity.bind(worker1, VALID_KEY_1, owner1);
    expect(worker1.listenerCount("close")).toBe(1);

    await firstRpcStarted.promise;

    // Rebind on the SAME worker replaces the close listener without leaking a duplicate.
    // The new stream's "attention" commits and ACKs while owner1's earlier ACK is still pending.
    activity.bind(worker1, VALID_KEY_2, owner1Rotated);
    expect(worker1.listenerCount("close")).toBe(1);
    await expect.poll(() => acked).toEqual(["owner1Rotated:attention"]);

    // Now release the old stream's late ACK: line 2 ("idle") MUST NOT be dispatched,
    // and worker1's committed state remains "attention".
    releaseFirstRpc.resolve();
    await expect.poll(() => acked).toEqual(["owner1Rotated:attention", "owner1:working"]);
    await new Promise((resolve) => setTimeout(resolve, 30));
    expect(calls).toEqual([
      { owner: "owner1", terminalId: "term-1", state: "working" },
      { owner: "owner1Rotated", terminalId: "term-1", state: "attention" },
    ]);
    expect(worker1Committed).toEqual(["owner1:working", "owner1Rotated:attention"]);
    expect(worker1State.get("term-1")).toBe("attention");

    // Rebind to a different worker removes worker1's listener; worker1 closing must not affect worker2.
    activity.bind(worker2, VALID_KEY_2, owner2);
    expect(worker1.listenerCount("close")).toBe(0);
    expect(worker2.listenerCount("close")).toBe(1);

    worker1.disconnect();
    await expect.poll(() => worker2State.get("term-1")).toBe("attention");
    await expect.poll(() => seenKeys.length).toBeGreaterThanOrEqual(3);

    // Binding with null key or calling close() removes worker2's close listener.
    activity.bind(worker2, null, owner2);
    expect(worker2.listenerCount("close")).toBe(0);

    activity.bind(worker2, VALID_KEY_2, owner2);
    expect(worker2.listenerCount("close")).toBe(1);
    activity.close();
    expect(worker2.listenerCount("close")).toBe(0);
  } finally {
    releaseFirstRpc.resolve();
    activity.close();
    await ctx.close();
  }
});

test("recovers after transient 503 and cancels cleanly during backoff sleep", async () => {
  autoResolveDelays = false;
  let statusMode: "503" | "ok" = "503";
  const applied: Array<[string, string]> = [];
  const ctx = await startActivityServer((_req, res) => {
    if (statusMode === "503") {
      res.writeHead(503);
      res.end();
      return;
    }
    res.writeHead(200, { "content-type": "application/x-ndjson" });
    res.write(
      `${JSON.stringify({ terminalId: "term-503", token: VALID_TOKEN, state: "running" })}\n`,
    );
  });

  const worker = new FakeWorkerConnection();
  const owner = {
    validateTerminalActivityToken: () => "valid" as const,
    setTerminalActivity: async (terminalId: string, state: string) => {
      applied.push([terminalId, state]);
    },
  };
  const activity = createApCodexActivity({
    url: ctx.url,
    workerId: "ctr-000000000001",
    target: ctx.target,
    signal: ctx.authority.signal,
  });

  try {
    await activity.apply(true);
    activity.bind(worker, VALID_KEY_1, owner);

    // First attempt receives 503 and parks in 250ms backoff sleep.
    await expect.poll(() => pendingDelays.length).toBe(1);
    expect(pendingDelays[0]?.ms).toBe(250);

    // Recover on retry after 503.
    statusMode = "ok";
    pendingDelays.shift()!.resolve();
    await expect.poll(() => applied).toEqual([["term-503", "working"]]);

    // Trigger another 503 on rebind, then abort while sleeping in backoff: no further retry occurs.
    statusMode = "503";
    activity.bind(worker, VALID_KEY_2, owner);
    await expect.poll(() => pendingDelays.length).toBe(1);
    const requestsBeforeCancel = ctx.activityRequests;
    activity.close();
    expect(pendingDelays.length).toBe(0);
    await new Promise((resolve) => setTimeout(resolve, 40));
    expect(ctx.activityRequests).toBe(requestsBeforeCancel);
  } finally {
    activity.close();
    await ctx.close();
  }
});

test("delivers frames over real workerBridgeAgent after >10s silence without connect-timer or pool-timeout disconnect", async () => {
  const applied: Array<[string, string]> = [];
  let silenceTimer: ReturnType<typeof setTimeout> | undefined;
  const ctx = await startActivityServer((_req, res) => {
    res.writeHead(200, { "content-type": "application/x-ndjson" });
    res.flushHeaders();
    silenceTimer = setTimeout(() => {
      if (!res.destroyed && !res.writableEnded) {
        res.write(
          `${JSON.stringify({ terminalId: "term-long", token: VALID_TOKEN, state: "needs-input" })}\n`,
        );
      }
    }, 10_500);
    res.once("close", () => {
      if (silenceTimer) clearTimeout(silenceTimer);
    });
  });

  const worker = new FakeWorkerConnection();
  const owner = {
    validateTerminalActivityToken: () => "valid" as const,
    setTerminalActivity: async (terminalId: string, state: string) => {
      applied.push([terminalId, state]);
    },
  };
  const activity = createApCodexActivity({
    url: ctx.url,
    workerId: "ctr-000000000001",
    target: ctx.target,
    signal: ctx.authority.signal,
  });

  try {
    await activity.apply(true);
    activity.bind(worker, VALID_KEY_1, owner);

    await expect
      .poll(() => applied, { timeout: 15_000, interval: 100 })
      .toEqual([["term-long", "attention"]]);
    expect(ctx.activityRequests).toBe(1);
    expect(recordedDelays).toEqual([]);
  } finally {
    if (silenceTimer) clearTimeout(silenceTimer);
    activity.close();
    await ctx.close();
  }
}, 20_000);
