import { EventEmitter } from "node:events";
import { readFile } from "node:fs/promises";
import { expect, test, vi } from "vitest";
import { WebSocket } from "ws";

import { createTestLogger } from "../test-utils/test-logger.js";
import { CodexAppServerClient } from "./agent/providers/codex/app-server-transport.js";
import { JsonlRpcProcess } from "./agent/providers/jsonl-rpc-process.js";
import { WorkerBridgeProcess } from "./worker-bridge-process.js";
import { createWorkerCustomOmp } from "./worker-custom-omp.js";

vi.mock("node:fs/promises", async (importOriginal) => ({
  ...(await importOriginal<typeof import("node:fs/promises")>()),
  readFile: vi.fn(async () => Buffer.alloc(0)),
}));

vi.mock("ws", () => {
  return {
    WebSocket: vi.fn(function () {
      return Object.assign(new EventEmitter(), {
        protocol: "ap-worker-bridge.v2",
        send: vi.fn(),
        terminate: vi.fn(),
      });
    }),
  };
});

const target = {
  url: "wss://worker.test/v1/process",
  podUid: "worker-test",
  tlsServerName: "worker.test",
  workerCaFile: "test-ca.pem",
  clientCertFile: "test-client.pem",
  clientKeyFile: "test-key.pem",
};

const logger = createTestLogger();
const constructors = {
  codex: (worker: WorkerBridgeProcess) => {
    const client = new CodexAppServerClient(worker, logger);
    return { request: () => client.request("test/rpc"), close: () => client.dispose() };
  },
  omp: (worker: WorkerBridgeProcess) => {
    const client = new JsonlRpcProcess({ worker, logger, diagnosticName: "OMP RPC" });
    return { request: () => client.request({ type: "get_state" }), close: () => client.close() };
  },
};

test.each(["codex", "omp"] as const)(
  "%s close requires Worker FINISHED after TERMINATE",
  async (provider) => {
    for (const finished of [false, true]) {
      vi.mocked(WebSocket).mockClear();
      const worker = new WorkerBridgeProcess(target, {
        cwd: "/workspace",
        launch: "codex-app-server",
        writerKey: "agent-one",
      });
      const client = constructors[provider](worker);
      const exit = vi.fn();
      worker.on("exit", exit);
      try {
        const socket = await vi.waitFor(() => {
          const result = vi.mocked(WebSocket).mock.results[0];
          expect(result?.type).toBe("return");
          return result!.value;
        });
        const sendControl = (message: object) =>
          socket.emit("message", Buffer.from(JSON.stringify(message)), false);
        socket.emit("open");
        sendControl({ type: "START_PREPARED" });
        sendControl({ type: "STARTED", bytes: 32768 });
        const pending = client.request();
        void pending.catch(() => undefined);
        const closing = client.close();
        expect(socket.send).toHaveBeenCalledWith(
          JSON.stringify({ type: "TERMINATE" }),
          expect.any(Function),
        );
        if (finished) {
          sendControl({ type: "STDOUT_EOF" });
          sendControl({ type: "STDERR_EOF" });
          sendControl({ type: "FINISHED", reason: "terminated", signal: 9 });
          await closing;
          expect(exit).toHaveBeenCalledWith(null, 9);
          await expect(pending).rejects.toThrow();
        } else {
          socket.emit("close");
          const unknown = /disconnected before FINISHED.*outcome may be unknown/;
          await expect(closing).rejects.toThrow(unknown);
          await expect(pending).rejects.toThrow(unknown);
          await expect(client.close()).rejects.toThrow(unknown);
          expect(exit).not.toHaveBeenCalled();
        }
      } finally {
        await worker.terminate().catch(() => undefined);
      }
    }
  },
);

test.each(["timeout", "terminate"] as const)(
  "TLS credentials resolving after %s cannot open a bridge connection",
  async (close) => {
    vi.useFakeTimers();
    vi.mocked(readFile).mockClear();
    vi.mocked(WebSocket).mockClear();
    const certRead = Promise.withResolvers<Buffer>();
    vi.mocked(readFile).mockImplementationOnce(() => certRead.promise);
    const worker = new WorkerBridgeProcess(target, {
      cwd: "/workspace",
      launch: "codex-app-server",
      writerKey: "agent-one",
    });
    const errors: Error[] = [];
    worker.on("error", (error) => errors.push(error));
    try {
      if (close === "timeout") await vi.advanceTimersByTimeAsync(10_000);
      else await worker.terminate();
      await worker.closed;
      expect(errors.map(({ message }) => message)).toEqual([
        close === "timeout" ? "Worker bridge opening timed out" : "Worker bridge launch cancelled",
      ]);
      certRead.resolve(Buffer.alloc(0));
      await vi.advanceTimersByTimeAsync(0);
      expect(WebSocket).not.toHaveBeenCalled();
    } finally {
      await worker.terminate();
      vi.useRealTimers();
    }
  },
);

test("does not send START when the Worker still owns the same writer key", async () => {
  vi.mocked(WebSocket).mockClear();
  const worker = new WorkerBridgeProcess(target, {
    cwd: "/workspace",
    launch: "omp-rpc-ui",
    writerKey: "agent-one",
    omp: { mode: "ask" },
  });
  const onError = vi.fn();
  worker.on("error", onError);
  try {
    const socket = await vi.waitFor(() => {
      const result = vi.mocked(WebSocket).mock.results[0];
      expect(result?.type).toBe("return");
      return result!.value;
    });
    socket.emit("open");
    socket.emit("message", Buffer.from('{"type":"START_FAILED","error":"writer_busy"}'), false);
    await worker.closed;
    expect(onError).toHaveBeenCalledWith(
      expect.objectContaining({ message: expect.stringMatching(/writer_busy/) }),
    );
    expect(vi.mocked(socket.send).mock.calls.map(([data]) => JSON.parse(String(data)))).toEqual([
      {
        type: "PREPARE_START",
        podUid: target.podUid,
        launch: "omp-rpc-ui",
        writerKey: "agent-one",
      },
    ]);
  } finally {
    await worker.terminate();
  }
});

test("custom OMP lists without launching and restores the saved revision after a new one is available", async () => {
  const launch = vi.fn(() => {
    throw new Error("fixture stops at launch");
  });
  const registration = createWorkerCustomOmp(
    () => [
      { configId: "review", revision: 2, name: "Review", model: "worker/model" },
      { configId: "review", revision: 1, name: "Review", model: "worker/model" },
    ],
    launch,
  );
  const connection = await registration.connect({
    versions: [1],
    capabilities: ["session.persistence"],
  });
  const events = vi.fn();
  connection.onEvent(events);
  await connection.send({ type: "catalog", requestId: "list" });
  expect(events).toHaveBeenCalledWith(
    expect.objectContaining({
      type: "catalog",
      catalog: expect.objectContaining({
        models: expect.arrayContaining([
          { id: "review@1", label: "Review · v1 · worker/model" },
          { id: "review@2", label: "Review · v2 · worker/model" },
        ]),
      }),
    }),
  );
  expect(launch).not.toHaveBeenCalled();
  const options = {
    type: "session.open",
    sessionId: "registered-agent",
    requestId: "open",
    history: "replay",
    config: {
      cwd: "/workspace",
      model: "review@2",
      persist: true,
      env: {},
      mcpServers: {},
      settings: {},
    },
  } as const;
  await connection.send({
    ...options,
    persistence: { version: 2, data: { configId: "review", revision: 1, key: "original-key" } },
  });
  expect(launch).toHaveBeenCalledWith({
    cwd: "/workspace",
    launch: "omp-custom-agent",
    writerKey: "registered-agent",
    customOmp: { configId: "review", revision: 1 },
  });
  launch.mockClear();
  await connection.send({
    ...options,
    persistence: { version: 2, data: { configId: "review", revision: 3, key: "other-key" } },
  });
  expect(launch).not.toHaveBeenCalled();
  expect(events).toHaveBeenLastCalledWith({
    type: "request.failed",
    requestId: "open",
    error: { message: "Custom OMP definition review@3 is unavailable on this Worker" },
  });
  await connection.close();
});
