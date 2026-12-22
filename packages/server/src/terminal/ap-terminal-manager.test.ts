import { once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer, type Server } from "node:https";
import type { AddressInfo, Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, expect, test } from "vitest";
import {
  createPaseoAdmissionFixture,
  type PaseoAdmissionFixture,
} from "../server/test-utils/paseo-admission-fixture.js";
import { bindWorkerBridgeTarget } from "../server/worker-bridge-tls.js";
import { createApTerminalManager } from "./ap-terminal-manager.js";
import { TerminalRenameUnsupportedError } from "./terminal-rename-error.js";
import { attachFramedSocket } from "./terminal-worker-frames.js";
import {
  TERMINAL_WORKER_PROTOCOL_VERSION,
  type TerminalWorkerHello,
  type TerminalWorkerRequest,
} from "./terminal-worker-protocol.js";
import { TerminalWorkerIncompatibleError } from "./terminal-worker-pool.js";

const UPGRADE = "paseo-terminal-v1";
const SECRET = "test-terminal-secret";

let home: string;
let fixture: PaseoAdmissionFixture;

beforeEach(async () => {
  home = await mkdtemp(join(tmpdir(), "paseo-ap-terminal-"));
  fixture = await createPaseoAdmissionFixture(home);
});

afterEach(async () => {
  await fixture?.close();
  if (home) await rm(home, { recursive: true, force: true });
});

async function startFakeApTerminalServer(protocolVersion: number) {
  const dir = join(home, `worker-${Math.random().toString(16).slice(2, 10)}`);
  await fixture.workerCertificate(dir, "pod-one");
  const [ca, cert, key] = await Promise.all(
    ["ca.pem", "server.pem", "server.key"].map((file) => readFile(join(dir, file))),
  );
  const receivedRequests: TerminalWorkerRequest[] = [];
  const sockets = new Set<Socket>();
  let deleteCount = 0;

  const server: Server = createServer(
    { ca, cert, key, requestCert: true, rejectUnauthorized: true, minVersion: "TLSv1.3" },
    (req, res) => {
      if (req.url === "/v1/terminal" && req.method === "DELETE") {
        deleteCount += 1;
        res.writeHead(204);
        res.end();
        return;
      }
      res.writeHead(404);
      res.end();
    },
  );

  server.on("upgrade", (req, socket) => {
    const rawSocket = socket as Socket;
    sockets.add(rawSocket);
    rawSocket.once("close", () => sockets.delete(rawSocket));
    if (req.url !== "/v1/terminal" || req.headers.upgrade !== UPGRADE) {
      rawSocket.end("HTTP/1.1 400 Bad Request\r\n\r\n");
      return;
    }
    rawSocket.write(
      [
        "HTTP/1.1 101 Switching Protocols",
        "Connection: Upgrade",
        `Upgrade: ${UPGRADE}`,
        `x-ap-terminal-secret: ${SECRET}`,
        "x-ap-terminal-launch: native-argv-v1",
        "",
        "",
      ].join("\r\n"),
    );

    let authenticated = false;
    const framed = attachFramedSocket(rawSocket, (raw) => {
      if (!authenticated) {
        const hello = raw as TerminalWorkerHello;
        if (hello.type !== "hello" || hello.secret !== SECRET) {
          framed.close();
          return;
        }
        authenticated = true;
        framed.send({
          type: "helloAck",
          pid: 4242,
          protocolVersion,
        });
        return;
      }
      const message = raw as TerminalWorkerRequest;
      receivedRequests.push(message);
      switch (message.type) {
        case "listTerminals":
          framed.send({ type: "response", requestId: message.requestId, ok: true, result: [] });
          return;
        case "createTerminal": {
          const id = message.options.id ?? "term-1";
          framed.send({
            type: "terminalCreated",
            terminal: {
              id,
              name: message.options.name ?? "Shell",
              cwd: message.options.cwd,
              workspaceId: message.options.workspaceId,
              activity: null,
            },
            state: {
              rows: message.options.rows ?? 24,
              cols: message.options.cols ?? 80,
              hasOutput: false,
            },
          });
          framed.send({ type: "response", requestId: message.requestId, ok: true });
          return;
        }
        case "send":
          framed.send({ type: "response", requestId: message.requestId, ok: true });
          return;
        case "setTitle":
          framed.send({
            type: "terminalTitleChange",
            terminalId: message.terminalId,
            title: message.title,
          });
          framed.send({ type: "response", requestId: message.requestId, ok: true, result: true });
          return;
        case "killTerminal":
        case "killTerminalAndWait":
          framed.send({
            type: "terminalExit",
            terminalId: message.terminalId,
            info: { exitCode: 0, signal: null, lastOutputLines: [] },
          });
          framed.send({ type: "response", requestId: message.requestId, ok: true });
          return;
        default:
          framed.send({ type: "response", requestId: message.requestId, ok: true });
      }
    });
  });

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
    receivedRequests,
    deleteCount: () => deleteCount,
    async close() {
      authority.abort();
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

test("accepts a protocol v7 AP Worker for create/write/resize/close and rejects rename without sending setTitle", async () => {
  const server = await startFakeApTerminalServer(7);
  const manager = createApTerminalManager({
    url: server.url,
    workerId: "ctr-000000000007",
    target: server.target,
    signal: server.authority.signal,
  });
  try {
    const session = await manager.createTerminal({
      cwd: "/workspace/repo",
      workspaceId: "ws-v7",
      rows: 24,
      cols: 80,
    });
    expect(session.cwd).toBe("/workspace/repo");
    expect(session.workspaceId).toBe("ws-v7");

    session.send({ type: "input", data: "echo hi\r" });
    session.send({ type: "resize", rows: 40, cols: 120 });

    await expect(manager.setTerminalTitle(session.id, "renamed")).rejects.toThrow(
      TerminalRenameUnsupportedError,
    );
    expect(server.receivedRequests.some((req) => req.type === "setTitle")).toBe(false);

    await manager.killTerminalAndWait(session.id);

    const sendRequests = server.receivedRequests.filter((req) => req.type === "send");
    expect(sendRequests.map((req) => req.message)).toEqual([
      { type: "input", data: "echo hi\r" },
      { type: "resize", rows: 40, cols: 120 },
    ]);
    expect(
      server.receivedRequests.some(
        (req) => req.type === "killTerminalAndWait" && req.terminalId === session.id,
      ),
    ).toBe(true);
  } finally {
    await manager.closeTerminals();
    await server.close();
  }
  expect(server.deleteCount()).toBeGreaterThanOrEqual(1);
});

test("accepts a protocol v8 AP Worker and sends setTitle over the socket", async () => {
  const server = await startFakeApTerminalServer(TERMINAL_WORKER_PROTOCOL_VERSION);
  const manager = createApTerminalManager({
    url: server.url,
    workerId: "ctr-000000000008",
    target: server.target,
    signal: server.authority.signal,
  });
  try {
    const session = await manager.createTerminal({
      cwd: "/workspace/repo",
      workspaceId: "ws-v8",
    });
    await expect(manager.setTerminalTitle(session.id, "build-shell")).resolves.toBe(true);
    expect(session.getTitle()).toBe("build-shell");
    expect(
      server.receivedRequests.some(
        (req) =>
          req.type === "setTitle" && req.terminalId === session.id && req.title === "build-shell",
      ),
    ).toBe(true);
  } finally {
    await manager.closeTerminals();
    await server.close();
  }
});

test.each([6, 9])(
  "rejects an AP Worker reporting unsupported protocol version %i with TerminalWorkerIncompatibleError",
  async (version) => {
    const server = await startFakeApTerminalServer(version);
    const manager = createApTerminalManager({
      url: server.url,
      workerId: `ctr-00000000000${version}`,
      target: server.target,
      signal: server.authority.signal,
    });
    try {
      await expect(
        manager.createTerminal({
          cwd: "/workspace/repo",
          workspaceId: `ws-v${version}`,
        }),
      ).rejects.toThrow(TerminalWorkerIncompatibleError);
      expect(server.receivedRequests).toEqual([]);
    } finally {
      await manager.closeTerminals();
      await server.close();
    }
  },
);
