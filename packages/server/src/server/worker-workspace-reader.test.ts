import { once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import type { IncomingMessage, ServerResponse } from "node:http";
import { createServer } from "node:https";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, expect, test } from "vitest";
import {
  createPaseoAdmissionFixture,
  type PaseoAdmissionFixture,
} from "./test-utils/paseo-admission-fixture.js";
import { bindWorkerBridgeTarget } from "./worker-bridge-tls.js";
import {
  createWorkerWorkspaceDirectory,
  probeWorkerWorkspaceWorktrees,
  requestWorkerWorkspaceGit,
} from "./worker-workspace-reader.js";

let home: string;
let fixture: PaseoAdmissionFixture;

beforeEach(async () => {
  home = await mkdtemp(join(tmpdir(), "paseo-workspace-reader-"));
  fixture = await createPaseoAdmissionFixture(home);
});

afterEach(async () => {
  await fixture?.close();
  if (home) await rm(home, { recursive: true, force: true });
});

async function startWorkerWorkspaceServer(
  handler: (req: IncomingMessage, res: ServerResponse) => void,
) {
  const dir = join(home, `worker-${Math.random().toString(16).slice(2, 10)}`);
  await fixture.workerCertificate(dir, "pod-one");
  const [ca, cert, key] = await Promise.all(
    ["ca.pem", "server.pem", "server.key"].map((file) => readFile(join(dir, file))),
  );
  const server = createServer(
    { ca, cert, key, requestCert: true, rejectUnauthorized: true },
    handler,
  );
  let handshakes = 0;
  server.on("secureConnection", () => handshakes++);
  const listening = once(server, "listening");
  server.listen(0, "127.0.0.1");
  await listening;
  const files = fixture.config.bridgeDirectory;
  const authority = new AbortController();
  const target = bindWorkerBridgeTarget(
    {
      url: `wss://127.0.0.1:${(server.address() as AddressInfo).port}/v1/process`,
      podUid: "pod-one",
      tlsServerName: "pod-one.test",
      workerCaFile: join(files, "worker-ca.pem"),
      clientCertFile: join(files, "client.pem"),
      clientKeyFile: join(files, "client.key"),
    },
    authority.signal,
  );
  return {
    target,
    get handshakes() {
      return handshakes;
    },
    async close() {
      authority.abort();
      const closed = once(server, "close");
      server.close();
      server.closeAllConnections();
      await closed;
    },
  };
}

test("requestWorkerWorkspaceGit classifies 200 malformed JSON as status 500 instead of 503", async () => {
  const ctx = await startWorkerWorkspaceServer((req, res) => {
    req.resume();
    res.writeHead(200, { "content-type": "application/json" });
    res.end("{not-valid-json");
  });
  try {
    await expect(
      requestWorkerWorkspaceGit(
        ctx.target,
        { operation: "status", cwd: "/workspace", project: "demo" },
        new AbortController().signal,
      ),
    ).rejects.toMatchObject({
      status: 500,
      message: "Invalid Worker Git response",
    });
  } finally {
    await ctx.close();
  }
});

test("workspace directory and worktree probe drain responses to preserve keep-alive socket reuse", async () => {
  let directoryStep = 0;
  const ctx = await startWorkerWorkspaceServer((req, res) => {
    req.resume();
    if (req.url === "/v1/workspace/git") {
      res.writeHead(204, { "x-ap-workspace-worktrees": "1" });
      res.end();
      return;
    }
    directoryStep++;
    if (directoryStep === 1) {
      res.writeHead(201, { "content-length": "0" });
      res.end();
      return;
    }
    if (directoryStep === 2) {
      res.writeHead(404, { "content-length": "0" });
      res.end();
      return;
    }
    res.writeHead(409, {
      "content-length": "0",
      "x-ap-directory-error": "already_exists",
    });
    res.end();
  });
  try {
    const signal = new AbortController().signal;
    expect(await probeWorkerWorkspaceWorktrees(ctx.target, signal)).toBe(true);
    expect(await createWorkerWorkspaceDirectory(ctx.target, "/workspace", "a", signal)).toBe(
      "created",
    );
    expect(await createWorkerWorkspaceDirectory(ctx.target, "/workspace", "b", signal)).toBe(
      "parent_missing",
    );
    expect(await createWorkerWorkspaceDirectory(ctx.target, "/workspace", "c", signal)).toBe(
      "already_exists",
    );
    expect(ctx.handshakes).toBe(1);
  } finally {
    await ctx.close();
  }
});
