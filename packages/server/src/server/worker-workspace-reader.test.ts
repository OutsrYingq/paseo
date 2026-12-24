import { once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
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
  probeWorkerWorkspaceGitCapabilities,
  probeWorkerWorkspaceWorktrees,
  requestWorkerWorkspaceGit,
  WorkerWorkspaceGitUnavailableError,
  WorkerWorkspaceReadError,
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

test("requestWorkerWorkspaceGit classifies 200 malformed JSON as status 500 instead of 503", async () => {
  const dir = join(home, "worker");
  await fixture.workerCertificate(dir, "pod-one");
  const [ca, cert, key] = await Promise.all(
    ["ca.pem", "server.pem", "server.key"].map((file) => readFile(join(dir, file))),
  );
  const server = createServer(
    { ca, cert, key, requestCert: true, rejectUnauthorized: true },
    (req, res) => {
      req.resume();
      res.writeHead(200, { "content-type": "application/json" });
      res.end("{not-valid-json");
    },
  );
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
  try {
    await expect(
      requestWorkerWorkspaceGit(
        target,
        { operation: "status", cwd: "/workspace", project: "demo" },
        new AbortController().signal,
      ),
    ).rejects.toMatchObject({
      status: 500,
      message: "Invalid Worker Git response",
    });
  } finally {
    authority.abort();
    const closed = once(server, "close");
    server.close();
    server.closeAllConnections();
    await closed;
  }
});

async function withMockWorkerBridge(
  handler: Parameters<typeof createServer>[1],
  run: (target: ReturnType<typeof bindWorkerBridgeTarget>) => Promise<void>,
): Promise<void> {
  const dir = join(home, `worker-${Math.random().toString(16).slice(2)}`);
  await fixture.workerCertificate(dir, "pod-one");
  const [ca, cert, key] = await Promise.all(
    ["ca.pem", "server.pem", "server.key"].map((file) => readFile(join(dir, file))),
  );
  const server = createServer(
    { ca, cert, key, requestCert: true, rejectUnauthorized: true },
    handler,
  );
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
  try {
    await run(target);
  } finally {
    authority.abort();
    const closed = once(server, "close");
    server.close();
    server.closeAllConnections();
    await closed;
  }
}

test("probeWorkerWorkspaceGitCapabilities parses full and legacy 204 capability headers", async () => {
  let mode: "full" | "legacy" | "unavailable" = "full";
  await withMockWorkerBridge(
    (req, res) => {
      req.resume();
      if (mode === "full") {
        res.writeHead(204, {
          "x-ap-workspace-worktrees": "1",
          "x-ap-workspace-git-diff": "1",
          "x-ap-workspace-git-switch-branch": "1",
          "x-ap-workspace-git-clone": "1",
        });
        res.end();
        return;
      }
      if (mode === "legacy") {
        res.writeHead(204, { "x-ap-workspace-worktrees": "1" });
        res.end();
        return;
      }
      res.writeHead(503);
      res.end();
    },
    async (target) => {
      const signal = new AbortController().signal;
      await expect(probeWorkerWorkspaceGitCapabilities(target, signal)).resolves.toEqual({
        worktrees: true,
        diff: true,
        switchBranch: true,
        clone: true,
      });

      mode = "legacy";
      await expect(probeWorkerWorkspaceGitCapabilities(target, signal)).resolves.toEqual({
        worktrees: true,
        diff: false,
        switchBranch: false,
        clone: false,
      });
      await expect(probeWorkerWorkspaceWorktrees(target, signal)).resolves.toBe(true);

      mode = "unavailable";
      await expect(probeWorkerWorkspaceGitCapabilities(target, signal)).rejects.toBeInstanceOf(
        WorkerWorkspaceReadError,
      );
    },
  );
});

test("clone sends only Pod UID, parent and canonical URL and preserves HTTP failures", async () => {
  let status = 200;
  let code = "";
  let requestBody: unknown;
  await withMockWorkerBridge(
    async (req, res) => {
      const chunks: Buffer[] = [];
      for await (const chunk of req) chunks.push(chunk);
      requestBody = JSON.parse(Buffer.concat(chunks).toString());
      res.writeHead(status, { "x-ap-workspace-git-error": code });
      res.end(JSON.stringify({ isGit: true, repoRoot: "/workspace/team/repo" }));
    },
    async (target) => {
      const clone = () =>
        requestWorkerWorkspaceGit(
          target,
          {
            operation: "clone",
            cwd: "/workspace/team",
            url: "https://github.com/example/repo.git",
          },
          new AbortController().signal,
        );
      await expect(clone()).resolves.toMatchObject({ repoRoot: "/workspace/team/repo" });
      expect(requestBody).toEqual({
        podUid: "pod-one",
        operation: "clone",
        cwd: "/workspace/team",
        url: "https://github.com/example/repo.git",
      });
      status = 422;
      for (code of ["destination_exists", "clone_failed"]) {
        await expect(clone()).rejects.toMatchObject({ gitErrorCode: code });
      }
      for (status of [400, 404, 504]) {
        await expect(clone()).rejects.toMatchObject({ status });
      }
      status = 404;
      await expect(
        requestWorkerWorkspaceGit(
          target,
          { operation: "snapshot", cwd: "/workspace/team/repo", project: "/workspace/team/repo" },
          new AbortController().signal,
        ),
      ).rejects.toBeInstanceOf(WorkerWorkspaceGitUnavailableError);
    },
  );
});

test("requestWorkerWorkspaceGit propagates 422 git error code and enforces 2 MiB diff vs 1 MiB non-diff cap", async () => {
  let responseMode: "dirty" | "branch_not_found" | "size_1_5m" | "size_2_1m" = "dirty";
  await withMockWorkerBridge(
    (req, res) => {
      req.resume();
      if (responseMode === "dirty") {
        res.writeHead(422, { "x-ap-workspace-git-error": "dirty_working_tree" });
        res.end();
        return;
      }
      if (responseMode === "branch_not_found") {
        res.writeHead(422, { "x-ap-workspace-git-error": "branch_not_found" });
        res.end();
        return;
      }
      const payload = JSON.stringify({
        ok: true,
        data: "x".repeat(responseMode === "size_1_5m" ? 1_500_000 : 2_200_000),
      });
      res.writeHead(200, { "content-type": "application/json" });
      res.end(payload);
    },
    async (target) => {
      const signal = new AbortController().signal;
      await expect(
        requestWorkerWorkspaceGit(
          target,
          { operation: "switch-branch", cwd: "/workspace/repo", project: "/workspace/repo" },
          signal,
        ),
      ).rejects.toMatchObject({
        status: 400,
        gitErrorCode: "dirty_working_tree",
      });

      responseMode = "branch_not_found";
      await expect(
        requestWorkerWorkspaceGit(
          target,
          { operation: "switch-branch", cwd: "/workspace/repo", project: "/workspace/repo" },
          signal,
        ),
      ).rejects.toMatchObject({
        status: 400,
        gitErrorCode: "branch_not_found",
      });

      responseMode = "size_1_5m";
      for (const operation of ["diff-meta", "diff-patch"] as const) {
        await expect(
          requestWorkerWorkspaceGit(
            target,
            { operation, cwd: "/workspace/repo", project: "/workspace/repo" },
            signal,
          ),
        ).resolves.toMatchObject({ ok: true });
      }
      await expect(
        requestWorkerWorkspaceGit(
          target,
          { operation: "snapshot", cwd: "/workspace/repo", project: "/workspace/repo" },
          signal,
        ),
      ).rejects.toMatchObject({ status: 413 });

      responseMode = "size_2_1m";
      await expect(
        requestWorkerWorkspaceGit(
          target,
          { operation: "diff-patch", cwd: "/workspace/repo", project: "/workspace/repo" },
          signal,
        ),
      ).rejects.toMatchObject({ status: 413 });
    },
  );
});
