import { once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer } from "node:https";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import pino from "pino";
import { afterEach, beforeEach, expect, test } from "vitest";
import { LogicalHost } from "./logical-hosts.js";
import { WorkerAuthority, workerAdmission } from "./paseo-admission.js";
import {
  createPaseoAdmissionFixture,
  type PaseoAdmissionFixture,
} from "./test-utils/paseo-admission-fixture.js";
import { WorkerWorkspaceGitUnavailableError } from "./worker-workspace-reader.js";

let home: string;
let fixture: PaseoAdmissionFixture;

beforeEach(async () => {
  home = await mkdtemp(join(tmpdir(), "paseo-worker-git-"));
  fixture = await createPaseoAdmissionFixture(home);
});

afterEach(async () => {
  await fixture?.close();
  if (home) await rm(home, { recursive: true, force: true });
});

async function createHostWithMockBridge(handler: Parameters<typeof createServer>[1]): Promise<{
  host: LogicalHost;
  authority: WorkerAuthority;
  close: () => Promise<void>;
}> {
  const dir = join(home, `worker-${Math.random().toString(16).slice(2)}`);
  await fixture.workerCertificate(dir, "pod-git");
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
  const host = new LogicalHost(
    { scope: "ctr-000000000011", serverId: "srv_000000000011", hostname: "worker.test" },
    home,
    pino({ level: "silent" }),
    {
      target: {
        url: `wss://127.0.0.1:${(server.address() as AddressInfo).port}/v1/process`,
        podUid: "pod-git",
        tlsServerName: "pod-git.test",
        workerCaFile: join(files, "worker-ca.pem"),
        clientCertFile: join(files, "client.pem"),
        clientKeyFile: join(files, "client.key"),
      },
      providers: ["codex"],
    },
  );
  const authority = new WorkerAuthority(host, ["daemon.read", "workspace.read", "workspace.write"]);
  return {
    host,
    authority,
    close: async () => {
      await host.close();
      const closed = once(server, "close");
      server.close();
      server.closeAllConnections();
      await closed;
    },
  };
}

test("WorkerWorkspaceGit probes capabilities once on legacy 204 or deterministic 404/400 and retries after transient 503", async () => {
  let probeCalls = 0;
  let bridgeMode: "fail" | "legacy" = "fail";
  const { host, authority, close } = await createHostWithMockBridge((req, res) => {
    probeCalls++;
    req.resume();
    if (bridgeMode === "fail") {
      res.writeHead(503);
      res.end();
      return;
    }
    res.writeHead(204, { "x-ap-workspace-worktrees": "1" });
    res.end();
  });
  try {
    const git = host.workspaceGit!;
    await workerAdmission.run(authority, () => git.probeCapabilities());
    expect(probeCalls).toBe(1);
    expect(git.existingWorktreesAvailable).toBe(false);
    expect(git.diffAvailable).toBe(false);
    expect(git.switchBranchAvailable).toBe(false);
    expect(git.cloneAvailable).toBe(false);

    // After transient failure, next hello retries probing.
    bridgeMode = "legacy";
    await workerAdmission.run(authority, () => git.probeCapabilities());
    expect(probeCalls).toBe(2);
    expect(git.existingWorktreesAvailable).toBe(true);
    expect(git.diffAvailable).toBe(false);
    expect(git.switchBranchAvailable).toBe(false);

    expect(git.cloneAvailable).toBe(false);
    await expect(
      workerAdmission.run(authority, () =>
        git.cloneGithubProject({ repo: "example/repo", targetDirectory: "~" }),
      ),
    ).rejects.toThrow("Update the Worker image to clone GitHub repositories");

    // Sticky once a valid 204 response is received: must NOT re-probe on every hello.
    await workerAdmission.run(authority, () => git.probeCapabilities());
    expect(probeCalls).toBe(2);

    await expect(
      workerAdmission.run(authority, () =>
        git.diffMeta("/workspace/repo", { mode: "uncommitted" }),
      ),
    ).rejects.toThrow("Update the Worker image to view diffs");
    await expect(
      workerAdmission.run(authority, () =>
        git.diffPatch("/workspace/repo", { mode: "uncommitted", paths: ["a.ts"] }),
      ),
    ).rejects.toThrow("Update the Worker image to view diffs");
    await expect(
      workerAdmission.run(authority, () => git.switchBranch("/workspace/repo", "main")),
    ).rejects.toThrow("Update the Worker image to switch branches");
  } finally {
    await close();
  }

  // Deterministic 404 or 400 latches capabilitiesProbed=true with all flags false (no re-probe).
  for (const status of [404, 400] as const) {
    let calls = 0;
    const deterministicHost = await createHostWithMockBridge((req, res) => {
      calls++;
      req.resume();
      res.writeHead(status);
      res.end();
    });
    try {
      const git = deterministicHost.host.workspaceGit!;
      await workerAdmission.run(deterministicHost.authority, () => git.probeCapabilities());
      await workerAdmission.run(deterministicHost.authority, () => git.probeCapabilities());
      expect(calls).toBe(1);
      expect(git.existingWorktreesAvailable).toBe(false);
      expect(git.diffAvailable).toBe(false);
      expect(git.switchBranchAvailable).toBe(false);
    } finally {
      await deterministicHost.close();
    }
  }
});

test("WorkerWorkspaceGit.switchBranch validates refs before bridge call and updates Paseo-owned worktree branch", async () => {
  const requests: Array<Record<string, unknown>> = [];
  const { host, authority, close } = await createHostWithMockBridge((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer) => chunks.push(chunk));
    req.on("end", () => {
      const parsed = JSON.parse(Buffer.concat(chunks).toString("utf8")) as Record<string, unknown>;
      requests.push(parsed);
      if (parsed.operation === "worktrees-capability") {
        res.writeHead(204, {
          "x-ap-workspace-worktrees": "1",
          "x-ap-workspace-git-diff": "1",
          "x-ap-workspace-git-switch-branch": "1",
        });
        res.end();
        return;
      }
      res.writeHead(200, { "content-type": "application/json" });
      res.end(
        JSON.stringify({
          isGit: true,
          repoRoot: "/workspace/repo",
          worktreeRoot: "/workspace/.paseo-worktrees/ws-1/feat",
          cwd: "/workspace/.paseo-worktrees/ws-1/feat",
          branch: String(parsed.branch),
          head: "abcdef1234567890",
          source: "remote",
        }),
      );
    });
  });
  try {
    const now = new Date().toISOString();
    await host.projects.upsert({
      projectId: "proj-1",
      rootPath: "/workspace/repo",
      kind: "git",
      displayName: "repo",
      projectKey: null,
      customName: null,
      customIconRevision: null,
      createdAt: now,
      updatedAt: now,
      archivedAt: null,
    });
    await host.workspaces.upsert({
      workspaceId: "ws-1",
      projectId: "proj-1",
      cwd: "/workspace/.paseo-worktrees/ws-1/feat",
      kind: "worktree",
      displayName: "feat",
      title: "feat",
      branch: "old-branch",
      worktreeRoot: "/workspace/.paseo-worktrees/ws-1/feat",
      baseBranch: "main",
      isPaseoOwnedWorktree: true,
      isPaseoOwnedDirectory: false,
      mainRepoRoot: "/workspace/repo",
      createdAt: now,
      updatedAt: now,
      archivedAt: null,
      autoArchivedChangeRequestUrl: null,
      pinnedAt: null,
      metadata: {},
      background: false,
    });

    const git = host.workspaceGit!;
    await workerAdmission.run(authority, () => git.probeCapabilities());
    expect(git.diffAvailable).toBe(true);
    expect(git.switchBranchAvailable).toBe(true);

    // Invalid ref must fail BEFORE calling bridge.
    await expect(
      workerAdmission.run(authority, () =>
        git.switchBranch("/workspace/.paseo-worktrees/ws-1/feat", "--bad-ref"),
      ),
    ).rejects.toThrow("Invalid branch");
    await expect(
      workerAdmission.run(authority, () =>
        git.switchBranch("/workspace/.paseo-worktrees/ws-1/feat", "feat..bad"),
      ),
    ).rejects.toThrow("Invalid branch");
    expect(requests.filter((r) => r.operation === "switch-branch")).toHaveLength(0);

    // Valid switch updates persisted workspace branch.
    const switched = await workerAdmission.run(authority, () =>
      git.switchBranch("/workspace/.paseo-worktrees/ws-1/feat", "feat/next"),
    );
    expect(switched).toMatchObject({
      branch: "feat/next",
      source: "remote",
      head: "abcdef1234567890",
    });
    expect(requests.find((r) => r.operation === "switch-branch")).toMatchObject({
      operation: "switch-branch",
      project: "/workspace/repo",
      cwd: "/workspace/.paseo-worktrees/ws-1/feat",
      workspaceId: "ws-1",
      branch: "feat/next",
    });
    const updated = await host.workspaces.get("ws-1");
    expect(updated?.branch).toBe("feat/next");

    // Attached external worktree (isPaseoOwnedWorktree: false, kind: "worktree") also syncs stored branch.
    await host.workspaces.upsert({
      workspaceId: "ws-ext",
      projectId: "proj-1",
      cwd: "/workspace/repo-ext-wt",
      kind: "worktree",
      displayName: "ext-wt",
      title: "ext-wt",
      branch: "old-ext",
      worktreeRoot: "/workspace/repo-ext-wt",
      baseBranch: "main",
      isPaseoOwnedWorktree: false,
      isPaseoOwnedDirectory: false,
      mainRepoRoot: "/workspace/repo",
      createdAt: now,
      updatedAt: now,
      archivedAt: null,
      autoArchivedChangeRequestUrl: null,
      pinnedAt: null,
      metadata: {},
      background: false,
    });
    await workerAdmission.run(authority, () =>
      git.switchBranch("/workspace/repo-ext-wt", "feat/ext-switched"),
    );
    expect((await host.workspaces.get("ws-ext"))?.branch).toBe("feat/ext-switched");

    // Unavailable error is instanceof WorkerWorkspaceGitUnavailableError.
    git.switchBranchAvailable = false;
    await expect(
      workerAdmission.run(authority, () =>
        git.switchBranch("/workspace/.paseo-worktrees/ws-1/feat", "main"),
      ),
    ).rejects.toBeInstanceOf(WorkerWorkspaceGitUnavailableError);
  } finally {
    await close();
  }
});
