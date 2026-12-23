import pino from "pino";
import { expect, test, vi } from "vitest";
import {
  decodeDiffFrame,
  DiffOpcode,
  type DiffBegin,
  type DiffBodies,
  type DiffEnd,
  type DiffFrame,
} from "@getpaseo/protocol/binary-frames/index";
import type { SessionOutboundMessage } from "@getpaseo/protocol/messages";
import type { ForgeService } from "../../services/forge-service.js";
import type { LogicalHost } from "../logical-hosts.js";
import { WorkerAuthority, workerAdmission } from "../paseo-admission.js";
import { CheckoutSession } from "../session/checkout/checkout-session.js";
import type { GitMetadataGenerator } from "../session/checkout/git-metadata-generator.js";
import { SessionDelivery } from "../session/owned-subscriptions/index.js";
import { createStub } from "../test-utils/class-mocks.js";
import {
  WorkerWorkspaceGitUnavailableError,
  WorkerWorkspaceReadError,
} from "../worker-workspace-reader.js";
import type { WorkspaceGitRuntimeSnapshot, WorkspaceGitService } from "../workspace-git-service.js";
import { DiffSession } from "./session.js";
import { WorkerDiffSubscriptions, type WorkerDiffGitAdapter } from "./worker-subscriptions.js";

const PATCH_A_V1 = [
  "diff --git a/src/a.ts b/src/a.ts",
  "--- a/src/a.ts",
  "+++ b/src/a.ts",
  "@@ -1,2 +1,2 @@",
  "-export const value = 1;",
  "+export const value = 2;",
  " export const stable = true;",
  "",
].join("\n");

const PATCH_A_V2 = PATCH_A_V1.replace("value = 2", "value = 3");

const PATCH_TYPECHANGE = [
  "diff --git a/link.txt b/link.txt",
  "deleted file mode 120000",
  "--- a/link.txt",
  "+++ /dev/null",
  "@@ -1 +0,0 @@",
  "-target.txt",
  "diff --git a/link.txt b/link.txt",
  "new file mode 100644",
  "--- /dev/null",
  "+++ b/link.txt",
  "@@ -0,0 +1 @@",
  "+regular content",
  "",
].join("\n");

const PATCH_B = [
  "diff --git a/src/b.ts b/src/b.ts",
  "--- a/src/b.ts",
  "+++ b/src/b.ts",
  "@@ -1 +1 @@",
  "-old",
  "+new",
  "",
].join("\n");

function createFakeHost() {
  const controller = new AbortController();
  const host = {
    signal: controller.signal,
    track: <T>(promise: Promise<T>) => promise,
  } as unknown as LogicalHost;
  return { host, abort: (reason?: string) => controller.abort(reason) };
}

function sampleSnapshot(branch: string): WorkspaceGitRuntimeSnapshot {
  return {
    cwd: "/workspace/repo",
    git: {
      isGit: true,
      repoRoot: "/workspace/repo",
      mainRepoRoot: null,
      worktreeRelativeCwd: "",
      currentBranch: branch,
      headSha: "1111111111111111111111111111111111111111",
      isPaseoOwnedWorktree: false,
      isDirty: false,
      baseRef: "main",
      baseRefExact: "refs/heads/main",
      comparisonBaseRef: "refs/heads/main",
      defaultBaseRef: null,
      baseRefBranch: null,
      aheadBehind: { ahead: 1, behind: 0 },
      upstreamRef: null,
      aheadOfOrigin: null,
      behindOfOrigin: null,
      upstreamState: "none",
      hasRemote: false,
      remoteUrl: null,
      pullRemote: null,
      pushRemote: null,
      firstPushRemote: null,
      diffStat: null,
    },
    forge: { featuresEnabled: false, authState: "no_remote", pullRequest: null, error: null },
  };
}

test("WorkerDiffSubscriptions streams diff-meta + diff-patch + 413 bisection + typechange + untracked files via workspace file reader", async () => {
  const { host } = createFakeHost();
  const caller = new WorkerAuthority(host, ["daemon.read", "workspace.read"]);
  const patchCalls: string[][] = [];
  const adapter: WorkerDiffGitAdapter = {
    diffAvailable: true,
    diffMeta: vi.fn(async (cwd) => {
      const store = workerAdmission.getStore();
      expect(store?.host).toBe(host);
      expect(store?.hasPermission("workspace.read")).toBe(true);
      expect(store?.hasPermission("workspace.write")).toBe(false);
      return {
        isGit: true as const,
        repoRoot: "/workspace/repo",
        worktreeRoot: "/workspace/repo",
        cwd,
        diffMeta: {
          baseSha: "base1",
          headSha: "head2",
          mergeBaseSha: "merge3",
          raw: [
            ":100644 100644 111 222 M\0src/a.ts\0",
            ":100644 100644 111 222 M\0big.lock\0",
            ":120000 100644 111 222 T\0link.txt\0",
            ":100644 100644 111 222 M\0img.png\0",
          ].join(""),
          numstat: [
            "1\t1\tsrc/a.ts\0",
            "5000\t0\tbig.lock\0",
            "1\t1\tlink.txt\0",
            "-\t-\timg.png\0",
          ].join(""),
          untracked: ["new.ts", "huge.log", "symlink.lnk", "bin.dat"],
        },
      };
    }),
    diffPatch: vi.fn(async (cwd, options) => {
      patchCalls.push(options.paths);
      if (options.paths.includes("big.lock")) {
        throw new WorkerWorkspaceReadError(413);
      }
      let patch = "";
      if (options.paths.includes("src/a.ts")) patch += PATCH_A_V1;
      if (options.paths.includes("link.txt")) patch += PATCH_TYPECHANGE;
      return {
        isGit: true as const,
        repoRoot: "/workspace/repo",
        worktreeRoot: "/workspace/repo",
        cwd,
        patch,
      };
    }),
    readUntrackedFile: vi.fn(async (_root, path) => {
      if (path === "new.ts") return Buffer.from("export const fresh = 1;\n");
      if (path === "huge.log") return "too_large" as const;
      if (path === "symlink.lnk") return null;
      if (path === "bin.dat") return Uint8Array.from([0x89, 0x50, 0x00, 0x47]);
      return null;
    }),
  };

  const workerDiffs = new WorkerDiffSubscriptions(host, adapter, pino({ level: "silent" }), {
    debounceMs: 20,
  });
  const frames: DiffFrame[] = [];
  const replies: SessionOutboundMessage[] = [];
  const source = {};
  const delivery = new SessionDelivery(
    () => {},
    async (_s, bytes) => {
      frames.push(decodeDiffFrame(bytes));
    },
  );
  delivery.attach(source, true);
  const diffSession = new DiffSession(workerDiffs, pino({ level: "silent" }), {
    retainWorkspaceDemand: () => () => {},
  });

  try {
    const req = {
      type: "diff.subscribe.request" as const,
      requestId: "req-1",
      cwd: "/workspace/repo",
      base: { kind: "rev" as const, rev: "main" },
      head: { kind: "worktree" as const },
      mergeBase: true,
    };
    await workerAdmission.run(caller, () =>
      delivery.request(source, req, () =>
        diffSession.subscribe(req, delivery, (reply) => replies.push(reply)),
      ),
    );
    await vi.waitFor(() => expect(frames.some((f) => f.opcode === DiffOpcode.End)).toBe(true));

    expect(replies[0]).toMatchObject({
      type: "diff.subscribe.response",
      payload: { requestId: "req-1", error: null },
    });
    // Combined batch hit 413 due to big.lock -> bisected so normal files still loaded and only big.lock omitted!
    expect(patchCalls.length).toBeGreaterThan(1);

    const begin = frames.find((f): f is DiffBegin => f.opcode === DiffOpcode.Begin)!;
    const bodies = frames
      .filter((f): f is DiffBodies => f.opcode === DiffOpcode.Bodies)
      .flatMap((f) => f.files);
    const end = frames.find((f): f is DiffEnd => f.opcode === DiffOpcode.End)!;

    expect(begin.baseRevision).toBe(0);
    // symlink.lnk skipped (null), big.lock & huge.log omitted, img.png & bin.dat binary.
    expect(begin.entries.map((e) => [e.path, e.content, e.body])).toEqual([
      ["big.lock", "text", false],
      ["bin.dat", "binary", false],
      ["huge.log", "text", false],
      ["img.png", "binary", false],
      ["link.txt", "text", true],
      ["new.ts", "text", true],
      ["src/a.ts", "text", true],
    ]);
    // Typechange accumulated both deletion & addition hunks.
    expect(bodies.find((b) => b.path === "link.txt")?.hunks).toHaveLength(2);
    // Untracked text file constructed single hunk directly + syntax-highlighted runs (zero Central fs.open).
    const newTsLine = bodies
      .find((b) => b.path === "new.ts")
      ?.hunks[0]?.lines.find((l) => l.type === "add");
    expect(newTsLine?.content).toBe("export const fresh = 1;");
    expect(newTsLine?.runs?.length).toBeGreaterThan(0);
    expect(end).toMatchObject({
      diffTooLarge: true,
      omitted: ["big.lock", "huge.log"],
      error: null,
    });

    // Unsupported compare endpoints reject with INVALID_COMPARE.
    for (const bad of [
      { base: { kind: "index" as const }, head: { kind: "worktree" as const } },
      {
        base: { kind: "rev" as const, rev: "main" },
        head: { kind: "rev" as const, rev: "other" },
        mergeBase: true,
      },
    ]) {
      replies.length = 0;
      const msg = {
        type: "diff.subscribe.request" as const,
        requestId: "bad",
        cwd: "/workspace/repo",
        ...bad,
      };
      await workerAdmission.run(caller, () =>
        delivery.request(source, msg, () =>
          diffSession.subscribe(msg, delivery, (reply) => replies.push(reply)),
        ),
      );
      expect(replies[0]).toMatchObject({ payload: { error: { code: "INVALID_COMPARE" } } });
    }
  } finally {
    await delivery.close();
    await workerDiffs.close();
  }
});

test("WorkerDiffSubscriptions debounces invalidations, skips unchanged diffs, handles host abort mid-start, and awaits in-flight refresh in close()", async () => {
  // 1. Debounce + unchanged skip + full baseRevision=0 update on change.
  {
    const { host } = createFakeHost();
    const caller = new WorkerAuthority(host, ["daemon.read", "workspace.read"]);
    let patch = PATCH_A_V1;
    const adapter: WorkerDiffGitAdapter = {
      diffAvailable: true,
      diffMeta: vi.fn(async (cwd) => ({
        isGit: true as const,
        repoRoot: "/workspace/repo",
        worktreeRoot: "/workspace/repo",
        cwd,
        diffMeta: {
          baseSha: "b",
          headSha: "h",
          mergeBaseSha: "",
          raw: ":100644 100644 1 2 M\0src/a.ts\0:100644 100644 1 2 M\0src/b.ts\0",
          numstat: "1\t1\tsrc/a.ts\x001\t1\tsrc/b.ts\0",
          untracked: [],
        },
      })),
      diffPatch: vi.fn(async (cwd) => ({
        isGit: true as const,
        repoRoot: "/workspace/repo",
        worktreeRoot: "/workspace/repo",
        cwd,
        patch: patch + PATCH_B,
      })),
      readUntrackedFile: vi.fn(async () => null),
    };
    const workerDiffs = new WorkerDiffSubscriptions(host, adapter, pino({ level: "silent" }), {
      debounceMs: 25,
    });
    const frames: DiffFrame[] = [];
    try {
      const sub = await workerAdmission.run(caller, () =>
        workerDiffs.subscribe(
          {
            cwd: "/workspace/repo",
            base: { kind: "rev", rev: "HEAD" },
            head: { kind: "worktree" },
            highlight: false,
          },
          async (frame) => {
            frames.push(frame);
          },
        ),
      );
      await sub.start();
      frames.length = 0;

      // Rapid burst -> 1 refresh, unchanged -> 0 emitted frames.
      workerDiffs.invalidateForCwd("/workspace/repo");
      workerDiffs.invalidateForCwd("/workspace/repo/src");
      await vi.waitFor(() => expect(adapter.diffMeta).toHaveBeenCalledTimes(2));
      await new Promise((r) => setTimeout(r, 40));
      expect(frames).toHaveLength(0);

      // Changed -> emits full baseRevision: 0 snapshot at revision 2.
      patch = PATCH_A_V2;
      workerDiffs.invalidateForCwd("/workspace/repo");
      await vi.waitFor(() => expect(frames.some((f) => f.opcode === DiffOpcode.End)).toBe(true));
      const begin = frames.find((f): f is DiffBegin => f.opcode === DiffOpcode.Begin)!;
      expect(begin.revision).toBe(2);
      expect(begin.baseRevision).toBe(0);
      await sub.release();
    } finally {
      await workerDiffs.close();
    }
  }

  // 2. subscribeCheckoutDiff resolves on host abort mid-start, and close() awaits in-flight refresh.
  {
    const { host, abort } = createFakeHost();
    const caller = new WorkerAuthority(host, ["daemon.read", "workspace.read"]);
    const started = Promise.withResolvers<void>();
    const releaseBridge = Promise.withResolvers<void>();
    let finished = false;
    const adapter: WorkerDiffGitAdapter = {
      diffAvailable: true,
      diffMeta: vi.fn(async (cwd) => {
        started.resolve();
        await releaseBridge.promise;
        finished = true;
        return {
          isGit: true as const,
          repoRoot: "/workspace/repo",
          worktreeRoot: "/workspace/repo",
          cwd,
          diffMeta: {
            baseSha: "",
            headSha: "",
            mergeBaseSha: "",
            raw: "",
            numstat: "",
            untracked: [],
          },
        };
      }),
      diffPatch: vi.fn(),
      readUntrackedFile: vi.fn(),
    };
    const workerDiffs = new WorkerDiffSubscriptions(host, adapter, pino({ level: "silent" }));
    const subPromise = workerAdmission.run(caller, () =>
      workerDiffs.subscribeCheckoutDiff(
        { cwd: "/workspace/repo", compare: { mode: "uncommitted" } },
        () => {},
      ),
    );
    await started.promise;
    abort("retired");

    let closed = false;
    const closePromise = workerDiffs.close().then(() => {
      closed = true;
    });
    await new Promise((r) => setTimeout(r, 20));
    expect(closed).toBe(false);
    expect(finished).toBe(false);

    releaseBridge.resolve();
    const sub = await subPromise;
    await closePromise;
    expect(finished).toBe(true);
    expect(closed).toBe(true);
    expect(sub.initial.error?.message).toBe("Diff subscription cancelled");
    sub.unsubscribe();
  }
});

test("CheckoutSession handles Worker legacy diff, refresh, switch-branch errors (no 'uncommitted'), and legacy Worker rejection", async () => {
  const { host } = createFakeHost();
  const caller = new WorkerAuthority(host, ["daemon.read", "workspace.read", "workspace.write"]);
  const emitted: SessionOutboundMessage[] = [];
  const emitWorkspaceUpdateForCwd = vi.fn(async () => {});
  const localGitMutation = {
    checkoutExistingBranch: vi.fn(() => {
      throw new Error("Local git must never be called on Worker host");
    }),
    notifyGitMutation: vi.fn(),
  };
  let patch = PATCH_A_V1;
  const workerGit = {
    diffAvailable: true,
    switchBranchAvailable: true,
    diffMeta: vi.fn(async (cwd: string) => ({
      isGit: true as const,
      repoRoot: "/workspace/repo",
      worktreeRoot: "/workspace/repo",
      cwd,
      diffMeta: {
        baseSha: "b",
        headSha: "h",
        mergeBaseSha: "",
        raw: ":100644 100644 1 2 M\0src/a.ts\0",
        numstat: "1\t1\tsrc/a.ts\0",
        untracked: [],
      },
    })),
    diffPatch: vi.fn(async (cwd: string) => ({
      isGit: true as const,
      repoRoot: "/workspace/repo",
      worktreeRoot: "/workspace/repo",
      cwd,
      patch,
    })),
    readUntrackedFile: vi.fn(async () => null),
    getSnapshot: vi.fn(async () => sampleSnapshot("feat/switched")),
    getGitSnapshot: vi.fn(async () => sampleSnapshot("feat/switched")),
    validateBranchRef: vi.fn(),
    suggestBranchesForCwd: vi.fn(),
    listExistingWorktrees: vi.fn(),
    switchBranch: vi.fn(async (cwd: string, branch: string) => ({
      isGit: true as const,
      repoRoot: "/workspace/repo",
      worktreeRoot: "/workspace/repo",
      cwd,
      branch,
      head: "deadbeef",
      source: "local" as const,
    })),
  };

  const workerDiffs = new WorkerDiffSubscriptions(host, workerGit, pino({ level: "silent" }), {
    debounceMs: 20,
  });
  const invalidateSpy = vi.spyOn(workerDiffs, "invalidateForCwd");
  const checkoutSession = new CheckoutSession({
    host: {
      emit: (msg) => emitted.push(msg),
      emitWorkspaceUpdateForCwd,
      handleWorkspaceGitBranchSnapshot: vi.fn(),
      renameCurrentBranch: vi.fn(),
      isWorkspaceObserved: () => false,
      noteWorkspaceDemand: () => {},
      retainWorkspaceDemand: () => () => {},
    },
    gitMutation: localGitMutation,
    workspaceGitService: createStub<WorkspaceGitService>({}),
    workerWorkspaceGit: workerGit,
    github: createStub<ForgeService>({}),
    checkoutDiffManager: workerDiffs.asCheckoutDiffSubscriber(),
    gitMetadataGenerator: createStub<GitMetadataGenerator>({}),
    paseoHome: "/unused",
    worktreesRoot: undefined,
    logger: pino({ level: "silent" }),
  });

  const source = {};
  const delivery = new SessionDelivery((_s, msg) => emitted.push(msg));
  delivery.attach(source, true);
  try {
    // 1. checkout.diff.get + subscribe_checkout_diff + checkout.refresh triggers update.
    await workerAdmission.run(caller, () =>
      checkoutSession.handleReadDiffRequest({
        type: "checkout.diff.get.request",
        cwd: "/workspace/repo",
        compare: { mode: "uncommitted" },
        requestId: "get-1",
      }),
    );
    expect(emitted[0]).toMatchObject({
      type: "checkout.diff.get.response",
      payload: {
        requestId: "get-1",
        error: null,
        files: [{ path: "src/a.ts", additions: 1, deletions: 1 }],
      },
    });

    emitted.length = 0;
    const subReq = {
      type: "subscribe_checkout_diff_request" as const,
      cwd: "/workspace/repo",
      compare: { mode: "uncommitted" as const },
      requestId: "sub-1",
    };
    await workerAdmission.run(caller, () =>
      delivery.request(source, subReq, () =>
        checkoutSession.handleSubscribeDiffRequest(subReq, delivery),
      ),
    );
    patch = PATCH_A_V2;
    await workerAdmission.run(caller, () =>
      checkoutSession.handleRefreshRequest({
        type: "checkout.refresh.request",
        cwd: "/workspace/repo",
        requestId: "ref-1",
      }),
    );
    await vi.waitFor(() =>
      expect(
        emitted.some(
          (m) =>
            m.type === "checkout_diff_update" &&
            m.payload.files[0]?.hunks[0]?.lines.some(
              (l) => l.content === "export const value = 3;",
            ),
        ),
      ).toBe(true),
    );

    // 2. Switch branch success + status/workspace/diff refresh.
    emitted.length = 0;
    await workerAdmission.run(caller, () =>
      checkoutSession.handleCheckoutSwitchBranchRequest({
        type: "checkout_switch_branch_request",
        cwd: "/workspace/repo",
        branch: "feat/switched",
        requestId: "sw-1",
      }),
    );
    expect(emitWorkspaceUpdateForCwd).toHaveBeenCalledWith("/workspace/repo");
    expect(invalidateSpy).toHaveBeenCalledWith("/workspace/repo");
    expect(emitted.at(-1)).toEqual({
      type: "checkout_switch_branch_response",
      payload: {
        cwd: "/workspace/repo",
        success: true,
        branch: "feat/switched",
        source: "local",
        error: null,
        requestId: "sw-1",
      },
    });

    // 3. dirty_working_tree -> NOT_ALLOWED without "uncommitted"; branch_not_found -> UNKNOWN.
    emitted.length = 0;
    workerGit.switchBranch.mockRejectedValueOnce(
      new WorkerWorkspaceReadError(400, "rejected", { gitErrorCode: "dirty_working_tree" }),
    );
    await workerAdmission.run(caller, () =>
      checkoutSession.handleCheckoutSwitchBranchRequest({
        type: "checkout_switch_branch_request",
        cwd: "/workspace/repo",
        branch: "main",
        requestId: "sw-dirty",
      }),
    );
    const dirtyResp = emitted.at(-1);
    expect(dirtyResp).toMatchObject({
      payload: { success: false, error: { code: "NOT_ALLOWED" } },
    });
    if (dirtyResp?.type === "checkout_switch_branch_response") {
      expect(dirtyResp.payload.error?.message.toLowerCase()).not.toContain("uncommitted");
    }

    emitted.length = 0;
    workerGit.switchBranch.mockRejectedValueOnce(
      new WorkerWorkspaceReadError(400, "rejected", { gitErrorCode: "branch_not_found" }),
    );
    await workerAdmission.run(caller, () =>
      checkoutSession.handleCheckoutSwitchBranchRequest({
        type: "checkout_switch_branch_request",
        cwd: "/workspace/repo",
        branch: "ghost",
        requestId: "sw-missing",
      }),
    );
    expect(emitted.at(-1)).toMatchObject({
      payload: { success: false, error: { code: "UNKNOWN", message: "Branch not found: ghost" } },
    });

    // 4. Legacy Worker downgrade for both diff and switch-branch.
    workerGit.diffAvailable = false;
    workerGit.switchBranchAvailable = false;
    emitted.length = 0;
    await workerAdmission.run(caller, () =>
      checkoutSession.handleReadDiffRequest({
        type: "checkout.diff.get.request",
        cwd: "/workspace/repo",
        compare: { mode: "uncommitted" },
        requestId: "get-legacy",
      }),
    );
    expect(emitted[0]).toMatchObject({
      payload: {
        files: [],
        error: { code: "NOT_ALLOWED", message: "Update the Worker image to view diffs" },
      },
    });

    emitted.length = 0;
    await workerAdmission.run(caller, () =>
      checkoutSession.handleCheckoutSwitchBranchRequest({
        type: "checkout_switch_branch_request",
        cwd: "/workspace/repo",
        branch: "main",
        requestId: "sw-legacy",
      }),
    );
    expect(emitted[0]).toMatchObject({
      payload: {
        success: false,
        error: { code: "NOT_ALLOWED", message: "Update the Worker image to switch branches" },
      },
    });

    workerGit.switchBranchAvailable = true;
    workerGit.switchBranch.mockRejectedValueOnce(new WorkerWorkspaceGitUnavailableError());
    emitted.length = 0;
    await workerAdmission.run(caller, () =>
      checkoutSession.handleCheckoutSwitchBranchRequest({
        type: "checkout_switch_branch_request",
        cwd: "/workspace/repo",
        branch: "main",
        requestId: "sw-404",
      }),
    );
    expect(emitted[0]).toMatchObject({
      payload: {
        success: false,
        error: { code: "NOT_ALLOWED", message: "Update the Worker image to switch branches" },
      },
    });
    expect(localGitMutation.checkoutExistingBranch).not.toHaveBeenCalled();
  } finally {
    await delivery.close();
    await workerDiffs.close();
  }
});
