import { expect, test, vi } from "vitest";
import { createTestLogger } from "../../test-utils/test-logger.js";
import { createPersistedWorkspaceRecord } from "../workspace-registry.js";
import { createCentralAutoArchive } from "./central-auto-archive.js";
import type { CentralWorkspaceArchive } from "./central-workspace-archive.js";
import type { RemoteAutoArchiveEvent } from "./remote-auto-archive-protocol.js";

const cwd = "/repo/feature";
const pullRequestUrl = "https://github.com/example/repo/pull/4";
const now = "2026-01-01T00:00:00.000Z";

test("archives only an observed merge, after the workspace becomes idle and resident confirms", async () => {
  const workspace = createPersistedWorkspaceRecord({
    workspaceId: "wks_feature",
    projectId: "remote:github.com/example/repo",
    cwd,
    kind: "worktree",
    displayName: "feature",
    isPaseoOwnedWorktree: true,
    createdAt: now,
    updatedAt: now,
  });
  const controller = new AbortController();
  const call = vi.fn().mockResolvedValueOnce(null).mockResolvedValue(true);
  const listActive = vi.fn(async () => [workspace]);
  let busy = true;
  const archive = vi.fn<CentralWorkspaceArchive>(async (_scope, _requestId, options) => {
    if (!options?.autoArchive?.isCurrent(workspace) || !(await options.autoArchive.confirm())) {
      throw new Error("archive safety check failed");
    }
    return { archivedWorkspaceIds: [workspace.workspaceId], archivedAgentIds: [], removedDirectory: true };
  });
  const watcher = createCentralAutoArchive({
    connection: { call, signal: controller.signal },
    workspaceRegistry: { listActive },
    enabled: () => true,
    archive,
    isWorkspaceBusy: () => busy,
    logger: createTestLogger(),
  });
  try {
    await watcher.refresh();
    const [{ id }] = call.mock.calls[0][0].checkouts;
    const observe = (state: RemoteAutoArchiveEvent["payload"]["state"], snapshotId = id) => {
      watcher.observe({ type: "workspaceAutoArchiveSnapshot", payload: { cwd, id: snapshotId, pullRequestUrl, state } });
    };
    observe("merged");
    expect(listActive).toHaveBeenCalledTimes(1);
    observe("open");
    observe("merged", "stale-observation");
    expect(listActive).toHaveBeenCalledTimes(1);
    observe("merged");
    await Promise.resolve();
    expect(archive).not.toHaveBeenCalled();
    busy = false;
    watcher.reconsider(workspace.workspaceId);
    await expect.poll(() => call.mock.calls[1]?.[0]).toEqual({ kind: "workspaceAutoArchiveConfirm", cwd, pullRequestUrl });
    expect(archive).toHaveBeenCalledWith({ kind: "workspace", workspaceId: workspace.workspaceId }, "auto-archive-on-merge", expect.any(Object));
  } finally {
    controller.abort();
  }
});
