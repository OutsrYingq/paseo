import { randomUUID } from "node:crypto";
import type { Logger } from "pino";
import type { PersistedWorkspaceRecord, WorkspaceRegistry } from "../workspace-registry.js";
import type { CentralWorkspaceArchive } from "./central-workspace-archive.js";
import type { RemoteAutoArchiveEvent } from "./remote-auto-archive-protocol.js";
import type { WorkerConnection } from "./worker-connection.js";

interface CheckoutObservation {
  id: string;
  openUrl: string | null;
  mergedUrl: string | null;
  inFlight: Promise<void> | null;
}

const eligible = (record: PersistedWorkspaceRecord) =>
  !record.archivedAt && record.kind === "worktree" && record.isPaseoOwnedWorktree &&
  !record.worktreeManagerPluginId && !record.untrustedSource;

export function createCentralAutoArchive(options: {
  connection: Pick<WorkerConnection, "call" | "signal">;
  workspaceRegistry: Pick<WorkspaceRegistry, "listActive" | "subscribeToMutations">;
  enabled(): boolean;
  archive: CentralWorkspaceArchive;
  isWorkspaceBusy(workspaceId: string): boolean;
  logger: Logger;
}) {
  const { connection, workspaceRegistry, logger } = options;
  const tracked = new Map<string, CheckoutObservation>();
  let lastSent = "[]";
  let needsRefresh = false;
  let refreshing: Promise<void> | undefined;
  let closed = false;

  async function reconcile() {
    const records = options.enabled() ? await workspaceRegistry.listActive() : [];
    if (closed) return;
    const paths = new Set<string>();
    if (options.enabled()) {
      for (const record of records) {
        if (eligible(record)) paths.add(record.worktreeRoot ?? record.cwd);
      }
    }
    for (const cwd of tracked.keys()) if (!paths.has(cwd)) tracked.delete(cwd);
    for (const cwd of paths) {
      if (!tracked.has(cwd)) tracked.set(cwd, { id: randomUUID(), openUrl: null, mergedUrl: null, inFlight: null });
    }
    const checkouts = Array.from(tracked, ([cwd, entry]) => ({ cwd, id: entry.id }));
    const next = JSON.stringify(checkouts);
    if (next === lastSent) return;
    await connection.call({ kind: "workspaceAutoArchiveObserve", checkouts });
    lastSent = next;
  }

  function refresh(): Promise<void> {
    if (closed) return Promise.resolve();
    if (!options.enabled()) tracked.clear();
    needsRefresh = true;
    return refreshing ??= Promise.resolve().then(async () => {
      while (needsRefresh && !closed) {
        needsRefresh = false;
        await reconcile().catch((err) => {
          if (!closed) logger.warn({ err }, "Failed to update remote auto-archive observations");
        });
      }
    }).finally(() => {
      refreshing = undefined;
    });
  }

  function tryArchive(cwd: string, entry: CheckoutObservation) {
    const pullRequestUrl = entry.mergedUrl;
    if (entry.inFlight || !pullRequestUrl) return;
    const stillObserved = () => !closed && options.enabled() && tracked.get(cwd) === entry &&
      entry.openUrl === pullRequestUrl && entry.mergedUrl === pullRequestUrl;
    if (!stillObserved()) return;
    entry.inFlight = (async () => {
      for (const workspace of await workspaceRegistry.listActive()) {
        if (!eligible(workspace) || (workspace.worktreeRoot ?? workspace.cwd) !== cwd ||
            workspace.autoArchivedChangeRequestUrl === pullRequestUrl || !stillObserved() ||
            options.isWorkspaceBusy(workspace.workspaceId)) continue;
        await options.archive({ kind: "workspace", workspaceId: workspace.workspaceId }, "auto-archive-on-merge", {
          autoArchive: {
            pullRequestUrl,
            isCurrent: (latest) => stillObserved() && eligible(latest) && (latest.worktreeRoot ?? latest.cwd) === cwd &&
              latest.autoArchivedChangeRequestUrl !== pullRequestUrl && !options.isWorkspaceBusy(latest.workspaceId),
            confirm: () => connection.call({ kind: "workspaceAutoArchiveConfirm", cwd, pullRequestUrl }),
          },
        });
      }
    })().catch((err) => {
      if (!closed) logger.warn({ err, cwd }, "Remote auto-archive failed");
    }).finally(() => { entry.inFlight = null; });
  }

  function observe({ payload: { cwd, id, pullRequestUrl, state } }: RemoteAutoArchiveEvent) {
    const entry = tracked.get(cwd);
    if (closed || !options.enabled() || !entry || entry.id !== id) return;
    if (state === "open" && pullRequestUrl) {
      entry.openUrl = pullRequestUrl;
      entry.mergedUrl = null;
    } else if (state === "merged" && pullRequestUrl && pullRequestUrl === entry.openUrl) {
      entry.mergedUrl = pullRequestUrl;
      tryArchive(cwd, entry);
    } else {
      entry.openUrl = null;
      entry.mergedUrl = null;
    }
  }

  const unsubscribe = workspaceRegistry.subscribeToMutations?.(() => { void refresh(); });
  function close() {
    if (closed) return;
    closed = true;
    tracked.clear();
    unsubscribe?.();
  }
  connection.signal.addEventListener("abort", close, { once: true });
  return {
    refresh,
    observe,
    close,
    reconsider(workspaceId: string) {
      if (closed || !options.enabled()) return;
      void workspaceRegistry.listActive().then(async (records) => {
        const workspace = records.find((record) => record.workspaceId === workspaceId);
        const cwd = workspace?.worktreeRoot ?? workspace?.cwd;
        const entry = cwd ? tracked.get(cwd) : undefined;
        if (cwd && entry) {
          await entry.inFlight;
          tryArchive(cwd, entry);
        }
      }).catch((err) => {
        if (!closed) logger.warn({ err, workspaceId }, "Failed to reconsider remote auto-archive");
      });
    },
  };
}
