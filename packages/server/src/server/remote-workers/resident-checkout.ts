import path from "node:path";
import type { Logger } from "pino";
import type { SessionOutboundMessage } from "@getpaseo/protocol/messages";
import { createForgeResolver } from "../../services/forge-resolver.js";
import { createGitHubService } from "../../services/github-service.js";
import { renameCurrentBranch } from "../../utils/checkout-git.js";
import { expandTilde } from "../../utils/path.js";
import { isSafeMergedCheckout } from "../auto-archive-on-merge/archive-if-safe.js";
import { CheckoutDiffManager } from "../checkout-diff-manager.js";
import { CheckoutQuerySession, CheckoutSession } from "../session/checkout/checkout-session.js";
import {
  CheckoutActionResponseSchema,
  type CheckoutAction,
  type CheckoutActionResult,
} from "../session/checkout/checkout-actions-protocol.js";
import { createGitMetadataPrompts } from "../session/checkout/git-metadata-generator.js";
import type { StructuredGenerationDaemonConfig } from "../agent/structured-generation-providers.js";
import { createGitMutationService } from "../session/git-mutation/git-mutation-service.js";
import type { CheckoutQuery } from "../session/checkout/checkout-queries-protocol.js";
import {
  WorkspaceGitServiceImpl,
  type WorkspaceGitRuntimeSnapshot,
  type WorkspaceGitSubscription,
} from "../workspace-git-service.js";
import { createWorkspaceRuntimeStore } from "../workspace-runtime-store/index.js";
import { resolveResidentWorkspacePath } from "./resident-projects.js";
import { WorkerOperationError, type WorkerOperation } from "./execution-protocol.js";
import { openResidentDiffChannel } from "./resident-diff.js";
import type { RemoteDiffEvent } from "./remote-diff-protocol.js";
import type { RemoteAutoArchiveEvent, RemoteAutoArchiveOperation } from "./remote-auto-archive-protocol.js";
import {
  prepareResidentCheckoutAction,
  validateResidentCheckout,
} from "./resident-checkout-scope.js";

export function openResidentCheckoutQueries(options: {
  roots: readonly string[];
  paseoHome: string;
  worktreesRoot?: string;
  logger: Logger;
  signal: AbortSignal;
  publish(event: RemoteDiffEvent): void;
  publishAutoArchive?(event: RemoteAutoArchiveEvent): void;
  readMetadataGeneration(): StructuredGenerationDaemonConfig["metadataGeneration"];
}) {
  const { paseoHome, logger, signal, roots } = options;
  const git = new WorkspaceGitServiceImpl({
    paseoHome,
    worktreesRoot: options.worktreesRoot,
    logger,
    deps: { forgeResolver: createForgeResolver() },
  });
  const diffs = new CheckoutDiffManager({
    logger,
    paseoHome,
    workspaceGitService: git,
    workspaceRuntimeStore: createWorkspaceRuntimeStore(),
  });
  const channel = openResidentDiffChannel({ ...options, diffs: diffs.streams, legacy: diffs });
  const gitMutation = createGitMutationService({ workspaceGitService: git, logger });
  const github = createGitHubService();
  const prompts = createGitMetadataPrompts({
    workspaceGitService: git,
    readHostInstructions: () => options.readMetadataGeneration()?.instructions,
  });
  const autoArchiveSubscriptions = new Map<string, { id: string; subscription: WorkspaceGitSubscription }>();

  async function resolveAutoArchiveCheckout(cwd: string) {
    const resolved = await resolveResidentWorkspacePath(roots, cwd);
    const { root } = await validateResidentCheckout(roots, resolved);
    return path.relative(root, resolved) === "" ? root : null;
  }

  async function observeAutoArchive(
    checkouts: Extract<RemoteAutoArchiveOperation, { kind: "workspaceAutoArchiveObserve" }>["checkouts"],
  ): Promise<null> {
    const desired = new Map(checkouts.map(({ cwd, id }) => [cwd, id]));
    for (const [cwd, entry] of autoArchiveSubscriptions) {
      if (desired.get(cwd) !== entry.id) {
        entry.subscription.unsubscribe();
        autoArchiveSubscriptions.delete(cwd);
      }
    }

    for (const [cwd, id] of desired) {
      if (autoArchiveSubscriptions.has(cwd)) continue;
      try {
        const checkout = await resolveAutoArchiveCheckout(cwd);
        signal.throwIfAborted();
        if (!checkout) continue;
        let previous = "";
        let initialized = false;
        function publish(snapshot: WorkspaceGitRuntimeSnapshot) {
          if (!initialized || signal.aborted || autoArchiveSubscriptions.get(cwd)?.id !== id) return;
          const pr = snapshot.git.isPaseoOwnedWorktree && !snapshot.forge.error
            ? snapshot.forge.pullRequest : null;
          const state = pr?.isMerged ? "merged" : pr?.state.toLowerCase() === "open" ? "open" : "other";
          const pullRequestUrl = pr?.url ?? null;
          const signature = JSON.stringify([
            state, pullRequestUrl, snapshot.git.headSha, pr?.headSha, snapshot.git.isDirty,
            snapshot.git.aheadOfOrigin, snapshot.git.behindOfOrigin,
          ]);
          if (signature === previous) return;
          previous = signature;
          options.publishAutoArchive?.({ type: "workspaceAutoArchiveSnapshot", payload: { cwd, id, pullRequestUrl, state } });
        }
        const subscription = git.registerWorkspace({ cwd: checkout }, publish);
        autoArchiveSubscriptions.set(cwd, { id, subscription });
        // Seed the observer from a fresh snapshot even if a diff consumer has warmed this target.
        void git.getSnapshot(checkout, { force: true, afterInFlight: true, reason: "auto-archive-observe" })
          .then((snapshot) => {
            initialized = true;
            publish(snapshot);
          })
          .catch((err) => {
            initialized = true;
            if (!signal.aborted) logger.debug({ err, cwd }, "Cannot seed automatic archive observation");
          });
      } catch (err) {
        if (signal.aborted) throw err;
        logger.debug({ err, cwd }, "Cannot observe checkout for automatic archive");
      }
    }
    return null;
  }

  async function confirmAutoArchive(cwd: string, pullRequestUrl: string): Promise<boolean> {
    const checkout = await resolveAutoArchiveCheckout(cwd);
    if (!checkout) return false;
    signal.throwIfAborted();
    const snapshot = await git.getSnapshot(checkout, {
      force: true, afterInFlight: true, reason: "auto-archive-confirm",
    });
    if (!isSafeMergedCheckout(snapshot, pullRequestUrl)) return false;
    // The forge request can finish after the worktree has changed.
    const latest = await git.getSnapshot(checkout, {
      force: true, afterInFlight: true, includeForge: false, reason: "auto-archive-confirm-worktree",
    });
    signal.throwIfAborted();
    return isSafeMergedCheckout(latest, pullRequestUrl) &&
      latest.git.headSha === snapshot.git.headSha &&
      latest.git.currentBranch === snapshot.git.currentBranch &&
      latest.git.remoteUrl === snapshot.git.remoteUrl;
  }

  return {
    observeAutoArchive,
    confirmAutoArchive,
    diff: channel.execute,
    async prepareMetadata(operation: Extract<WorkerOperation, { kind: "checkoutMetadata" }>) {
      const cwd = await resolveResidentWorkspacePath(roots, expandTilde(operation.cwd));
      await validateResidentCheckout(roots, cwd, operation.baseRef);
      signal.throwIfAborted();
      const prompt = operation.mode === "commit"
        ? await prompts.commit(cwd)
        : await prompts.pullRequest(cwd, operation.baseRef);
      const providers = options.readMetadataGeneration()?.providers;
      return { cwd, prompt, metadataGeneration: providers ? { providers } : undefined };
    },
    async query(request: CheckoutQuery) {
      const cwd = await resolveResidentWorkspacePath(roots, expandTilde(request.cwd));
      signal.throwIfAborted();
      let response: SessionOutboundMessage | undefined;
      const session = new CheckoutQuerySession({ emit: (message) => { response = message; } }, git, diffs, paseoHome, undefined);
      await session.dispatch({ ...request, cwd }, signal);
      if (!response) throw new WorkerOperationError("worker_checkout_query_unavailable");
      return response;
    },
    async action(request: CheckoutAction): Promise<CheckoutActionResult> {
      const cwd = await resolveResidentWorkspacePath(roots, expandTilde(request.cwd));
      const scope = await prepareResidentCheckoutAction(roots, { ...request, cwd });
      signal.throwIfAborted();
      let response: SessionOutboundMessage | undefined;
      let workspaceUpdate = false;
      let branchSnapshot: CheckoutActionResult["branchSnapshot"];
      const session = new CheckoutSession({
        host: {
          emit: (message) => { response = message; },
          emitWorkspaceUpdateForCwd: async () => { workspaceUpdate = true; },
          handleWorkspaceGitBranchSnapshot: (_cwd, branchName) => { branchSnapshot = { branchName }; },
          renameCurrentBranch,
        },
        gitMutation,
        workspaceGitService: git,
        github,
        checkoutDiffManager: diffs,
        ...scope,
        paseoHome,
        worktreesRoot: undefined,
        logger,
      });
      await session.dispatchAction({ ...request, cwd });
      if (workspaceUpdate && !branchSnapshot) {
        branchSnapshot = { branchName: (await git.getCheckout(cwd)).currentBranch };
      }
      return {
        response: CheckoutActionResponseSchema.parse(response),
        workspaceUpdate,
        branchSnapshot,
      };
    },
    async close() {
      autoArchiveSubscriptions.clear();
      await channel.close();
      try {
        await diffs.dispose();
      } finally {
        await git.dispose();
      }
    },
  };
}
