import { posix } from "node:path";
import type {
  CheckoutWorktree,
  ProjectCheckoutLitePayload,
  SessionInboundMessage,
} from "@getpaseo/protocol/messages";
import { validateBranchSlug } from "@getpaseo/protocol/branch-slug";
import { parseGitHubRemoteUrl } from "@getpaseo/protocol/git-remote";
import {
  PaseoConfigSchema,
  type PaseoMetadataGeneration,
} from "@getpaseo/protocol/paseo-config-schema";
import { z } from "zod";
import { MAX_PASEO_CONFIG_BYTES } from "../utils/paseo-config-file.js";
import type { LogicalHost } from "./logical-hosts.js";
import { workerAdmission } from "./paseo-admission.js";
import { resolveWorkerProjectDirectory } from "./project-directory-service.js";
import type { CreateWorktreeWorkspaceInput } from "./session/workspace-provisioning/workspace-provisioning-service.js";
import {
  probeWorkerWorkspaceGitCapabilities,
  readWorkerCheckoutConfig,
  readWorkerWorkspaceFile,
  requestWorkerWorkspaceGit,
  WorkerWorkspaceGitUnavailableError,
  WorkerWorkspaceReadError,
} from "./worker-workspace-reader.js";
import type {
  WorkspaceGitBranchSuggestionsOptions,
  WorkspaceGitBranchValidationResult,
  WorkspaceGitLocalSnapshotOptions,
  WorkspaceGitRuntimeSnapshot,
  WorkspaceGitService,
  WorkspaceGitSnapshotOptions,
} from "./workspace-git-service.js";
import type { PersistedProjectRecord, PersistedWorkspaceRecord } from "./workspace-registry.js";

type WorktreeSource = Extract<
  Extract<SessionInboundMessage, { type: "workspace.create.request" }>["source"],
  { kind: "worktree" }
>;

const MANAGED_WORKTREES_ROOT = "/workspace/.paseo-worktrees";
const SAFE_GIT_REF_PATTERN = /^[A-Za-z0-9._/-]+$/;

function assertSafeWorkerGitRef(ref: string, label: string): void {
  if (
    !ref ||
    ref.startsWith("-") ||
    !SAFE_GIT_REF_PATTERN.test(ref) ||
    ref.includes("..") ||
    ref.includes("@{")
  ) {
    throw new Error(`Invalid ${label}: ${ref}`);
  }
}

const WorkerGitDiffMetaPayloadSchema = z.object({
  baseSha: z.string().default(""),
  headSha: z.string().default(""),
  mergeBaseSha: z.string().default(""),
  raw: z.string().default(""),
  numstat: z.string().default(""),
  untracked: z
    .union([z.array(z.string()), z.string()])
    .default([])
    .transform((value) => (Array.isArray(value) ? value : value.split("\0").filter(Boolean))),
});

const WorkerGitDiffMetaResultSchema = z.discriminatedUnion("isGit", [
  z.object({ isGit: z.literal(false) }),
  z.object({
    isGit: z.literal(true),
    repoRoot: z.string(),
    worktreeRoot: z.string(),
    cwd: z.string(),
    diffMeta: WorkerGitDiffMetaPayloadSchema,
  }),
]);

const WorkerGitDiffPatchResultSchema = z.object({
  isGit: z.literal(true),
  repoRoot: z.string(),
  worktreeRoot: z.string(),
  cwd: z.string(),
  patch: z.string().default(""),
});

const WorkerGitSwitchBranchResultSchema = z.object({
  isGit: z.literal(true),
  repoRoot: z.string(),
  worktreeRoot: z.string(),
  cwd: z.string(),
  branch: z.string(),
  head: z.string(),
  source: z.enum(["local", "remote"]),
});

export type WorkerGitDiffMetaResult = z.output<typeof WorkerGitDiffMetaResultSchema>;
export type WorkerGitDiffPatchResult = z.output<typeof WorkerGitDiffPatchResultSchema>;
export type WorkerGitSwitchBranchResult = z.output<typeof WorkerGitSwitchBranchResultSchema>;
const ExistingWorktrees = z
  .array(
    z.object({
      path: z.string(),
      branchName: z.string().nullable(),
      head: z.string().nullable(),
      createdAt: z.iso.datetime(),
      containsCwd: z.boolean(),
    }),
  )
  .max(512)
  .default([]);
const Result = z.object({
  isGit: z.boolean(),
  repoRoot: z.string().nullable().default(null),
  worktreeRoot: z.string().nullable().default(null),
  cwd: z.string().optional(),
  branch: z.string().optional(),
  base: z.string().optional(),
  head: z.string().optional(),
  upstream: z.string().optional(),
  aheadOfUpstream: z.int().nonnegative().optional(),
  behindOfUpstream: z.int().nonnegative().optional(),
  hasRemote: z.boolean(),
  dirty: z.boolean(),
  ahead: z.int().nonnegative(),
  behind: z.int().nonnegative(),
  branches: z
    .array(z.object({ ref: z.string(), committerDate: z.int() }))
    .max(512)
    .default([]),
  worktrees: ExistingWorktrees,
});

function upstreamState(result: z.output<typeof Result>): "tracked" | "unknown" | "none" {
  if (result.upstream) return "tracked";
  return result.hasRemote ? "unknown" : "none";
}
function within(parent: string, child: string): boolean {
  return child === parent || child.startsWith(`${parent}/`);
}

function workerPath(value: string): string {
  const cwd = posix.normalize(value).replace(/\/$/, "");
  if (!within("/workspace", cwd) || value.split("/").includes("..") || value.includes("\0")) {
    throw new Error("Invalid Worker workspace path");
  }
  return cwd;
}

function attachedCheckout(
  cwd: string,
  result: z.output<typeof Result>,
): ProjectCheckoutLitePayload {
  if (
    !result.isGit ||
    result.cwd !== cwd ||
    result.worktreeRoot !== cwd ||
    !result.repoRoot ||
    result.repoRoot === cwd
  ) {
    throw new Error("Worker checkout is not a linked worktree of the registered project");
  }
  return {
    cwd,
    isGit: true,
    worktreeRoot: cwd,
    mainRepoRoot: result.repoRoot,
    currentBranch: result.branch ?? null,
    remoteUrl: null,
    isPaseoOwnedWorktree: false,
  };
}

type Placement = Pick<
  CreateWorktreeWorkspaceInput,
  "sourceCwd" | "cwd" | "repoRoot" | "worktreeRoot" | "branch" | "baseBranch"
>;

/** Central resolves scope from this Host's registries; Bridge rechecks it in the Pod. */
export class WorkerWorkspaceGit implements Pick<
  WorkspaceGitService,
  "getSnapshot" | "getGitSnapshot" | "suggestBranchesForCwd" | "validateBranchRef"
> {
  existingWorktreesAvailable = false;
  diffAvailable = false;
  switchBranchAvailable = false;
  cloneAvailable = false;
  private capabilitiesProbed = false;
  private capabilitiesProbe?: Promise<void>;

  constructor(private readonly host: LogicalHost) {}

  probeCapabilities(): Promise<void> {
    if (this.capabilitiesProbed) return Promise.resolve();
    return (this.capabilitiesProbe ??= this.probeCapabilitiesForTarget().finally(() => {
      this.capabilitiesProbe = undefined;
    }));
  }

  probeExistingWorktrees(): Promise<void> {
    return this.probeCapabilities();
  }

  private async probeCapabilitiesForTarget(): Promise<void> {
    const runtime = this.host.getWorkerRuntime();
    const authority = workerAdmission.getStore();
    if (!runtime || authority?.host !== this.host) return;
    try {
      const target = await runtime.resolveTarget();
      const capabilities = await probeWorkerWorkspaceGitCapabilities(
        target,
        AbortSignal.any([authority.signal, AbortSignal.timeout(2_000)]),
      );
      this.existingWorktreesAvailable = capabilities.worktrees;
      this.diffAvailable = capabilities.diff;
      this.switchBranchAvailable = capabilities.switchBranch;
      this.cloneAvailable = capabilities.clone;
      this.capabilitiesProbed = true;
    } catch (error) {
      const deterministic =
        error instanceof WorkerWorkspaceReadError && (error.status === 404 || error.status === 400);
      this.capabilitiesProbed = deterministic;
      this.existingWorktreesAvailable = false;
      this.diffAvailable = false;
      this.switchBranchAvailable = false;
      this.cloneAvailable = false;
    }
  }

  async cloneGithubProject(input: {
    repo: string;
    targetDirectory: string;
    cloneProtocol?: "https" | "ssh";
  }): Promise<{ repo: string; checkoutPath: string }> {
    if (input.cloneProtocol === "ssh") {
      throw new Error("Worker GitHub clone only supports HTTPS");
    }
    const raw = input.repo.trim();
    const remote = raw.includes(":") ? raw : `https://github.com/${raw}`;
    // The shared parser drops userinfo, port, query and fragment. Check the source first.
    const identity =
      /^(?:https:\/\/github\.com\/|git@github\.com:|ssh:\/\/git@github\.com\/)/i.test(remote) &&
      !/[?#\\]/.test(remote)
        ? parseGitHubRemoteUrl(remote)
        : null;
    if (
      !identity ||
      !/^[a-zA-Z0-9-]+$/.test(identity.owner) ||
      !/^[a-zA-Z0-9._-]+$/.test(identity.name) ||
      [".", "..", ".git", ".paseo-worktrees"].includes(identity.name.toLowerCase())
    ) {
      throw new Error(
        "Enter a GitHub repository as owner/repo or a GitHub URL without credentials",
      );
    }
    const { repo, name } = identity;
    const cwd = resolveWorkerProjectDirectory(input.targetDirectory.trim());
    const checkoutPath = posix.join(cwd, name);

    const runtime = this.host.getWorkerRuntime();
    const authority = workerAdmission.getStore();
    if (!runtime || authority?.host !== this.host) {
      throw new Error("Worker workspace Git requires a current admission");
    }
    await this.probeCapabilities();
    if (!this.cloneAvailable) {
      throw new WorkerWorkspaceGitUnavailableError(
        "Update the Worker image to clone GitHub repositories",
      );
    }

    const target = await runtime.resolveTarget();
    let response: unknown;
    try {
      response = await requestWorkerWorkspaceGit(
        target,
        { operation: "clone", cwd, url: `https://github.com/${repo}.git` },
        authority.signal,
      );
    } catch (error) {
      if (error instanceof WorkerWorkspaceReadError) {
        if (error.status === 404) {
          throw new Error(`Parent directory not found: ${cwd}`, { cause: error });
        }
        if (error.gitErrorCode === "destination_exists") {
          throw new Error(`Checkout path already exists: ${checkoutPath}`, { cause: error });
        }
        if (error.gitErrorCode === "clone_failed") {
          throw new Error("Worker failed to clone GitHub repository", { cause: error });
        }
      }
      throw error;
    }
    const result = z.object({ isGit: z.literal(true), repoRoot: z.string() }).safeParse(response);
    if (!result.success || result.data.repoRoot !== checkoutPath) {
      throw new Error("Invalid Worker Git clone response");
    }
    authority.assertAllowed();
    return { repo, checkoutPath };
  }

  private findManagedOwner(
    projectId: string,
    cwd: string,
    records: readonly PersistedWorkspaceRecord[],
  ): PersistedWorkspaceRecord | undefined {
    return records.find(
      (record) =>
        record.projectId === projectId &&
        record.isPaseoOwnedWorktree &&
        record.worktreeRoot &&
        within(`${MANAGED_WORKTREES_ROOT}/${record.workspaceId}`, record.worktreeRoot) &&
        within(record.worktreeRoot, cwd),
    );
  }

  private async bridgeWorkspace(
    project: PersistedProjectRecord,
    cwd: string,
    workspace?: PersistedWorkspaceRecord,
  ): Promise<PersistedWorkspaceRecord | undefined> {
    if (!within(MANAGED_WORKTREES_ROOT, cwd)) return workspace;
    const owner = this.findManagedOwner(
      project.projectId,
      cwd,
      await this.host.workspaces.listAll(),
    );
    if (!owner) throw new Error("Worker managed checkout is not registered to this project");
    return owner;
  }

  private async loadPlacementRecords(project: PersistedProjectRecord) {
    const [projects, records] = await Promise.all([
      this.host.projects.list(),
      this.host.workspaces.listAll(),
    ]);
    return {
      records,
      belongsToAnotherProject: (cwd: string) =>
        projects.some(
          (other) =>
            other.projectId !== project.projectId &&
            !other.archivedAt &&
            within(other.rootPath, cwd) &&
            (other.rootPath === cwd || !within(other.rootPath, project.rootPath)),
        ) ||
        records.some(
          (record) =>
            record.projectId !== project.projectId &&
            within(cwd, record.worktreeRoot ?? record.cwd),
        ),
    };
  }

  async listExistingWorktrees(raw: string): Promise<CheckoutWorktree[]> {
    if (!this.existingWorktreesAvailable) throw new WorkerWorkspaceGitUnavailableError();
    const cwd = workerPath(raw);
    const project = await this.resolveProject({ cwd });
    const { worktrees } = await this.call(project, { operation: "worktrees", cwd });
    const { records, belongsToAnotherProject } = await this.loadPlacementRecords(project);
    return worktrees.filter(
      ({ path }) =>
        workerPath(path) === path &&
        !belongsToAnotherProject(path) &&
        (!within(MANAGED_WORKTREES_ROOT, path) ||
          this.findManagedOwner(project.projectId, path, records)?.worktreeRoot === path),
    );
  }

  async resolveDirectoryAttachment(
    raw: string,
    projectId?: string,
  ): Promise<ProjectCheckoutLitePayload | null> {
    const cwd = workerPath(raw);
    const managed = within(MANAGED_WORKTREES_ROOT, cwd);
    if (!projectId) {
      if (managed) throw new Error("A registered project is required");
      return null;
    }
    const project = await this.resolveProject({ projectId });
    const insideProject = !managed && within(project.rootPath, cwd);
    if (!this.existingWorktreesAvailable) {
      if (insideProject) return null;
      throw new WorkerWorkspaceGitUnavailableError();
    }
    if (insideProject && project.kind !== "git") return null;
    const { records, belongsToAnotherProject } = await this.loadPlacementRecords(project);
    if (belongsToAnotherProject(cwd)) throw new Error("Worker checkout belongs to another project");
    const owner = managed ? this.findManagedOwner(projectId, cwd, records) : undefined;
    if (managed && owner?.worktreeRoot !== cwd) {
      throw new Error("Worker managed checkout is not registered to this project");
    }
    const result = await this.call(project, {
      operation: "attach",
      cwd,
      workspaceId: owner?.workspaceId,
    });
    if (!result.isGit && insideProject) return null;
    return attachedCheckout(cwd, result);
  }

  async isRegisteredCheckoutPresent(workspace: PersistedWorkspaceRecord): Promise<boolean> {
    const projectId = workspace.projectId ?? undefined;
    if (workspace.isPaseoOwnedWorktree) {
      const project = await this.resolveProject({ projectId });
      const snapshot = await this.readSnapshot(project, workspace.cwd, workspace);
      return (
        snapshot.git.isGit &&
        snapshot.git.repoRoot === workspace.worktreeRoot &&
        snapshot.git.mainRepoRoot === workspace.mainRepoRoot
      );
    }
    const checkout = await this.resolveDirectoryAttachment(workspace.cwd, projectId);
    return (
      checkout?.worktreeRoot === workspace.worktreeRoot &&
      checkout?.mainRepoRoot === workspace.mainRepoRoot
    );
  }

  async resolveProject(source: {
    projectId?: string;
    cwd?: string;
  }): Promise<PersistedProjectRecord> {
    const cwd = source.cwd === undefined ? undefined : workerPath(source.cwd);
    if (source.projectId) {
      const project = await this.host.projects.get(source.projectId);
      if (project && !project.archivedAt && (!cwd || within(project.rootPath, cwd))) return project;
    } else if (cwd) {
      const projects = (await this.host.projects.list()).filter(
        (project) => !project.archivedAt && within(project.rootPath, cwd),
      );
      projects.sort((a, b) => b.rootPath.length - a.rootPath.length);
      if (projects[0] && projects[0].rootPath !== projects[1]?.rootPath) return projects[0];
    }
    throw new Error("Worker worktree requires a registered project containing the source");
  }

  private async readLocation(raw: string) {
    const cwd = workerPath(raw);
    const records = (await this.host.workspaces.listActive()).filter((entry) => entry.cwd === cwd);
    const workspace = records.find((record) => record.isPaseoOwnedWorktree) ?? records[0];
    if (workspace && records.some((record) => record.projectId !== workspace.projectId)) {
      throw new Error("Worker checkout placement is ambiguous");
    }
    const project = await this.resolveProject(
      workspace ? { projectId: workspace.projectId ?? undefined } : { cwd },
    );
    return { cwd, project, workspace };
  }

  private async callRaw(
    project: PersistedProjectRecord,
    request: {
      operation:
        | "snapshot"
        | "branches"
        | "validate-branch"
        | "create"
        | "rename-first-agent"
        | "worktrees"
        | "attach"
        | "diff-meta"
        | "diff-patch"
        | "switch-branch";
      cwd: string;
      workspaceId?: string;
      slug?: string;
      action?: "branch-off" | "checkout";
      ref?: string;
      base?: string;
      branch?: string;
      expectedBranch?: string;
      mode?: "uncommitted" | "base" | "all";
      ignoreWhitespace?: boolean;
      paths?: string[];
    },
  ): Promise<unknown> {
    const runtime = this.host.getWorkerRuntime();
    const authority = workerAdmission.getStore();
    if (!runtime || authority?.host !== this.host) {
      throw new Error("Worker workspace Git requires a current admission");
    }
    const target = await runtime.resolveTarget();
    return requestWorkerWorkspaceGit(
      target,
      {
        ...request,
        project: workerPath(project.rootPath),
        cwd: workerPath(request.cwd),
      },
      authority.signal,
    );
  }

  private async call(
    project: PersistedProjectRecord,
    request: {
      operation:
        | "snapshot"
        | "branches"
        | "validate-branch"
        | "create"
        | "rename-first-agent"
        | "worktrees"
        | "attach";
      cwd: string;
      workspaceId?: string;
      slug?: string;
      action?: "branch-off" | "checkout";
      ref?: string;
      base?: string;
      branch?: string;
      expectedBranch?: string;
    },
  ) {
    return Result.parse(await this.callRaw(project, request));
  }

  private async resolveDiffScope(
    raw: string,
    options: { mode: "uncommitted" | "base" | "all"; base?: string },
  ) {
    if (!this.diffAvailable) {
      throw new WorkerWorkspaceGitUnavailableError("Update the Worker image to view diffs");
    }
    const { cwd, project, workspace } = await this.readLocation(raw);
    const placement = await this.bridgeWorkspace(project, cwd, workspace);
    const base =
      options.mode === "uncommitted"
        ? undefined
        : options.base?.trim() || placement?.baseBranch || undefined;
    if (base !== undefined) assertSafeWorkerGitRef(base, "base");
    return { cwd, project, placement, base };
  }

  async diffMeta(
    raw: string,
    options: {
      mode: "uncommitted" | "base" | "all";
      base?: string;
      ignoreWhitespace?: boolean;
    },
  ): Promise<WorkerGitDiffMetaResult> {
    const { cwd, project, placement, base } = await this.resolveDiffScope(raw, options);
    const rawResult = await this.callRaw(project, {
      operation: "diff-meta",
      cwd,
      workspaceId: placement?.workspaceId,
      mode: options.mode,
      ...(base !== undefined ? { base } : {}),
      ...(options.ignoreWhitespace ? { ignoreWhitespace: true } : {}),
    });
    return WorkerGitDiffMetaResultSchema.parse(rawResult);
  }

  async diffPatch(
    raw: string,
    options: {
      mode: "uncommitted" | "base" | "all";
      base?: string;
      ignoreWhitespace?: boolean;
      paths: string[];
    },
  ): Promise<WorkerGitDiffPatchResult> {
    if (options.paths.length === 0 || options.paths.length > 128) {
      throw new Error("Invalid Worker diff patch path batch size");
    }
    const { cwd, project, placement, base } = await this.resolveDiffScope(raw, options);
    const rawResult = await this.callRaw(project, {
      operation: "diff-patch",
      cwd,
      workspaceId: placement?.workspaceId,
      mode: options.mode,
      ...(base !== undefined ? { base } : {}),
      ...(options.ignoreWhitespace ? { ignoreWhitespace: true } : {}),
      paths: options.paths,
    });
    return WorkerGitDiffPatchResultSchema.parse(rawResult);
  }

  async readUntrackedFile(
    worktreeRoot: string,
    path: string,
    maxBytes: number,
  ): Promise<Uint8Array | "too_large" | null> {
    const runtime = this.host.getWorkerRuntime();
    const authority = workerAdmission.getStore();
    if (!runtime || authority?.host !== this.host) {
      throw new Error("Worker workspace Git requires a current admission");
    }
    const target = await runtime.resolveTarget();
    try {
      const file = await readWorkerWorkspaceFile(target, {
        cwd: workerPath(worktreeRoot),
        path,
        signal: authority.signal,
        maxBytes,
      });
      return file.bytes;
    } catch (error) {
      if (error instanceof WorkerWorkspaceReadError) {
        if (error.status === 413) return "too_large";
        if (error.status === 400 || error.status === 404) return null;
      }
      throw error;
    }
  }

  async switchBranch(raw: string, rawBranch: string): Promise<WorkerGitSwitchBranchResult> {
    if (!this.switchBranchAvailable) {
      throw new WorkerWorkspaceGitUnavailableError("Update the Worker image to switch branches");
    }
    const branch = rawBranch.trim();
    assertSafeWorkerGitRef(branch, "branch");
    const { cwd, project, workspace } = await this.readLocation(raw);
    const placement = await this.bridgeWorkspace(project, cwd, workspace);
    const rawResult = await this.callRaw(project, {
      operation: "switch-branch",
      cwd,
      workspaceId: placement?.workspaceId,
      branch,
    });
    const result = WorkerGitSwitchBranchResultSchema.parse(rawResult);
    const matchingWorktrees = (await this.host.workspaces.listActive()).filter(
      (record) =>
        record.kind === "worktree" &&
        (record.cwd === cwd || record.workspaceId === placement?.workspaceId),
    );
    for (const record of matchingWorktrees) {
      await this.host.workspaces.update(record.workspaceId, (current) => {
        if (
          current.archivedAt ||
          current.kind !== "worktree" ||
          (current.cwd !== cwd && current.workspaceId !== placement?.workspaceId) ||
          current.branch === result.branch
        ) {
          return current;
        }
        return {
          ...current,
          branch: result.branch,
          updatedAt: new Date().toISOString(),
        };
      });
    }
    return result;
  }

  async provisionWorktree(input: {
    projectId: string;
    workspaceId: string;
    source: Omit<WorktreeSource, "kind" | "projectId">;
  }): Promise<Placement> {
    const { source, workspaceId } = input;
    if (source.checkoutSource || source.githubPrNumber) {
      throw new Error("Change request checkouts are not available on this Worker");
    }
    const project = await this.resolveProject({ ...source, projectId: input.projectId });
    if (await this.host.workspaces.get(workspaceId)) throw new Error("Workspace already exists");
    const sourceCwd = workerPath(source.cwd ?? project.rootPath);
    const slug = source.worktreeSlug || workspaceId;
    const result = await this.call(project, {
      operation: "create",
      cwd: sourceCwd,
      workspaceId,
      slug,
      action: source.action,
      ref: source.refName,
      base: source.baseBranch || undefined,
      branch: source.branchName,
    });
    const expectedRoot = `/workspace/.paseo-worktrees/${workspaceId}/${slug}`;
    if (
      !result.isGit ||
      !result.repoRoot ||
      !result.cwd ||
      result.worktreeRoot !== expectedRoot ||
      !within(expectedRoot, workerPath(result.cwd)) ||
      !within(workerPath(result.repoRoot), sourceCwd) ||
      !result.branch ||
      !result.base
    ) {
      throw new Error("Invalid Worker worktree placement");
    }
    return {
      sourceCwd,
      cwd: result.cwd,
      repoRoot: result.repoRoot,
      worktreeRoot: result.worktreeRoot,
      branch: result.branch,
      baseBranch: result.base,
    };
  }

  async applyFirstAgentBranchName(
    workspaceId: string,
    expectedBranch: string,
    branch: string,
  ): Promise<string | null> {
    if (!validateBranchSlug(branch).valid) return null;
    const workspace = await this.host.workspaces.get(workspaceId);
    if (
      !workspace ||
      workspace.archivedAt ||
      workspace.untrustedSource ||
      !workspace.isPaseoOwnedWorktree ||
      workspace.branch !== expectedBranch
    )
      return null;
    const project = await this.resolveProject({ projectId: workspace.projectId ?? undefined });
    const result = await this.call(project, {
      operation: "rename-first-agent",
      cwd: workspace.cwd,
      workspaceId,
      branch,
      expectedBranch,
    });
    if (result.branch) {
      this.host.workspaceDiffs?.invalidateForCwd(workspace.cwd);
    }
    return result.branch ?? null;
  }

  async setBaseBranch(input: { workspaceId: string; baseRef: string }): Promise<string> {
    const organization = this.host.workspaceOrganization;
    if (!organization || !this.existingWorktreesAvailable) {
      throw new WorkerWorkspaceGitUnavailableError();
    }
    return organization.withProjectRecords(async () => {
      const workspace = await this.host.workspaces.get(input.workspaceId);
      if (!workspace?.isPaseoOwnedWorktree || workspace.archivedAt || !workspace.worktreeRoot) {
        throw new Error("Workspace is not an active Paseo worktree");
      }
      const project = await this.resolveProject({ projectId: workspace.projectId ?? undefined });
      const result = await this.call(project, {
        operation: "validate-branch",
        cwd: workspace.cwd,
        workspaceId: workspace.workspaceId,
        ref: input.baseRef.trim(),
      });
      const baseRef = result.branch;
      if (
        !result.isGit ||
        result.worktreeRoot !== workspace.worktreeRoot ||
        result.repoRoot !== workspace.mainRepoRoot
      ) {
        throw new Error("Worker worktree placement changed");
      }
      if (!baseRef) throw new Error("Base branch does not exist on this Worker");
      const updated = await this.host.workspaces.update(workspace.workspaceId, (current) => {
        this.host.signal.throwIfAborted();
        if (
          current.archivedAt ||
          !current.isPaseoOwnedWorktree ||
          current.projectId !== workspace.projectId ||
          current.cwd !== workspace.cwd ||
          current.worktreeRoot !== workspace.worktreeRoot ||
          current.mainRepoRoot !== workspace.mainRepoRoot
        ) {
          throw new Error("Worker worktree placement changed");
        }
        return { ...current, baseBranch: baseRef, updatedAt: new Date().toISOString() };
      });
      if (!updated) throw new Error("Workspace is unavailable");
      this.host.workspaceDiffs?.invalidateForCwd(workspace.cwd);
      return baseRef;
    });
  }

  private async readSnapshot(
    project: PersistedProjectRecord,
    cwd: string,
    workspace?: PersistedWorkspaceRecord,
  ) {
    const placement = await this.bridgeWorkspace(project, cwd, workspace);
    const result = await this.call(project, {
      operation: "snapshot",
      cwd,
      workspaceId: placement?.workspaceId,
      base: placement?.baseBranch ?? undefined,
    });
    const worktreeRelativeCwd =
      result.isGit && result.worktreeRoot && within(result.worktreeRoot, cwd)
        ? posix.relative(result.worktreeRoot, cwd)
        : null;
    return {
      cwd,
      git: {
        isGit: result.isGit,
        repoRoot: result.worktreeRoot,
        mainRepoRoot: result.repoRoot === result.worktreeRoot ? null : result.repoRoot,
        worktreeRelativeCwd,
        currentBranch: result.branch ?? null,
        headSha: result.head,
        isPaseoOwnedWorktree: Boolean(result.isGit && workspace?.isPaseoOwnedWorktree),
        isDirty: result.isGit ? result.dirty : null,
        baseRef: result.base?.replace(/^refs\/(heads|remotes)\//, "") ?? null,
        baseRefExact: result.base ?? null,
        comparisonBaseRef: result.base ?? null,
        defaultBaseRef: null,
        baseRefBranch: null,
        aheadBehind: result.base ? { ahead: result.ahead, behind: result.behind } : null,
        upstreamRef: result.upstream ?? null,
        aheadOfOrigin: result.aheadOfUpstream ?? null,
        behindOfOrigin: result.behindOfUpstream ?? null,
        upstreamState: upstreamState(result),
        hasRemote: result.hasRemote,
        remoteUrl: null,
        pullRemote: null,
        pushRemote: null,
        firstPushRemote: null,
        diffStat: null,
      },
      forge: {
        featuresEnabled: false,
        authState: result.hasRemote ? "error" : "no_remote",
        pullRequest: null,
        error: null,
      },
    } satisfies WorkspaceGitRuntimeSnapshot;
  }

  async getSnapshot(
    cwd: string,
    _options?: WorkspaceGitSnapshotOptions,
  ): Promise<WorkspaceGitRuntimeSnapshot> {
    const location = await this.readLocation(cwd);
    return this.readSnapshot(location.project, location.cwd, location.workspace);
  }

  getGitSnapshot(
    cwd: string,
    _options?: WorkspaceGitLocalSnapshotOptions,
  ): Promise<WorkspaceGitRuntimeSnapshot> {
    return this.getSnapshot(cwd);
  }

  async classifyProject(project: PersistedProjectRecord): Promise<PersistedProjectRecord> {
    try {
      const snapshot = await this.readSnapshot(project, project.rootPath);
      const kind = snapshot.git.isGit ? "git" : "non_git";
      if (project.kind === kind) return project;
      const updated = {
        ...project,
        kind,
        updatedAt: new Date().toISOString(),
      } satisfies PersistedProjectRecord;
      await this.host.projects.upsert(updated);
      return updated;
    } catch (error) {
      if (error instanceof WorkerWorkspaceGitUnavailableError) return project;
      throw error;
    }
  }

  async readMetadataOverrides(workspaceId: string): Promise<PaseoMetadataGeneration | undefined> {
    const workspace = await this.host.workspaces.get(workspaceId);
    if (!workspace || workspace.archivedAt || workspace.untrustedSource) return undefined;
    const runtime = this.host.getWorkerRuntime();
    const authority = workerAdmission.getStore();
    if (!runtime || authority?.host !== this.host)
      throw new Error("Worker operation requires admission");
    const target = await runtime.resolveTarget();
    let bytes = await readWorkerCheckoutConfig(
      target,
      workerPath(workspace.cwd),
      authority.signal,
      MAX_PASEO_CONFIG_BYTES,
    );
    if (!bytes && workspace.worktreeRoot && workspace.worktreeRoot !== workspace.cwd) {
      bytes = await readWorkerCheckoutConfig(
        target,
        workerPath(workspace.worktreeRoot),
        authority.signal,
        MAX_PASEO_CONFIG_BYTES,
      );
    }
    if (!bytes) return undefined;
    let json: unknown;
    try {
      json = JSON.parse(new TextDecoder().decode(bytes));
    } catch {
      return undefined;
    }
    const config = PaseoConfigSchema.safeParse(json);
    return config.success ? config.data.metadataGeneration : undefined;
  }

  async getFreshSnapshot(workspaceId: string): Promise<WorkspaceGitRuntimeSnapshot | null> {
    const workspace = await this.host.workspaces.get(workspaceId);
    if (!workspace || workspace.archivedAt) return null;
    const project = await this.resolveProject({ projectId: workspace.projectId ?? undefined });
    return this.readSnapshot(project, workspace.cwd, workspace);
  }

  private async listRefs(raw: string) {
    const { project, cwd, workspace } = await this.readLocation(raw);
    const result = await this.call(project, {
      operation: "branches",
      cwd,
      workspaceId: (await this.bridgeWorkspace(project, cwd, workspace))?.workspaceId,
    });
    return result.branches;
  }

  async suggestBranchesForCwd(cwd: string, options?: WorkspaceGitBranchSuggestionsOptions) {
    if (options?.refMode === "exact") {
      const query = options.query?.trim().toLowerCase() ?? "";
      const limit = Math.min(Math.max(1, options.limit ?? 50), 200);
      return (await this.listRefs(cwd))
        .filter(({ ref }) => !ref.endsWith("/HEAD") && ref.toLowerCase().includes(query))
        .slice(0, limit)
        .map(({ ref, committerDate }) => ({
          name: ref,
          hasLocal: ref.startsWith("refs/heads/"),
          hasRemote: ref.startsWith("refs/remotes/"),
          committerDate,
        }));
    }
    const query = options?.query?.toLowerCase() ?? "";
    const limit = Math.min(Math.max(1, options?.limit ?? 20), 100);
    const details = new Map<
      string,
      { name: string; hasLocal: boolean; hasRemote: boolean; committerDate: number }
    >();
    for (const { ref, committerDate } of await this.listRefs(cwd)) {
      const local = ref.startsWith("refs/heads/");
      if (!local && !ref.startsWith("refs/remotes/origin/")) continue;
      const name = ref.slice(local ? "refs/heads/".length : "refs/remotes/origin/".length);
      if ((!local && name === "HEAD") || !name.toLowerCase().includes(query)) continue;
      const detail = details.get(name) ?? {
        name,
        hasLocal: false,
        hasRemote: false,
        committerDate,
      };
      detail.committerDate = Math.max(detail.committerDate, committerDate);
      if (local) detail.hasLocal = true;
      else detail.hasRemote = true;
      details.set(name, detail);
    }
    return Array.from(details.values()).slice(0, limit);
  }

  async validateBranchRef(
    cwd: string,
    branch: string,
  ): Promise<WorkspaceGitBranchValidationResult> {
    const { cwd: location, project, workspace } = await this.readLocation(cwd);
    const { branch: ref } = await this.call(project, {
      operation: "validate-branch",
      cwd: location,
      workspaceId: (await this.bridgeWorkspace(project, location, workspace))?.workspaceId,
      ref: branch.trim(),
    });
    if (ref?.startsWith("refs/heads/")) {
      return { kind: "local", name: ref.slice("refs/heads/".length) };
    }
    if (ref?.startsWith("refs/remotes/")) {
      return { kind: "remote-only", remoteRef: ref.slice("refs/remotes/".length), name: branch };
    }
    return { kind: "not-found" };
  }
}
