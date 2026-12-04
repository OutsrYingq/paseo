import { posix } from "node:path";
import type { SessionInboundMessage } from "@getpaseo/protocol/messages";
import { validateBranchSlug } from "@getpaseo/protocol/branch-slug";
import {
  PaseoConfigSchema,
  type PaseoMetadataGeneration,
} from "@getpaseo/protocol/paseo-config-schema";
import { z } from "zod";
import { MAX_PASEO_CONFIG_BYTES } from "../utils/paseo-config-file.js";
import type { LogicalHost } from "./logical-hosts.js";
import { workerAdmission } from "./paseo-admission.js";
import type { CreateWorktreeWorkspaceInput } from "./session/workspace-provisioning/workspace-provisioning-service.js";
import {
  readWorkerCheckoutConfig,
  requestWorkerWorkspaceGit,
  WorkerWorkspaceGitUnavailableError,
} from "./worker-workspace-reader.js";
import type {
  WorkspaceGitBranchSuggestionsOptions,
  WorkspaceGitBranchValidationResult,
  WorkspaceGitRuntimeSnapshot,
  WorkspaceGitService,
} from "./workspace-git-service.js";
import type { PersistedProjectRecord, PersistedWorkspaceRecord } from "./workspace-registry.js";

type WorktreeSource = Extract<
  Extract<SessionInboundMessage, { type: "workspace.create.request" }>["source"],
  { kind: "worktree" }
>;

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

type Placement = Pick<
  CreateWorktreeWorkspaceInput,
  "sourceCwd" | "cwd" | "repoRoot" | "worktreeRoot" | "branch" | "baseBranch"
>;

/** Central resolves scope from this Host's registries; Bridge rechecks it in the Pod. */
export class WorkerWorkspaceGit implements Pick<
  WorkspaceGitService,
  "getSnapshot" | "suggestBranchesForCwd" | "validateBranchRef"
> {
  constructor(private readonly host: LogicalHost) {}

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
    const workspace = (await this.host.workspaces.listActive()).find((entry) => entry.cwd === cwd);
    const project = await this.resolveProject(
      workspace ? { projectId: workspace.projectId } : { cwd },
    );
    return { cwd, project, workspace };
  }

  private async call(
    project: PersistedProjectRecord,
    request: {
      operation: "snapshot" | "branches" | "create" | "rename-first-agent";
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
    const runtime = this.host.getWorkerRuntime();
    const authority = workerAdmission.getStore();
    if (!runtime || authority?.host !== this.host) {
      throw new Error("Worker workspace Git requires a current admission");
    }
    const target = await runtime.resolveTarget();
    return Result.parse(
      await requestWorkerWorkspaceGit(
        target,
        {
          ...request,
          project: workerPath(project.rootPath),
          cwd: workerPath(request.cwd),
        },
        authority.signal,
      ),
    );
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
    const project = await this.resolveProject({ projectId: workspace.projectId });
    const result = await this.call(project, {
      operation: "rename-first-agent",
      cwd: workspace.cwd,
      workspaceId,
      branch,
      expectedBranch,
    });
    return result.branch ?? null;
  }

  private async readSnapshot(
    project: PersistedProjectRecord,
    cwd: string,
    workspace?: PersistedWorkspaceRecord,
  ) {
    const result = await this.call(project, {
      operation: "snapshot",
      cwd,
      workspaceId: workspace?.workspaceId,
      base: workspace?.baseBranch ?? undefined,
    });
    return {
      cwd,
      git: {
        isGit: result.isGit,
        repoRoot: result.worktreeRoot,
        mainRepoRoot: result.repoRoot === result.worktreeRoot ? null : result.repoRoot,
        currentBranch: result.branch ?? null,
        headSha: result.head,
        isPaseoOwnedWorktree: Boolean(result.isGit && workspace?.isPaseoOwnedWorktree),
        isDirty: result.isGit ? result.dirty : null,
        baseRef: result.base?.replace(/^refs\/(heads|remotes)\//, "") ?? null,
        baseRefExact: result.base ?? null,
        comparisonBaseRef: result.base ?? null,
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

  async getSnapshot(cwd: string): Promise<WorkspaceGitRuntimeSnapshot> {
    const location = await this.readLocation(cwd);
    return this.readSnapshot(location.project, location.cwd, location.workspace);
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
    const project = await this.resolveProject({ projectId: workspace.projectId });
    return this.readSnapshot(project, workspace.cwd, workspace);
  }

  private async listRefs(raw: string) {
    const { project, cwd, workspace } = await this.readLocation(raw);
    const result = await this.call(project, {
      operation: "branches",
      cwd,
      workspaceId: workspace?.workspaceId,
    });
    return result.branches;
  }

  async suggestBranchesForCwd(cwd: string, options?: WorkspaceGitBranchSuggestionsOptions) {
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
    const refs = (await this.listRefs(cwd)).map(({ ref }) => ref);
    const local = branch.replace(/^refs\/heads\//, "");
    if (refs.includes(`refs/heads/${local}`)) return { kind: "local", name: local };
    const remote = refs.find(
      (ref) =>
        ref.startsWith("refs/remotes/") &&
        !ref.endsWith("/HEAD") &&
        (ref === branch ||
          ref === `refs/remotes/${branch}` ||
          ref === `refs/remotes/origin/${branch}`),
    );
    return remote
      ? { kind: "remote-only", remoteRef: remote.slice("refs/remotes/".length), name: branch }
      : { kind: "not-found" };
  }
}
