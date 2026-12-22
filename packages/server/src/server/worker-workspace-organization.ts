import pLimit from "p-limit";
import type { Logger } from "pino";
import type { AgentManager } from "./agent/agent-manager.js";
import type { AgentStorage } from "./agent/agent-storage.js";
import { WorkspaceArchiveOperations } from "./workspace-archive-operations.js";
import {
  archiveWorkspaceContents,
  unarchiveWorkspaceAgents,
  WorkspaceArchiveCanceledError,
} from "./workspace-archive-service.js";
import type {
  FileBackedWorkspaceRegistry,
  PersistedWorkspaceRecord,
  ProjectRegistry,
} from "./workspace-registry.js";

export class WorkerWorkspaceOrganization {
  readonly archiveOperations = new WorkspaceArchiveOperations();
  // Directory workspace creation and restoration must settle before project removal commits.
  readonly withProjectRecords = pLimit(1);

  constructor(
    private readonly deps: {
      projects: ProjectRegistry;
      workspaces: FileBackedWorkspaceRegistry;
      agentStorage: AgentStorage;
      agentManager: AgentManager;
      sessionLogger: Logger;
    },
  ) {}

  archive(workspaceId: string, killTerminalsForWorkspace: (workspaceId: string) => Promise<void>) {
    return this.archiveOperations.archive(workspaceId, async (signal) => {
      const archivedAt = new Date().toISOString();
      const checkpoint = () => {
        if (signal.aborted) throw new WorkspaceArchiveCanceledError(archivedAt);
      };
      checkpoint();
      const workspace = await this.deps.workspaces.get(workspaceId);
      if (!workspace) throw new Error(`Worker workspace not found: ${workspaceId}`);
      if (workspace.archivedAt) {
        return {
          status: "archived",
          archivedAt: workspace.archivedAt,
          archivedAgentIds: [],
          archivedWorkspaceIds: [],
          removedDirectory: false,
        };
      }
      checkpoint();
      const archived = await archiveWorkspaceContents(
        { ...this.deps, killTerminalsForWorkspace },
        workspaceId,
        archivedAt,
        { strict: true },
      );
      checkpoint();
      await this.deps.workspaces.archive(workspaceId, archivedAt);
      return {
        status: "archived",
        archivedAt,
        archivedAgentIds: [...archived],
        archivedWorkspaceIds: [workspaceId],
        removedDirectory: false,
      };
    });
  }

  async removeProject(
    projectId: string,
    removedWorkspaceIds: string[],
    killTerminalsForWorkspace: (workspaceId: string) => Promise<void>,
  ): Promise<void> {
    const { projects, workspaces } = this.deps;
    const project = await projects.get(projectId);
    if (!project) throw new Error(`Project not found: ${projectId}`);
    if (project.archivedAt) return;

    for (const workspace of await workspaces.listActive()) {
      if (workspace.projectId !== projectId) continue;
      const outcome = await this.archive(workspace.workspaceId, killTerminalsForWorkspace);
      if (outcome.kind === "canceled") throw new Error("Workspace archive was undone");
      if (outcome.kind === "blocked") throw new Error("Workspace archive was blocked");
      removedWorkspaceIds.push(...outcome.result.archivedWorkspaceIds);
    }
    await this.withProjectRecords(async () => {
      if ((await workspaces.listActive()).some((workspace) => workspace.projectId === projectId)) {
        throw new Error("Project still has active workspaces. Retry removal to archive them.");
      }
      // Keep placement metadata for history after the project disappears from active lists.
      await projects.archive(projectId, new Date().toISOString());
    });
  }

  async restore(
    workspace: PersistedWorkspaceRecord,
    archivedAt = workspace.archivedAt,
  ): Promise<void> {
    const { projects, workspaces, agentManager, agentStorage, sessionLogger } = this.deps;
    const project = workspace.projectId ? await projects.get(workspace.projectId) : null;
    if (!project || project.archivedAt) {
      throw new Error(`Active project not found: ${workspace.projectId}`);
    }
    if (!archivedAt) return;
    const active = workspace.archivedAt
      ? { ...workspace, archivedAt: null, updatedAt: new Date().toISOString() }
      : workspace;
    const deferToken = Symbol("worker-workspace-restore");
    if (workspace.archivedAt) {
      await workspaces.upsert(active, { publish: false, deferToken });
    } else {
      workspaces.deferBroadcast(workspace.workspaceId, deferToken);
    }
    try {
      await unarchiveWorkspaceAgents({
        workspaceId: workspace.workspaceId,
        archivedAt,
        agentStorage,
        sessionLogger,
        allowLegacyFallback: false,
        strict: true,
        unarchiveAgent: (id, stamp) =>
          agentManager.unarchiveSnapshot(id, { expectedArchivedAt: stamp }),
      });
    } catch (error) {
      if (workspace.archivedAt) {
        await workspaces.upsert(workspace);
      } else {
        await workspaces.publishUpsert(active, { deferToken });
      }
      throw error;
    }
    await workspaces.publishUpsert(active, { deferToken });
  }
}
