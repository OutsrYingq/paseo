import { randomUUID } from "node:crypto";
import type { Logger } from "pino";
import type { SessionInboundMessage, SessionOutboundMessage, WorkspaceCreateRequest } from "@getpaseo/protocol/messages";
import pLimit from "p-limit";
import { createAgentCommand } from "../agent/create-agent/create.js";
import type { AgentManager } from "../agent/agent-manager.js";
import type { AgentStorage } from "../agent/agent-storage.js";
import type { ProviderSnapshotManager } from "../agent/provider-snapshot-manager.js";
import { ScheduleService } from "../schedule/service.js";
import type { ScheduleFiles } from "../schedule/store.js";
import { assertWorkspaceAutomationAllowedForWorkspace } from "../workspace-automation-gate.js";
import type { PersistedWorkspaceRecord, WorkspaceRegistry } from "../workspace-registry.js";
import { createRemoteState } from "./remote-state.js";
import type { WorkerConnection } from "./worker-connection.js";

interface CentralScheduleOptions {
  connection: WorkerConnection;
  directory: {
    workspaceRegistry: Pick<WorkspaceRegistry, "get">;
    createScheduleWorkspace(
      input: { cwd: string; firstAgentContext: NonNullable<WorkspaceCreateRequest["firstAgentContext"]> },
      isolation: "local" | "worktree",
    ): Promise<PersistedWorkspaceRecord>;
    archive(message: Extract<SessionInboundMessage, { type: "archive_workspace_request" }>):
      Promise<SessionOutboundMessage> | undefined;
  };
  agents: {
    manager: AgentManager;
    storage: AgentStorage;
    catalog: ProviderSnapshotManager;
  };
  logger: Logger;
}

export function createCentralSchedules(
  { connection, directory, agents, logger }: CentralScheduleOptions,
): ScheduleService {
  const state = createRemoteState(connection);
  const readSchedule = pLimit(16);
  const scheduleFiles: ScheduleFiles = {
    async list() {
      const entries = await connection.call({ kind: "listState", path: "schedules" });
      return entries.filter(({ name, kind }) => kind === "file" && name.endsWith(".json"))
        .map(({ name }) => name);
    },
    read: (file) => readSchedule(() => state.read(file)),
    write: (file, schedule) => state.write(file, JSON.stringify(schedule, null, 2)),
    remove: state.remove,
  };
  return new ScheduleService({
    paseoHome: "",
    scheduleFiles,
    logger,
    agentManager: agents.manager,
    agentStorage: agents.storage,
    inspectDirectory: (cwd) => connection.call({ kind: "inspectDirectory", cwd, forSchedule: true }),
    assertWorkspaceAutomationAllowed: (workspaceId) =>
      assertWorkspaceAutomationAllowedForWorkspace(directory.workspaceRegistry, workspaceId),
    async authorizeDispatch(signal) {
      signal.throwIfAborted();
      await connection.ready();
      signal.throwIfAborted();
    },
    dispatch: (signal, run) => connection.withScheduleDispatch(signal, run),
    async createAgent(input) {
      const created = await createAgentCommand({
        agentManager: agents.manager,
        agentStorage: agents.storage,
        providerSnapshotManager: agents.catalog,
        logger,
      }, input);
      await agents.storage.applySnapshot(created.snapshot);
      return created;
    },
    createDirectoryWorkspace: (input) => directory.createScheduleWorkspace(input, "local"),
    createPaseoWorktreeWorkspace: async (input) => ({
      workspace: await directory.createScheduleWorkspace(input, "worktree"),
    }),
    async archiveWorkspace(workspaceId) {
      const result = await directory.archive({
        type: "archive_workspace_request",
        workspaceId,
        requestId: randomUUID(),
      });
      if (result?.type !== "archive_workspace_response") {
        throw new Error(`Could not archive scheduled workspace ${workspaceId}`);
      }
      if (result.payload.error) throw new Error(result.payload.error);
    },
  });
}
