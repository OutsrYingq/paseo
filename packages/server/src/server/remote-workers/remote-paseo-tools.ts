import { randomUUID } from "node:crypto";
import { posix, win32 } from "node:path";
import { WorkspaceCreateRequestSchema, type WorkspaceCreateRequest } from "@getpaseo/protocol/messages";
import { z } from "zod";
import type { PersistedWorkspaceRecord } from "../workspace-registry.js";
import { assertWorkspaceAutomationAllowed } from "../workspace-automation-gate.js";
import { isPaseoToolEnabled } from "../agent/paseo-tool-policy.js";
import { createPaseoToolCatalog, type PaseoToolHostDependencies } from "../agent/tools/paseo-tools.js";
import { serializePaseoToolInputParameters } from "../agent/tools/paseo-tool-serialization.js";
import {
  PaseoToolInputError,
  type PaseoToolCatalogFactory,
  type PaseoToolDefinition,
  type PaseoToolExecutionContext,
} from "../agent/tools/types.js";
import type {
  RemotePaseoToolDefinition,
  RemotePaseoToolsEvent,
  RemotePaseoToolsResult,
} from "./remote-paseo-tools-protocol.js";
const agentTools: Record<string, true> = {
  get_agent_status: true,
  get_agent_activity: true,
  list_agents: true,
  cancel_agent: true,
  archive_agent: true,
  kill_agent: true,
  update_agent: true,
  set_agent_mode: true,
  list_providers: true,
  list_models: true,
  inspect_provider: true,
  list_hosts: true,
};
const scriptTools: Record<string, true> = {
  list_workspace_scripts: true,
  start_workspace_script: true,
  stop_workspace_script: true,
};

const workspaceInput = z.object({
  isolation: z.enum(["local", "worktree"]),
  path: z.string().optional(),
  projectId: z.string().optional(),
  title: z.string().trim().min(1).optional(),
  background: z.boolean().optional(),
  mode: z.enum(["branch-off", "checkout-branch", "checkout-pr"]).optional(),
  worktreeSlug: z.string().trim().min(1).optional(),
  branchName: z.string().trim().min(1).optional(),
  baseBranch: z.string().trim().min(1).optional(),
  branch: z.string().trim().min(1).optional(),
  prNumber: z.number().int().positive().optional(),
  forge: z.string().trim().min(1).optional(),
});

function workspaceRequest(input: unknown, caller: { cwd: string; background?: boolean }): WorkspaceCreateRequest {
  const { isolation, path, projectId, title, background, mode, worktreeSlug, branchName, baseBranch, branch, prNumber, forge } =
    workspaceInput.parse(input);
  const pathApi = posix.isAbsolute(caller.cwd) ? posix : win32;
  const cwd = pathApi.resolve(caller.cwd, path?.trim() || ".");
  function rejectOptions(...values: unknown[]) {
    if (values.some((value) => value !== undefined)) {
      throw new PaseoToolInputError("Workspace options do not match the selected isolation and mode");
    }
  }
  let source: WorkspaceCreateRequest["source"];
  if (isolation === "local") {
    rejectOptions(mode, worktreeSlug, branchName, baseBranch, branch, prNumber, forge);
    source = { kind: "directory", path: cwd, projectId };
  } else {
    const checkout = { kind: "worktree" as const, cwd: path || !projectId ? cwd : undefined, projectId, worktreeSlug };
    switch (mode ?? "branch-off") {
      case "branch-off":
        rejectOptions(branch, prNumber, forge);
        source = { ...checkout, action: "branch-off", branchName, refName: baseBranch };
        break;
      case "checkout-branch":
        rejectOptions(branchName, baseBranch, prNumber, forge);
        if (!branch) throw new PaseoToolInputError("branch is required for checkout-branch mode");
        source = { ...checkout, action: "checkout", refName: branch };
        break;
      case "checkout-pr":
        rejectOptions(branchName, baseBranch, branch);
        if (prNumber === undefined) throw new PaseoToolInputError("prNumber is required for checkout-pr mode");
        source = { ...checkout, action: "checkout", checkoutSource: { kind: "change_request", number: prNumber, forge } };
        break;
    }
  }
  return WorkspaceCreateRequestSchema.parse({
    type: "workspace.create.request",
    requestId: randomUUID(),
    title,
    background: background ?? caller.background,
    source,
  });
}
// Directory/process mutation and approval tools need their own scoped adapters.
function isSupported(name: string, deps: PaseoToolHostDependencies): boolean {
  if (Object.hasOwn(agentTools, name)) return true;
  if (name === "list_workspaces") return !!deps.workspaceRegistry;
  if (name === "create_agent") {
    return !!deps.workspaceRegistry && !!deps.listActiveWorkspaces && !!deps.finishSubscriptions;
  }
  if (name === "send_agent_prompt") return !!deps.agentMessages && !!deps.finishSubscriptions;
  return !!deps.workspaceScripts && Object.hasOwn(scriptTools, name);
}

export function createRemotePaseoTools(options: {
  dependencies(agentId: string): PaseoToolHostDependencies | Promise<PaseoToolHostDependencies>;
  authorize(agentId: string): AbortSignal | undefined;
  createWorkspace?(request: WorkspaceCreateRequest, signal: AbortSignal): Promise<PersistedWorkspaceRecord>;
}) {
  function requireGrant(agentId: string): AbortSignal {
    const grant = options.authorize(agentId);
    if (!grant || grant.aborted) throw new PaseoToolInputError("Paseo orchestration is not authorized");
    return grant;
  }

  async function resolve(agentId: string, grant: AbortSignal) {
    const deps = await options.dependencies(agentId);
    if (requireGrant(agentId) !== grant) throw new PaseoToolInputError("Paseo orchestration grant changed");
    const caller = deps.agentManager.getAgent(agentId);
    const serverId = deps.serverId;
    if (caller?.internal || !serverId) {
      throw new PaseoToolInputError("Paseo orchestration caller is unavailable");
    }
    const catalog = createPaseoToolCatalog({
      ...deps,
      hosts: () => ({
        async directory() {
          return { self: { serverId, label: serverId }, hosts: [] };
        },
        async use() {
          throw new PaseoToolInputError("Cross-Host Paseo orchestration is not allowed");
        },
      }),
      callerAgentId: agentId,
      enableVoiceTools: false,
      voiceOnly: false,
      browserToolsEnabled: false,
    });
    const tools = new Map<string, PaseoToolDefinition>();
    for (const [name, definition] of catalog.tools) {
      if (name === "create_workspace" ? !options.createWorkspace : !isSupported(name, deps)) continue;
      tools.set(name, definition);
    }
    return { deps, catalog, tools };
  }

  async function invoke(agentId: string, grant: AbortSignal, name: string, input: unknown, context: PaseoToolExecutionContext = {}) {
    const signal = context.signal ? AbortSignal.any([grant, context.signal]) : grant;
    signal.throwIfAborted();
    const { deps, catalog, tools } = await resolve(agentId, grant);
    const caller = deps.agentManager.getAgent(agentId);
    if (!caller || caller.internal) throw new PaseoToolInputError("Paseo orchestration caller is unavailable");
    if (input && typeof input === "object") {
      if ("serverId" in input && input.serverId !== undefined && input.serverId !== deps.serverId) {
        throw new PaseoToolInputError("Cross-Host Paseo orchestration is not allowed");
      }
      if (name === "create_agent" && ("relationship" in input || "workspace" in input || "cwd" in input)) {
        throw new PaseoToolInputError("Use workspaceId to launch a child in an existing Host workspace");
      }
      if ("agentId" in input && typeof input.agentId === "string") {
        const target = deps.agentManager.getAgent(input.agentId) ?? await deps.agentStorage.get(input.agentId);
        if (!target || target.internal) throw new PaseoToolInputError("Paseo orchestration target is unavailable");
      }
    }
    if (!tools.has(name)) throw new PaseoToolInputError(`Paseo tool unavailable: ${name}`);
    if (name === "create_agent") {
      const requestedWorkspace = input && typeof input === "object" && "workspaceId" in input
        ? input.workspaceId
        : undefined;
      const workspaceId = typeof requestedWorkspace === "string" ? requestedWorkspace : caller.workspaceId;
      const workspace = workspaceId ? await deps.workspaceRegistry?.get(workspaceId) : undefined;
      if (!workspace || workspace.archivedAt) {
        throw new PaseoToolInputError("Child agents require an active Host workspace");
      }
      assertWorkspaceAutomationAllowed(workspace.untrustedSource);
    }
    signal.throwIfAborted();
    if (requireGrant(agentId) !== grant) throw new PaseoToolInputError("Paseo orchestration grant changed");
    if (name === "create_workspace" && options.createWorkspace) {
      const workspace = await options.createWorkspace(workspaceRequest(input, caller), signal);
      signal.throwIfAborted();
      return {
        content: [],
        structuredContent: {
          workspaceId: workspace.workspaceId,
          projectId: workspace.projectId,
          cwd: workspace.cwd,
          isolation: workspace.kind === "worktree" ? "worktree" : "local",
          kind: workspace.kind,
          title: workspace.title,
          background: workspace.background,
          parentWorkspaceId: workspace.parentWorkspaceId,
        },
      };
    }
    const result = await catalog.executeTool(name, input, { ...context, signal });
    signal.throwIfAborted();
    return result;
  }

  const catalog: PaseoToolCatalogFactory = async ({ callerAgentId, paseoToolPolicy, voiceOnly }) => {
    const grant = callerAgentId && !voiceOnly ? options.authorize(callerAgentId) : undefined;
    const tools = new Map<string, PaseoToolDefinition>();
    if (callerAgentId && grant && !grant.aborted) {
      for (const [name, definition] of (await resolve(callerAgentId, grant)).tools) {
        if (!isPaseoToolEnabled(paseoToolPolicy, name)) continue;
        tools.set(name, {
          ...definition,
          handler: (input, context) => invoke(callerAgentId, grant, name, input, context),
        });
      }
    }
    return {
      tools,
      getTool: (name) => tools.get(name),
      executeTool(name, input, context = {}) {
        const tool = tools.get(name);
        if (!tool) throw new PaseoToolInputError(`Paseo tool unavailable: ${name}`);
        return tool.handler(input, context);
      },
    };
  };

  return {
    async manifest(agentId: string): Promise<RemotePaseoToolDefinition[]> {
      const grant = options.authorize(agentId);
      if (!grant || grant.aborted) return [];
      const { tools } = await resolve(agentId, grant);
      return [...tools.values()].map((tool) => ({
        name: tool.name,
        title: tool.title,
        description: tool.description,
        inputSchema: serializePaseoToolInputParameters(tool),
      }));
    },
    async execute({ agentId, tool, input }: RemotePaseoToolsEvent): Promise<RemotePaseoToolsResult> {
      try {
        return { ok: true, result: await invoke(agentId, requireGrant(agentId), tool, input) };
      } catch (error) {
        return { ok: false, error: error instanceof Error ? error.message : "Paseo tool failed" };
      }
    },
    catalog,
  };
}
