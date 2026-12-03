import { AsyncLocalStorage } from "node:async_hooks";
import { WORKER_BROWSER_COMMANDS } from "@getpaseo/protocol/browser-automation/rpc-schemas";
import { registerBrowserTools } from "../../browser-tools/tools.js";
import type { WorkerBrowserGrants } from "../../browser-tools/worker-grants.js";
import { getParentAgentIdFromLabels, PARENT_AGENT_ID_LABEL } from "@getpaseo/protocol/agent-labels";
import type { ProviderPaseoToolsPolicy } from "@getpaseo/protocol/provider-config";
import type { Logger } from "pino";
import { z } from "zod";
import type { LogicalHost } from "../../logical-hosts.js";
import { workerAdmission } from "../../paseo-admission.js";
import { requireWorkerWorkspacePath } from "../../workspace-automation-gate.js";
import type { AgentManager } from "../agent-manager.js";
import { startCreatedAgentInitialPrompt } from "../agent-prompt.js";
import { isPaseoToolEnabled, resolvePaseoToolPolicy } from "../paseo-tool-policy.js";
import type { PaseoToolCatalog, PaseoToolDefinition, PaseoToolExecutionContext } from "./types.js";

const createInput = z.strictObject({
  title: z.string().trim().min(1).max(120),
  initialPrompt: z.string().trim().min(1).max(16_384),
});
const resultInput = z.strictObject({ agentId: z.string().min(1).max(128) });
const createName = "create_agent";
const browserToolNames = new Set(WORKER_BROWSER_COMMANDS.map((command) => `browser_${command}`));
const browserExecution = new AsyncLocalStorage<{
  authority: NonNullable<PaseoToolExecutionContext["workerAuthority"]>;
  verifyCaller: () => void;
}>();
const resultName = "get_agent_result";

export function createWorkerPaseoToolCatalog(options: {
  agentManager: AgentManager;
  host: LogicalHost;
  browserGrants?: WorkerBrowserGrants;
  callerAgentId?: string;
  paseoToolPolicy?: ProviderPaseoToolsPolicy;
  logger: Logger;
}): PaseoToolCatalog {
  const { agentManager, host, callerAgentId, paseoToolPolicy, logger } = options;
  const tools = new Map<string, PaseoToolDefinition>();
  let creating = false;

  async function authorize(name: string, context: PaseoToolExecutionContext) {
    const { workerAuthority: authority, signal } = context;
    host.signal.throwIfAborted();
    signal?.throwIfAborted();
    if (!authority || authority.host !== host) throw new Error("Worker turn authority required");
    authority.assertAllowed();
    const permission = name === createName ? "workspace.write" : "workspace.read";
    if (!authority.hasPermission(permission)) throw new Error(`Worker tool requires ${permission}`);
    const parent = callerAgentId ? agentManager.getAgent(callerAgentId) : null;
    if (!parent?.workspaceId) {
      throw new Error("Worker orchestration requires a root agent in a registered workspace");
    }
    const workspaceId = parent.workspaceId;
    const cwd = requireWorkerWorkspacePath(await host.workspaces.get(workspaceId));
    const live = agentManager.getAgent(parent.id);
    if (
      !live ||
      live.workspaceId !== workspaceId ||
      live.cwd !== cwd ||
      live.internal ||
      live.lifecycle === "closed" ||
      getParentAgentIdFromLabels(live.labels) ||
      (live.provider !== "codex" && live.provider !== "omp")
    ) {
      throw new Error("Worker parent is no longer in its registered workspace");
    }
    authority.assertAllowed();
    signal?.throwIfAborted();
    const policy = resolvePaseoToolPolicy(live.provider, host.configStore.get().providers);
    if (!isPaseoToolEnabled(policy, name)) {
      throw new Error("Worker tool disabled by provider policy");
    }
    return { authority, parent: live, workspaceId, cwd };
  }

  if (isPaseoToolEnabled(paseoToolPolicy, createName)) {
    tools.set(createName, {
      name: createName,
      description:
        "Start one child in this workspace using your current provider, model, and permission mode. Returns the child ID after dispatch.",
      inputSchema: createInput,
      async handler(input, context) {
        const { title, initialPrompt } = createInput.parse(input);
        if (initialPrompt.startsWith("/")) throw new Error("A child task must be a plain prompt");
        const { authority, parent, cwd, workspaceId } = await authorize(createName, context);
        if (creating) throw new Error("A Worker child is already being created");
        if (
          agentManager
            .listAgents()
            .some(
              (agent) =>
                agent.workspaceId === workspaceId &&
                getParentAgentIdFromLabels(agent.labels) === parent.id &&
                agentManager.hasInFlightRun(agent.id),
            )
        ) {
          throw new Error("Wait for the current Worker child to finish before creating another");
        }
        creating = true;
        try {
          return await authority.track(
            workerAdmission.run(authority, async () => {
              const child = await agentManager.createAgent(
                {
                  provider: parent.provider,
                  cwd,
                  title,
                  model: parent.runtimeInfo?.model ?? parent.config.model,
                  modeId:
                    context.workerChildModeId === undefined
                      ? (parent.currentModeId ?? parent.config.modeId)
                      : (context.workerChildModeId ?? undefined),
                  thinkingOptionId: parent.config.thinkingOptionId,
                  providerOptions: parent.effectiveOptions ?? parent.config.providerOptions,
                  toolPolicy: parent.config.toolPolicy,
                },
                undefined,
                {
                  workspaceId,
                  labels: { [PARENT_AGENT_ID_LABEL]: parent.id },
                  owner: parent.owner,
                  background: parent.background,
                },
              );
              try {
                const current = await authorize(createName, context);
                if (current.workspaceId !== workspaceId || current.cwd !== cwd) {
                  throw new Error("Worker workspace changed before child dispatch");
                }
                const started = await startCreatedAgentInitialPrompt({
                  agentStorage: host.agents,
                  agentManager,
                  agentId: child.id,
                  snapshot: child,
                  prompt: initialPrompt,
                  source: { kind: "agent-message", agentId: parent.id },
                  logger,
                });
                return {
                  content: [],
                  structuredContent: { agentId: child.id, status: started.lifecycle },
                };
              } catch (error) {
                throw new Error(
                  `Worker child ${child.id} was created but its prompt did not start`,
                  {
                    cause: error,
                  },
                );
              }
            }),
          );
        } finally {
          creating = false;
        }
      },
    });
  }

  if (isPaseoToolEnabled(paseoToolPolicy, resultName)) {
    tools.set(resultName, {
      name: resultName,
      description:
        "Read a direct child's current status and latest assistant result from this workspace.",
      inputSchema: resultInput,
      async handler(input, context) {
        const { agentId } = resultInput.parse(input);
        const { authority, parent, cwd, workspaceId } = await authorize(resultName, context);
        const requireChild = async () => {
          const record = await host.agents.get(agentId);
          const child = agentManager.getAgent(agentId);
          const target = child ?? record;
          if (
            !target ||
            record?.archivedAt ||
            target.internal ||
            target.workspaceId !== workspaceId ||
            target.provider !== parent.provider ||
            target.cwd !== cwd ||
            getParentAgentIdFromLabels(target.labels) !== parent.id
          ) {
            throw new Error("Worker child is not available in this workspace");
          }
          return { child, record };
        };
        const { record } = await requireChild();
        const lastMessage = record
          ? await authority.track(
              workerAdmission.run(authority, () =>
                agentManager.readWorkerAssistantResult(
                  record,
                  context.signal
                    ? AbortSignal.any([authority.signal, context.signal])
                    : authority.signal,
                ),
              ),
            )
          : await agentManager.getLastAssistantMessage(agentId);
        const { child } = await requireChild();
        const current = await authorize(resultName, context);
        if (current.workspaceId !== workspaceId || current.cwd !== cwd) {
          throw new Error("Worker workspace changed before child result was read");
        }
        return {
          content: [],
          structuredContent: {
            agentId,
            status: child?.lifecycle ?? "closed",
            awaitingApproval: Boolean(child?.pendingPermissions.size),
            result: lastMessage?.slice(0, 16_384) ?? null,
            truncated: (lastMessage?.length ?? 0) > 16_384,
          },
        };
      },
    });
  }
  const browserGrants = options.browserGrants;
  if (browserGrants && paseoToolPolicy?.workerBrowser === true)
    registerBrowserTools({
      callerAgentId,
      resolveCallerAgent: () =>
        callerAgentId ? (agentManager.getAgent(callerAgentId) ?? null) : null,
      broker: {
        listBrowserHosts: () => [],
        execute: (input) => {
          const execution = browserExecution.getStore();
          if (!execution) throw new Error("Worker browser turn authority required");
          return browserGrants.execute(execution.authority, input, execution.verifyCaller);
        },
      },
      registerTool(name, config, handler) {
        if (!browserToolNames.has(name) || !isPaseoToolEnabled(paseoToolPolicy, name)) return;
        const schema =
          config.inputSchema instanceof z.ZodType
            ? config.inputSchema
            : z.strictObject(config.inputSchema ?? {});
        tools.set(name, {
          ...config,
          name,
          description:
            name === "browser_list_tabs"
              ? "List the local Desktop fixture tab explicitly granted to this Worker workspace."
              : (config.description ?? name),
          async handler(input, context) {
            const { workerAuthority: authority, signal } = context;
            const caller = callerAgentId ? agentManager.getAgent(callerAgentId) : null;
            if (!authority || !caller?.workspaceId || caller.internal) {
              throw new Error(
                "Worker browser requires a foreground agent in a registered workspace",
              );
            }
            const { id, workspaceId, cwd, provider } = caller;
            const verifyCaller = () => {
              signal?.throwIfAborted();
              const current = agentManager.getAgent(id);
              if (
                !current ||
                current.lifecycle === "closed" ||
                current.workspaceId !== workspaceId ||
                current.cwd !== cwd ||
                current.provider !== provider
              ) {
                throw new Error("The Worker agent left its browser workspace");
              }
              const policy = resolvePaseoToolPolicy(provider, host.configStore.get().providers);
              if (policy?.workerBrowser !== true || !isPaseoToolEnabled(policy, name)) {
                throw new Error("Enable Worker browser tools for this provider in Host settings");
              }
            };
            verifyCaller();
            return browserExecution.run({ authority, verifyCaller }, () =>
              handler(schema.parse(input), context),
            );
          },
        });
      },
    });
  return {
    tools,
    getTool: (name) => tools.get(name),
    async executeTool(name, input, context = {}) {
      const tool = tools.get(name);
      if (!tool) throw new Error(`Unknown Worker tool: ${name}`);
      return tool.handler(input, context);
    },
  };
}
