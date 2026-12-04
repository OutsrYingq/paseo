import { AsyncLocalStorage } from "node:async_hooks";
import { AgentActiveTurnBehaviorSchema } from "@getpaseo/protocol/messages";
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
import { summarizeAgentActivity } from "../activity-curator.js";
import type { AgentMessageDelivery } from "../agent-messages/delivery.js";
import type { AgentManager, ManagedAgent } from "../agent-manager.js";
import type { StoredAgentRecord } from "../agent-storage.js";
import { startCreatedAgentInitialPrompt } from "../agent-prompt.js";
import { isPaseoToolEnabled, resolvePaseoToolPolicy } from "../paseo-tool-policy.js";
import type { ProviderSnapshotManager } from "../provider-snapshot-manager.js";
import type { PaseoToolCatalog, PaseoToolDefinition, PaseoToolExecutionContext } from "./types.js";

const createInput = z.strictObject({
  title: z.string().trim().min(1).max(120),
  initialPrompt: z.string().trim().min(1).max(16_384),
  provider: z.string().optional(),
  workspaceId: z.string().optional(),
  notifyOnFinish: z.literal(false).optional(),
});
const resultInput = z.strictObject({ agentId: z.string().min(1).max(128) });
const createName = "create_agent";
const browserToolNames = new Set(WORKER_BROWSER_COMMANDS.map((command) => `browser_${command}`));
const browserExecution = new AsyncLocalStorage<{
  authority: NonNullable<PaseoToolExecutionContext["workerAuthority"]>;
  verifyCaller: () => void;
}>();
const resultName = "get_agent_result";
const sendName = "send_agent_prompt";
const discoveryTools = new Set([
  "list_profiles",
  "list_providers",
  "list_models",
  "inspect_provider",
]);

interface WorkerToolBinding {
  authority: NonNullable<PaseoToolExecutionContext["workerAuthority"]>;
  parent: ManagedAgent;
  workspaceId: string;
  cwd: string;
}

export function createWorkerPaseoToolCatalog(options: {
  agentManager: AgentManager;
  agentMessages: AgentMessageDelivery;
  providerSnapshotManager: ProviderSnapshotManager;
  host: LogicalHost;
  browserGrants?: WorkerBrowserGrants;
  callerAgentId?: string;
  paseoToolPolicy?: ProviderPaseoToolsPolicy;
  logger: Logger;
}): PaseoToolCatalog {
  const { agentManager, host, callerAgentId, paseoToolPolicy, logger } = options;
  const tools = new Map<string, PaseoToolDefinition>();
  const workspaceTools = new Map<string, PaseoToolDefinition>();
  const emptyTools: ReadonlyMap<string, PaseoToolDefinition> = new Map();
  let creating = false;

  function assertHostToolEnabled(name: string) {
    const config = host.configStore.get();
    if (!config.mcp.injectIntoAgents)
      throw new Error("Paseo tools are disabled on this Worker Host");
    if (browserToolNames.has(name) && !config.browserTools.enabled) {
      throw new Error("Browser tools are disabled on this Worker Host");
    }
    return config;
  }

  async function authorize(
    name: string,
    context: PaseoToolExecutionContext,
  ): Promise<WorkerToolBinding> {
    const { workerAuthority: authority, signal } = context;
    host.signal.throwIfAborted();
    signal?.throwIfAborted();
    if (!authority || authority.host !== host) throw new Error("Worker turn authority required");
    authority.assertAllowed();
    let permission: "workspace.read" | "workspace.write" | "daemon.read" = "workspace.read";
    if (name === createName || name === sendName) permission = "workspace.write";
    else if (discoveryTools.has(name)) permission = "daemon.read";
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
    assertProviderToolEnabled(live.provider, name);
    return { authority, parent: live, workspaceId, cwd };
  }

  function assertProviderToolEnabled(provider: string, name: string) {
    const policy = resolvePaseoToolPolicy(provider, assertHostToolEnabled(name).providers);
    if (!isPaseoToolEnabled(policy, name)) {
      throw new Error("Worker tool disabled by provider policy");
    }
  }

  function isDirectChild(target: ManagedAgent | StoredAgentRecord, binding: WorkerToolBinding) {
    return (
      !target.internal &&
      target.workspaceId === binding.workspaceId &&
      target.provider === binding.parent.provider &&
      target.cwd === binding.cwd &&
      getParentAgentIdFromLabels(target.labels) === binding.parent.id
    );
  }

  async function requireChild(agentId: string, binding: WorkerToolBinding) {
    const record = await host.agents.get(agentId);
    const child = agentManager.getAgent(agentId);
    const target = child ?? record;
    if (!target || record?.archivedAt || !isDirectChild(target, binding)) {
      throw new Error("Worker child is not available in this workspace");
    }
    return { child, record };
  }

  function registerScoped<T>(
    name: string,
    description: string,
    inputSchema: z.ZodType<T>,
    handler: (input: T, binding: WorkerToolBinding, context: PaseoToolExecutionContext) => unknown,
  ) {
    if (!isPaseoToolEnabled(paseoToolPolicy, name)) return;
    tools.set(name, {
      name,
      description,
      inputSchema,
      async handler(input, context) {
        const args = inputSchema.parse(input);
        const binding = await authorize(name, context);
        const structuredContent = await workerAdmission.run(binding.authority, () =>
          handler(args, binding, context),
        );
        if (name !== sendName) await assertSameWorkspace(name, binding, context);
        return { content: [], structuredContent };
      },
    });
  }

  async function assertSameWorkspace(
    name: string,
    binding: WorkerToolBinding,
    context: PaseoToolExecutionContext,
  ) {
    const current = await authorize(name, context);
    if (current.workspaceId !== binding.workspaceId || current.cwd !== binding.cwd) {
      throw new Error("Worker workspace changed during the tool call");
    }
  }

  if (isPaseoToolEnabled(paseoToolPolicy, createName)) {
    tools.set(createName, {
      name: createName,
      description:
        "Start one child in this workspace using your current provider, model, and permission mode. Returns the child ID after dispatch.",
      inputSchema: createInput,
      async handler(input, context) {
        const {
          title,
          initialPrompt,
          provider,
          workspaceId: requestedWorkspaceId,
        } = createInput.parse(input);
        if (initialPrompt.startsWith("/")) throw new Error("A child task must be a plain prompt");
        const { authority, parent, cwd, workspaceId } = await authorize(createName, context);
        if (requestedWorkspaceId !== undefined && requestedWorkspaceId !== workspaceId) {
          throw new Error("A Worker child must run in the caller's workspace");
        }
        const model = parent.runtimeInfo?.model ?? parent.config.model;
        if (
          provider !== undefined &&
          provider !== parent.provider &&
          (!model || provider !== `${parent.provider}/${model}`)
        ) {
          throw new Error("A Worker child must use the caller's provider and model");
        }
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
                  model,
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
                  structuredContent: { agentId: child.id, workspaceId, status: started.lifecycle },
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
        const binding = await authorize(resultName, context);
        const { authority, cwd, workspaceId } = binding;
        const { record } = await requireChild(agentId, binding);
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
        const { child } = await requireChild(agentId, binding);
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

  registerScoped(
    "list_agents",
    "List direct children in your current Worker workspace.",
    z.strictObject({ limit: z.number().int().min(1).max(200).default(50) }),
    async ({ limit }, binding) => {
      const records = await host.agents.listByWorkspaces([binding.workspaceId]);
      const agents = [];
      for (const record of records) {
        const live = agentManager.getAgent(record.id);
        if (!isDirectChild(live ?? record, binding)) continue;
        agents.push({
          id: record.id,
          title: live?.config.title ?? record.title,
          status: live?.lifecycle ?? "closed",
          workspaceId: binding.workspaceId,
        });
        if (agents.length === limit) break;
      }
      return { agents };
    },
  );
  registerScoped(
    "get_agent_status",
    "Read the status and approval state of a direct child in this Worker workspace.",
    resultInput,
    async ({ agentId }, binding) => {
      const { child } = await requireChild(agentId, binding);
      const status = child?.lifecycle ?? "closed";
      return {
        status,
        snapshot: {
          id: agentId,
          status,
          awaitingApproval: Boolean(child?.pendingPermissions.size),
        },
      };
    },
  );
  registerScoped(
    "get_agent_activity",
    "Summarize a live direct child's recent activity. Use get_agent_result for a closed child.",
    resultInput.extend({ limit: z.number().int().min(1).max(20).default(10) }),
    async ({ agentId, limit }, binding) => {
      const { child } = await requireChild(agentId, binding);
      if (!child) throw new Error("Use get_agent_result for a closed Worker child");
      return {
        agentId,
        ...summarizeAgentActivity(agentManager.getTimeline(agentId), limit),
        currentModeId: child.currentModeId ?? null,
      };
    },
  );
  registerScoped(
    sendName,
    "Send a plain follow-up to a live direct child. Defaults to queue. Finish notices are unavailable.",
    resultInput.extend({
      prompt: z.string().trim().min(1).max(16_384),
      activeTurnBehavior: AgentActiveTurnBehaviorSchema.optional(),
      notifyOnFinish: z.literal(false).optional(),
    }),
    async ({ agentId, prompt, activeTurnBehavior }, binding, context) => {
      if (prompt.startsWith("/")) throw new Error("A child task must be a plain prompt");
      const { child } = await requireChild(agentId, binding);
      if (!child || child.lifecycle === "closed") throw new Error("The Worker child is closed");
      await assertSameWorkspace(sendName, binding, context);
      const validateDispatch = () => {
        binding.authority.assertAllowed();
        const parent = agentManager.getAgent(binding.parent.id);
        if (
          !parent ||
          parent.createdAt.getTime() !== binding.parent.createdAt.getTime() ||
          parent.lifecycle === "closed" ||
          parent.workspaceId !== binding.workspaceId ||
          parent.cwd !== binding.cwd ||
          getParentAgentIdFromLabels(parent.labels)
        ) {
          throw new Error("Worker caller is no longer in this workspace");
        }
        assertProviderToolEnabled(binding.parent.provider, sendName);
        const current = agentManager.getAgent(agentId);
        if (
          !current ||
          current.createdAt.getTime() !== child.createdAt.getTime() ||
          current.lifecycle === "closed" ||
          !isDirectChild(current, binding)
        ) {
          throw new Error("Worker child is not available in this workspace");
        }
      };
      context.signal?.throwIfAborted();
      validateDispatch();
      const receipt = options.agentMessages.enqueue({
        recipientId: agentId,
        prompt,
        activeTurnBehavior,
        source: { kind: "agent-message", agentId: binding.parent.id },
        beforeDispatch: validateDispatch,
        validateDispatch,
      });
      return {
        success: true,
        deliveryStatus: receipt.status,
        messageId: receipt.messageId,
        activeTurnBehavior: receipt.activeTurnBehavior,
        status: child.lifecycle,
        guidance: receipt.guidance,
      };
    },
  );
  const emptyInput = z.strictObject({});
  registerScoped("list_profiles", "List Host agent profiles and their notes.", emptyInput, () => ({
    profiles: host.configStore.get().agentProfiles ?? [],
  }));
  registerScoped(
    "list_providers",
    "List installed Worker providers.",
    emptyInput,
    async (_, { cwd }) => ({
      providers: (await options.providerSnapshotManager.listProviders({ cwd, wait: true })).map(
        (entry) => ({
          id: entry.provider,
          label: entry.label ?? entry.provider,
          enabled: entry.enabled,
          status: entry.status === "ready" ? "available" : entry.status,
          modes: entry.modes ?? [],
        }),
      ),
    }),
  );
  registerScoped(
    "list_models",
    "List models for an installed Worker provider.",
    z.strictObject({ provider: z.string() }),
    async ({ provider }, { cwd }) => ({
      provider,
      models: await options.providerSnapshotManager.listModels({ provider, cwd, wait: true }),
    }),
  );
  registerScoped(
    "inspect_provider",
    "Inspect an installed Worker provider's availability and modes for this workspace.",
    z.strictObject({ provider: z.string() }),
    async ({ provider }, { cwd }) => {
      const entry = await options.providerSnapshotManager.getProvider({
        provider,
        cwd,
        wait: true,
      });
      return {
        provider,
        label: entry.label,
        enabled: entry.enabled,
        status: entry.status,
        modes: entry.modes ?? [],
      };
    },
  );

  for (const [name, tool] of tools) workspaceTools.set(name, tool);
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
              const policy = resolvePaseoToolPolicy(
                provider,
                assertHostToolEnabled(name).providers,
              );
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
  function enabledDefinitions() {
    const config = host.configStore.get();
    if (!config.mcp.injectIntoAgents) return emptyTools;
    return config.browserTools.enabled ? tools : workspaceTools;
  }

  return {
    get tools() {
      return enabledDefinitions();
    },
    getTool: (name) => enabledDefinitions().get(name),
    async executeTool(name, input, context = {}) {
      const tool = tools.get(name);
      if (!tool) throw new Error(`Unknown Worker tool: ${name}`);
      assertHostToolEnabled(name);
      return tool.handler(input, context);
    },
  };
}
