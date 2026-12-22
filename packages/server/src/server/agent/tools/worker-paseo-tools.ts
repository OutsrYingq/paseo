import { AsyncLocalStorage } from "node:async_hooks";
import { AgentActiveTurnBehaviorSchema } from "@getpaseo/protocol/messages";
import { getParentAgentIdFromLabels, PARENT_AGENT_ID_LABEL } from "@getpaseo/protocol/agent-labels";
import type { ProviderPaseoToolsPolicy } from "@getpaseo/protocol/provider-config";
import type { Logger } from "pino";
import { z } from "zod";
import { registerBrowserTools } from "../../browser-tools/tools.js";
import {
  WORKER_BROWSER_COMMANDS,
  type WorkerBrowserGrants,
} from "../../browser-tools/worker-grants.js";
import type { LogicalHost } from "../../logical-hosts.js";
import { workerAdmission } from "../../paseo-admission.js";
import { resolveDaemonToolsFromMutableConfig } from "../../tools-config.js";
import { summarizeAgentActivity } from "../activity-curator.js";
import type { AgentMessageDelivery } from "../agent-messages/delivery.js";
import type { AgentManager } from "../agent-manager.js";
import { startCreatedAgentInitialPrompt } from "../agent-prompt.js";
import { isPaseoToolEnabled, resolvePaseoToolPolicy } from "../paseo-tool-policy.js";
import type { ProviderSnapshotManager } from "../provider-snapshot-manager.js";
import { WorkerAgentPrincipal } from "../worker-agent-principal.js";
import { BUILTIN_TOOL_METADATA, type BuiltInToolName } from "./tool-metadata.js";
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
  const allTools = new Map<string, PaseoToolDefinition>();
  const orchestrationTools = new Map<string, PaseoToolDefinition>();
  const browserTools = new Map<string, PaseoToolDefinition>();
  const emptyTools: ReadonlyMap<string, PaseoToolDefinition> = new Map();
  let creating = false;

  function assertHostToolEnabled(name: string) {
    const config = host.configStore.get();
    const toolsConfig = resolveDaemonToolsFromMutableConfig(config);
    if (!toolsConfig.enabled) {
      throw new Error("Paseo tools are disabled on this Worker Host");
    }
    if (browserToolNames.has(name)) {
      if (!toolsConfig.groups.browser) {
        throw new Error("Browser tools are disabled on this Worker Host");
      }
    } else if (!toolsConfig.groups.orchestration) {
      throw new Error("Orchestration tools are disabled on this Worker Host");
    }
    return config;
  }

  async function authorize(
    name: string,
    context: PaseoToolExecutionContext,
  ): Promise<WorkerAgentPrincipal> {
    let permission: "workspace.read" | "workspace.write" | "daemon.read" = "workspace.read";
    if (name === createName || name === sendName) permission = "workspace.write";
    else if (discoveryTools.has(name)) permission = "daemon.read";
    const principal = await WorkerAgentPrincipal.bind({
      manager: agentManager,
      host,
      authority: context.workerAuthority,
      sourceAgentId: callerAgentId,
      permission,
      signal: context.signal,
    });
    assertProviderToolEnabled(principal.requireLiveSource().provider, name);
    return principal;
  }

  function assertProviderToolEnabled(provider: string, name: string) {
    const policy = resolvePaseoToolPolicy(provider, assertHostToolEnabled(name).providers);
    if (!isPaseoToolEnabled(policy, name)) {
      throw new Error("Worker tool disabled by provider policy");
    }
  }

  function registerOrchestrationTool(tool: PaseoToolDefinition) {
    allTools.set(tool.name, tool);
    orchestrationTools.set(tool.name, tool);
  }

  function registerScoped<T>(
    name: BuiltInToolName,
    description: string,
    inputSchema: z.ZodType<T>,
    handler: (
      input: T,
      binding: WorkerAgentPrincipal,
      context: PaseoToolExecutionContext,
    ) => unknown,
  ) {
    if (!isPaseoToolEnabled(paseoToolPolicy, name)) return;
    registerOrchestrationTool({
      ...BUILTIN_TOOL_METADATA[name],
      name,
      description,
      inputSchema,
      async handler(input, context) {
        const args = inputSchema.parse(input);
        const binding = await authorize(name, context);
        const structuredContent = await workerAdmission.run(binding.authority, () =>
          handler(args, binding, context),
        );
        if (name !== sendName) await revalidate(name, binding, context);
        return { content: [], structuredContent };
      },
    });
  }

  async function revalidate(
    name: string,
    binding: WorkerAgentPrincipal,
    context: PaseoToolExecutionContext,
  ) {
    const source = await binding.revalidate(context.signal);
    assertProviderToolEnabled(source.provider, name);
  }

  if (isPaseoToolEnabled(paseoToolPolicy, createName)) {
    registerOrchestrationTool({
      ...BUILTIN_TOOL_METADATA[createName],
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
        const principal = await authorize(createName, context);
        const { authority, cwd, workspaceId } = principal;
        const parent = principal.requireLiveSource();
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
                await revalidate(createName, principal, context);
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
    registerOrchestrationTool({
      group: "orchestration",
      scope: "agent",
      permission: "workspace.read",
      name: resultName,
      description:
        "Read a direct child's current status and latest assistant result from this workspace.",
      inputSchema: resultInput,
      async handler(input, context) {
        const { agentId } = resultInput.parse(input);
        const binding = await authorize(resultName, context);
        const { authority } = binding;
        const { record } = await binding.requireChild(agentId);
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
        const { child } = await binding.requireChild(agentId);
        await revalidate(resultName, binding, context);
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
    async ({ limit }, binding) => ({ agents: await binding.listChildren(limit) }),
  );
  registerScoped(
    "get_agent_status",
    "Read the status and approval state of a direct child in this Worker workspace.",
    resultInput,
    async ({ agentId }, binding) => {
      const { child } = await binding.requireChild(agentId);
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
      const { child } = await binding.requireChild(agentId);
      if (!child) throw new Error("Use get_agent_result for a closed Worker child");
      return {
        agentId,
        ...summarizeAgentActivity(await agentManager.getTimeline(agentId), limit),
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
      const { child } = await binding.requireChild(agentId);
      if (!child || child.lifecycle === "closed") throw new Error("The Worker child is closed");
      await revalidate(sendName, binding, context);
      const source = binding.requireLiveSource();
      const childCreatedAt = child.createdAt.getTime();
      // A queued send can outlive the source turn. Check both agents before dispatch.
      const validateDispatch = () => {
        const parent = binding.requireLiveSource();
        assertProviderToolEnabled(parent.provider, sendName);
        binding.requireLiveChild(agentId, childCreatedAt);
      };
      context.signal?.throwIfAborted();
      validateDispatch();
      const receipt = await options.agentMessages.enqueue({
        recipientId: agentId,
        text: prompt,
        activeTurnBehavior,
        source: { kind: "agent-message", agentId: source.id },
        beforeDispatch: validateDispatch,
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

  const browserGrants = options.browserGrants;
  if (browserGrants)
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
        const tool: PaseoToolDefinition = {
          ...BUILTIN_TOOL_METADATA[name],
          ...config,
          name,
          description:
            name === "browser_list_tabs"
              ? "List existing Paseo Desktop browser tabs in this Worker workspace."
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
              if (!isPaseoToolEnabled(policy, name)) {
                throw new Error("Browser tools are disabled for this Worker provider");
              }
            };
            verifyCaller();
            return browserExecution.run({ authority, verifyCaller }, () =>
              handler(schema.parse(input), context),
            );
          },
        };
        allTools.set(name, tool);
        browserTools.set(name, tool);
      },
    });

  function enabledDefinitions(): ReadonlyMap<string, PaseoToolDefinition> {
    const toolsConfig = resolveDaemonToolsFromMutableConfig(host.configStore.get());
    if (!toolsConfig.enabled) return emptyTools;
    if (toolsConfig.groups.orchestration && toolsConfig.groups.browser) return allTools;
    if (toolsConfig.groups.orchestration) return orchestrationTools;
    if (toolsConfig.groups.browser) return browserTools;
    return emptyTools;
  }

  return {
    get tools() {
      return enabledDefinitions();
    },
    getTool: (name) => enabledDefinitions().get(name),
    async executeTool(name, input, context = {}) {
      const tool = allTools.get(name);
      if (!tool) throw new Error(`Unknown Worker tool: ${name}`);
      assertHostToolEnabled(name);
      return tool.handler(input, context);
    },
  };
}
