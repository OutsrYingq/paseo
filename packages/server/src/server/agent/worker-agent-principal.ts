import { getParentAgentIdFromLabels } from "@getpaseo/protocol/agent-labels";
import type { DaemonPermission } from "@getpaseo/protocol/messages";
import type { LogicalHost } from "../logical-hosts.js";
import type { WorkerAuthority } from "../paseo-admission.js";
import { requireWorkerWorkspacePath } from "../workspace-automation-gate.js";
import type { AgentManager, ManagedAgent } from "./agent-manager.js";
import type { StoredAgentRecord } from "./agent-storage.js";

function isOrchestrationSource(agent: ManagedAgent): boolean {
  return (
    !agent.internal &&
    agent.lifecycle !== "closed" &&
    !getParentAgentIdFromLabels(agent.labels) &&
    (agent.provider === "codex" || agent.provider === "omp")
  );
}

/** Resource scope for a Worker orchestration call, not a transport authenticator. */
export class WorkerAgentPrincipal {
  private readonly sourceId: string;
  private readonly sourceCreatedAt: number;
  private readonly provider: string;

  private constructor(
    private readonly manager: AgentManager,
    readonly authority: WorkerAuthority,
    source: ManagedAgent,
    readonly workspaceId: string,
    readonly cwd: string,
  ) {
    this.sourceId = source.id;
    this.sourceCreatedAt = source.createdAt.getTime();
    this.provider = source.provider;
  }

  // Only a trusted ingress can supply sourceAgentId: the native catalog gets it
  // from AgentManager's launch, never from a tool argument or a CLI hint.
  static async bind(input: {
    manager: AgentManager;
    host: LogicalHost;
    authority?: WorkerAuthority;
    sourceAgentId?: string;
    permission: DaemonPermission;
    signal?: AbortSignal;
  }): Promise<WorkerAgentPrincipal> {
    const { manager, host, authority, sourceAgentId, permission, signal } = input;
    host.signal.throwIfAborted();
    signal?.throwIfAborted();
    if (!authority || authority.host !== host) throw new Error("Worker turn authority required");
    authority.assertAllowed();
    if (!authority.hasPermission(permission)) throw new Error(`Worker tool requires ${permission}`);
    const source = sourceAgentId ? manager.getAgent(sourceAgentId) : null;
    if (!source?.workspaceId) {
      throw new Error("Worker orchestration requires a root agent in a registered workspace");
    }
    const scope = new WorkerAgentPrincipal(
      manager,
      authority,
      source,
      source.workspaceId,
      source.cwd,
    );
    await scope.revalidate(signal);
    return scope;
  }

  async revalidate(signal?: AbortSignal): Promise<ManagedAgent> {
    this.authority.assertAllowed();
    signal?.throwIfAborted();
    const cwd = requireWorkerWorkspacePath(
      await this.authority.host.workspaces.get(this.workspaceId),
    );
    signal?.throwIfAborted();
    if (cwd !== this.cwd) throw new Error("Worker workspace changed during the tool call");
    return this.requireLiveSource();
  }

  requireLiveSource(): ManagedAgent {
    this.authority.assertAllowed();
    const source = this.manager.getAgent(this.sourceId);
    if (
      !source ||
      source.createdAt.getTime() !== this.sourceCreatedAt ||
      source.workspaceId !== this.workspaceId ||
      source.cwd !== this.cwd ||
      source.provider !== this.provider ||
      !isOrchestrationSource(source)
    ) {
      throw new Error("Worker parent is no longer in its registered workspace");
    }
    return source;
  }

  private isDirectChild(target: ManagedAgent | StoredAgentRecord): boolean {
    return (
      !target.internal &&
      target.workspaceId === this.workspaceId &&
      target.provider === this.provider &&
      target.cwd === this.cwd &&
      getParentAgentIdFromLabels(target.labels) === this.sourceId
    );
  }

  async requireChild(agentId: string) {
    const record = await this.authority.host.agents.get(agentId);
    const child = this.manager.getAgent(agentId);
    const target = child ?? record;
    this.requireLiveSource();
    if (!target || record?.archivedAt || !this.isDirectChild(target)) {
      throw new Error("Worker child is not available in this workspace");
    }
    return { child, record };
  }

  requireLiveChild(agentId: string, createdAt: number): void {
    const child = this.manager.getAgent(agentId);
    if (
      !child ||
      child.createdAt.getTime() !== createdAt ||
      child.lifecycle === "closed" ||
      !this.isDirectChild(child)
    ) {
      throw new Error("Worker child is not available in this workspace");
    }
  }

  async listChildren(limit: number) {
    const records = await this.authority.host.agents.listByWorkspaces([this.workspaceId]);
    this.requireLiveSource();
    const agents = [];
    for (const record of records) {
      const live = this.manager.getAgent(record.id);
      if (!this.isDirectChild(live ?? record)) continue;
      agents.push({
        id: record.id,
        title: live?.config.title ?? record.title,
        status: live?.lifecycle ?? "closed",
        workspaceId: this.workspaceId,
      });
      if (agents.length === limit) break;
    }
    return agents;
  }
}
