import { randomUUID } from "node:crypto";
import { EventEmitter } from "node:events";
import type { DaemonPermission, SessionOutboundMessage, WorkspaceCreateRequest } from "@getpaseo/protocol/messages";
import type { Logger } from "pino";
import { createAgentCommand } from "../agent/create-agent/create.js";
import { DaemonExecutions } from "../hub/daemon-executions.js";
import { HubExecutionController } from "../hub/execution-controller.js";
import type { openCentralAgents } from "./central-agents.js";
import type { createCentralDirectory } from "./central-directory.js";
import { WorkerOperationError } from "./execution-protocol.js";
import type { WorkerLease } from "./leases.js";
import { HUB_MAX_TEXT_BYTES, type RemoteHubEvent, type RemoteHubManagementRequest } from "./remote-hub-protocol.js";
import type { WorkerConnection } from "./worker-connection.js";

export interface CentralSessionSocket {
  readonly readyState: number;
  readonly bufferedAmount: number;
  on(event: "error", listener: (error: Error) => void): unknown;
  on(event: "message", listener: (text: { toString(): string }, binary: boolean) => void): unknown;
  once(event: "close", listener: () => void): unknown;
  send(frame: string | Uint8Array, callback: (error?: Error) => void): void;
  close(code?: number, reason?: string): void;
  terminate(): void;
  pause?(): void;
  resume?(): void;
}

type HubOpened = Extract<RemoteHubEvent, { type: "hubOpened" }>;

export interface HubSessionAdmission {
  lease: WorkerLease;
  permissions: readonly DaemonPermission[];
  daemonId: string;
  sessionProtocol: HubOpened["sessionProtocol"];
}

class HubSessionSocket extends EventEmitter implements CentralSessionSocket {
  readyState = 1;
  bufferedAmount = 0;
  readonly lifetime = new AbortController();

  constructor(
    readonly identity: HubOpened,
    private readonly connection: WorkerConnection,
  ) {
    super();
  }

  send(frame: string | Uint8Array, callback: (error?: Error) => void) {
    if (typeof frame !== "string" || this.readyState !== 1) {
      callback(new WorkerOperationError("worker_hub_text_required"));
      return;
    }
    const bytes = Buffer.byteLength(frame);
    if (bytes + this.bufferedAmount > HUB_MAX_TEXT_BYTES) {
      callback(new WorkerOperationError("worker_hub_backpressure"));
      return;
    }
    const { epoch, socketId } = this.identity;
    this.bufferedAmount += bytes;
    void this.connection.call({ kind: "hubSend", epoch, socketId, text: frame }).then(
      () => { this.bufferedAmount -= bytes; callback(); },
      (error: Error) => { this.bufferedAmount -= bytes; callback(error); },
    );
  }

  receive(text: string) {
    if (this.readyState === 1) this.emit("message", text, false);
  }

  end() {
    if (this.readyState !== 1) return false;
    this.readyState = 3;
    this.lifetime.abort();
    this.emit("close");
    return true;
  }

  close() {
    if (!this.end() || this.connection.signal.aborted) return;
    const { epoch, socketId } = this.identity;
    void this.connection.call({ kind: "hubClose", epoch, socketId }).catch(() => {
      // The socket or its execution channel may already be closed on the resident.
    });
  }

  terminate() { this.close(); }
}

interface Activation {
  epoch: string;
  lease: WorkerLease;
  signal: AbortSignal;
  socket?: HubSessionSocket;
}

export function createCentralHub(
  connection: WorkerConnection,
  accept: (socket: CentralSessionSocket, admission: HubSessionAdmission) => void,
  logger: Logger,
) {
  let activation: Activation | undefined;
  async function stop(current: Activation) {
    if (activation !== current) return;
    activation = undefined;
    current.socket?.end();
    if (!connection.signal.aborted) {
      await connection.call({ kind: "hubStop", epoch: current.epoch });
    }
  }
  return {
    async start(lease: WorkerLease, authorization: AbortSignal) {
      const signal = AbortSignal.any([authorization, connection.signal]);
      signal.throwIfAborted();
      if (activation) throw new WorkerOperationError("worker_hub_active");
      const current = { epoch: randomUUID(), lease, signal };
      activation = current;
      const teardown = () => {
        void stop(current).catch((err) => {
          logger.warn({ err }, "Could not stop worker Hub connection");
          connection.close();
        });
      };
      signal.addEventListener("abort", teardown, { once: true });
      try {
        await connection.call({ kind: "hubStart", hostname: lease.grant.hostname, epoch: current.epoch });
        signal.throwIfAborted();
      } catch (error) {
        signal.removeEventListener("abort", teardown);
        await stop(current);
        throw error;
      }
    },
    manage(request: RemoteHubManagementRequest) {
      const current = activation;
      if (!current || current.signal.aborted || current.lease.grant.expiresAt <= Date.now()) {
        throw new WorkerOperationError("worker_hub_unavailable");
      }
      return connection.call({ kind: "hubManage", epoch: current.epoch, request });
    },
    deliver(event: RemoteHubEvent) {
      const current = activation;
      if (!current || current.signal.aborted || event.epoch !== current.epoch ||
          current.lease.grant.expiresAt <= Date.now()) return;
      if (event.type === "hubOpened") {
        current.socket?.end();
        const socket = new HubSessionSocket(event, connection);
        current.socket = socket;
        const signal = AbortSignal.any([current.signal, socket.lifetime.signal]);
        const lease: WorkerLease = {
          get grant() { return current.lease.grant; },
          execution: current.lease.execution,
          signal,
        };
        accept(socket, {
          lease,
          permissions: event.permissions.includes("hub.execute") ? ["hub.execute"] : [],
          daemonId: event.daemonId,
          sessionProtocol: event.sessionProtocol,
        });
        return;
      }
      const socket = current.socket;
      if (!socket) return;
      if (event.type === "hubPermissions") {
        if (event.principalId === socket.identity.principalId &&
            event.permissions.includes("hub.execute") !== socket.identity.permissions.includes("hub.execute")) {
          socket.close();
        }
        return;
      }
      if (event.socketId !== socket.identity.socketId) return;
      if (event.type === "hubMessage") socket.receive(event.text);
      else socket.end();
    },
  };
}

export function createCentralHubExecutions(options: {
  daemonId: string;
  agents: Pick<Awaited<ReturnType<typeof openCentralAgents>>, "manager" | "storage" | "catalog" | "cancelAgent">;
  directory: Pick<ReturnType<typeof createCentralDirectory>, "archive" | "createAutomationWorkspace">;
  send(message: SessionOutboundMessage): void;
  logger: Logger;
}) {
  const { daemonId, agents, directory, send, logger } = options;
  async function archiveWorkspace(workspaceId: string, requestId: string) {
    const result = await directory.archive({ type: "archive_workspace_request", workspaceId, requestId });
    if (result?.type !== "archive_workspace_response" || result.payload.error) {
      throw new Error(result?.type === "archive_workspace_response"
        ? result.payload.error ?? "Workspace archive failed"
        : "Workspace archive failed");
    }
  }
  const executions = new DaemonExecutions({
    daemonId,
    agentManager: agents.manager,
    agentStorage: agents.storage,
    interruptAgent: agents.cancelAgent,
    archiveWorkspace,
    createAgent: (input) => createAgentCommand({
      agentManager: agents.manager,
      agentStorage: agents.storage,
      providerSnapshotManager: agents.catalog,
      logger,
    }, input),
    async prepareWorkspace({ cwd, prompt, worktree }) {
      let source: WorkspaceCreateRequest["source"];
      switch (worktree?.mode) {
        case "branch-off":
          source = { kind: "worktree", cwd, action: "branch-off", baseBranch: worktree.base,
            branchName: worktree.newBranch, worktreeSlug: worktree.newBranch };
          break;
        case "checkout-branch":
          source = { kind: "worktree", cwd, action: "checkout", refName: worktree.branch };
          break;
        case "checkout-pr":
          source = { kind: "worktree", cwd, action: "checkout", githubPrNumber: worktree.prNumber };
          break;
        default:
          source = { kind: "directory", path: cwd };
      }
      const workspace = await directory.createAutomationWorkspace({ cwd, firstAgentContext: { prompt } }, source);
      return {
        workspaceId: workspace.workspaceId,
        cwd: workspace.cwd,
        cleanup: worktree ? () => archiveWorkspace(workspace.workspaceId, randomUUID()) : undefined,
      };
    },
  });
  const controller = new HubExecutionController({
    agents: executions,
    validateAgentConfiguration: (input) => agents.catalog.validateAgentConfiguration(input),
    send,
  });
  return {
    controller,
    async close() {
      await Promise.all([executions.invalidateAuthority(), controller.cleanup()]);
    },
  };
}
