import { createHash, randomUUID } from "node:crypto";
import type { Logger } from "pino";
import { WebSocket } from "ws";
import { loadOrCreateDaemonKeyPair } from "../daemon-keypair.js";
import { HubRelationshipController } from "../hub/relationship-controller.js";
import { DirectHubRelationshipRemote } from "../hub/relationship-remote.js";
import { WorkerOperationError } from "./execution-protocol.js";
import {
  HUB_MAX_TEXT_BYTES,
  type RemoteHubEvent,
  type RemoteHubManagementRequest,
  type RemoteHubManagementResponse,
  type RemoteHubOperation,
} from "./remote-hub-protocol.js";

interface HubSocket {
  id: string;
  socket: WebSocket;
}

interface HubActivation {
  epoch: string;
  controller?: HubRelationshipController;
  socket?: HubSocket;
  starting?: Promise<void>;
  mutation?: Promise<RemoteHubManagementResponse>;
  closing?: Promise<void>;
}

const permissionCeiling = ["hub.execute"] as const;

function residentPrincipalId(stockPrincipalId: string): string {
  // The stock principal embeds the enrollment verifier; don't export it over mTLS.
  return `hub:${createHash("sha256").update("paseo:resident-hub-principal:v1:").update(stockPrincipalId).digest("base64url")}`;
}

async function manage(
  controller: HubRelationshipController,
  request: RemoteHubManagementRequest,
): Promise<RemoteHubManagementResponse> {
  const { requestId } = request;
  try {
    switch (request.type) {
      case "hub.management.daemon.connect.request":
        return {
          type: "hub.management.daemon.connect.response",
          payload: { requestId, status: await controller.connect(request) },
        };
      case "hub.management.daemon.get_status.request":
        return {
          type: "hub.management.daemon.get_status.response",
          payload: { requestId, status: controller.status() },
        };
      case "hub.management.daemon.disconnect.request":
        return {
          type: "hub.management.daemon.disconnect.response",
          payload: { requestId, ...(await controller.disconnect({ force: request.force ?? false })) },
        };
      case "hub.management.daemon.permissions.update.request":
        return {
          type: "hub.management.daemon.permissions.update.response",
          payload: { requestId, status: await controller.updatePermissions(request) },
        };
    }
  } catch (error) {
    // Match the stock management error surface without publishing the request or its token.
    throw new WorkerOperationError(error instanceof Error ? error.message : "Hub management failed");
  }
}

export function openResidentHub(options: {
  paseoHome: string;
  serverId: string;
  logger: Logger;
  signal: AbortSignal;
  publish(event: RemoteHubEvent): void;
}) {
  const { paseoHome, serverId, logger, signal, publish } = options;
  let active: HubActivation | undefined;

  const owns = (activation: HubActivation) =>
    !signal.aborted && active === activation && !activation.closing;

  function retireSocket(activation: HubActivation, entry: HubSocket) {
    if (activation.socket !== entry) return;
    activation.socket = undefined;
    if (owns(activation)) publish({ type: "hubClosed", epoch: activation.epoch, socketId: entry.id });
  }

  function close(): Promise<void> {
    const activation = active;
    if (!activation) return Promise.resolve();
    if (activation.closing) return activation.closing;
    const entry = activation.socket;
    if (entry) retireSocket(activation, entry);
    activation.closing = (async () => {
      try {
        const stop = activation.controller?.stop();
        entry?.socket.terminate();
        try {
          await stop;
        } finally {
          // Drain admitted writes before a fresh controller loads the relationship file.
          await Promise.allSettled([activation.starting, activation.mutation]);
        }
      } finally {
        active = undefined;
      }
    })();
    return activation.closing;
  }

  signal.addEventListener("abort", () => {
    void close().catch(() => logger.error("Failed to stop resident Hub transport"));
  }, { once: true });

  async function start(activation: HubActivation, hostname: string) {
    const { publicKeyB64 } = await loadOrCreateDaemonKeyPair(paseoHome, logger);
    if (!owns(activation)) return;
    const { epoch } = activation;
    const controller = new HubRelationshipController({
      paseoHome,
      hostname,
      serverId,
      daemonPublicKey: publicKeyB64,
      logger,
      remote: new DirectHubRelationshipRemote(),
      permissionCeiling,
      async attachSocket(socket, { daemonId, principalId, permissions, sessionProtocol }) {
        if (!(socket instanceof WebSocket) || !owns(activation) || activation.socket) {
          socket.close();
          return;
        }
        const socketId = randomUUID();
        const entry = { id: socketId, socket };
        activation.socket = entry;
        socket.on("close", () => retireSocket(activation, entry));
        socket.on("message", (raw, binary) => {
          if (!owns(activation) || activation.socket !== entry || socket.readyState !== WebSocket.OPEN) return;
          if (binary || !Buffer.isBuffer(raw) || raw.length > HUB_MAX_TEXT_BYTES) {
            socket.terminate();
            return;
          }
          publish({ type: "hubMessage", epoch, socketId, text: raw.toString("utf8") });
        });
        publish({
          type: "hubOpened",
          epoch,
          socketId,
          daemonId,
          principalId: residentPrincipalId(principalId),
          permissions: permissionCeiling.filter((permission) => permissions.includes(permission)),
          sessionProtocol,
        });
      },
      updateAttachedPermissions(principalId, permissions) {
        if (!owns(activation) || !activation.socket) return;
        publish({
          type: "hubPermissions",
          epoch,
          principalId: residentPrincipalId(principalId),
          permissions: permissionCeiling.filter((permission) => permissions.includes(permission)),
        });
      },
    });
    activation.controller = controller;
    await controller.start();
  }

  async function execute(operation: RemoteHubOperation): Promise<RemoteHubManagementResponse | null> {
    signal.throwIfAborted();
    if (operation.kind === "hubStart") {
      if (active) throw new WorkerOperationError("worker_hub_already_active");
      const activation: HubActivation = { epoch: operation.epoch };
      active = activation;
      activation.starting = start(activation, operation.hostname);
      try {
        await activation.starting;
      } catch (error) {
        if (active === activation) await close();
        throw error;
      } finally {
        activation.starting = undefined;
      }
      if (!owns(activation)) throw new WorkerOperationError("worker_hub_epoch_inactive");
      return null;
    }

    const activation = active;
    if (!activation || !owns(activation) || activation.epoch !== operation.epoch) {
      throw new WorkerOperationError("worker_hub_epoch_inactive");
    }
    if (operation.kind === "hubStop") {
      await close();
      return null;
    }
    if (operation.kind === "hubManage") {
      const controller = activation.controller;
      if (!controller || activation.starting) throw new WorkerOperationError("worker_hub_starting");
      if (operation.request.type === "hub.management.daemon.get_status.request") {
        return manage(controller, operation.request);
      }
      if (activation.mutation) throw new WorkerOperationError("worker_hub_busy");
      activation.mutation = manage(controller, operation.request);
      try {
        return await activation.mutation;
      } finally {
        activation.mutation = undefined;
      }
    }

    const entry = activation.socket;
    if (!entry || entry.id !== operation.socketId || entry.socket.readyState !== WebSocket.OPEN) {
      throw new WorkerOperationError("worker_hub_socket_inactive");
    }
    if (operation.kind === "hubClose") {
      entry.socket.close();
      return null;
    }
    const { socket } = entry;
    if (socket.bufferedAmount + Buffer.byteLength(operation.text) > HUB_MAX_TEXT_BYTES) {
      retireSocket(activation, entry);
      socket.terminate();
      throw new WorkerOperationError("worker_hub_backpressure");
    }
    await new Promise<void>((resolve, reject) => {
      socket.send(operation.text, (error) => {
        if (error) reject(new WorkerOperationError("worker_hub_send_failed"));
        else resolve();
      });
    });
    return null;
  }

  return { execute, close };
}
