import { request } from "node:https";
import { posix } from "node:path";
import type { WorkerBridgeTarget } from "../server/logical-host-config.js";
import { loadWorkerBridgeTlsOptions } from "../server/worker-bridge-tls.js";
import {
  authenticateTerminalWorkerSocket,
  type TerminalWorkerConnection,
} from "./terminal-worker-client.js";
import {
  createTerminalWorkerPool,
  TerminalWorkerIncompatibleError,
} from "./terminal-worker-pool.js";
import { TERMINAL_WORKER_PROTOCOL_VERSION } from "./terminal-worker-protocol.js";
import {
  createWorkerTerminalManager,
  type DaemonTerminalManager,
} from "./worker-terminal-manager.js";

const UPGRADE = "paseo-terminal-v1";

export function createApTerminalManager(input: {
  url: string;
  workerId: string;
  target: WorkerBridgeTarget;
  signal: AbortSignal;
}): DaemonTerminalManager {
  const { url, workerId, target, signal } = input;
  let active = false;
  let creations = 0;
  let releasing: Promise<void> | undefined;
  let closing = false;

  async function open(method: "GET" | "DELETE", start = false) {
    const deadline = AbortSignal.timeout(12_000);
    const requestSignal = method === "GET" ? AbortSignal.any([signal, deadline]) : deadline;
    const tls = await loadWorkerBridgeTlsOptions(target, requestSignal);
    return new Promise<TerminalWorkerConnection | null>((resolve, reject) => {
      const req = request(url, {
        ...tls,
        method,
        signal: requestSignal,
        agent: false,
        headers: {
          "x-ap-worker-id": workerId,
          "x-ap-pod-uid": target.podUid,
          ...(method === "GET"
            ? { connection: "Upgrade", upgrade: UPGRADE, "x-ap-terminal-start": start ? "1" : "0" }
            : {}),
        },
      });
      req.once("error", reject);
      req.once("response", (response) => {
        response.resume();
        if (
          (method === "DELETE" && response.statusCode === 204) ||
          (!start && method === "GET" && response.statusCode === 404)
        ) {
          resolve(null);
        } else {
          reject(new Error(`Worker terminal endpoint returned HTTP ${response.statusCode}`));
        }
      });
      req.once("upgrade", (response, socket, head) => {
        const secret = response.headers["x-ap-terminal-secret"];
        if (response.headers.upgrade !== UPGRADE || typeof secret !== "string" || head.length) {
          socket.destroy();
          reject(new Error("Invalid Worker terminal upgrade"));
          return;
        }
        void authenticateTerminalWorkerSocket(socket, secret, url).then(resolve, reject);
      });
      req.end();
    });
  }

  async function connect(start: boolean) {
    const connection = await open("GET", start);
    if (connection && connection.protocolVersion !== TERMINAL_WORKER_PROTOCOL_VERSION) {
      connection.disconnect();
      throw new TerminalWorkerIncompatibleError({
        paseoVersion: "AP Worker",
        protocolVersion: connection.protocolVersion,
      });
    }
    return connection;
  }

  const pool = createTerminalWorkerPool({
    current: null,
    draining: [],
    incompatible: null,
    startCurrent: async () => {
      await releasing;
      active = true;
      const worker = await connect(true);
      if (!worker) throw new Error("Worker terminal did not start");
      let retired = false;
      let retire!: () => void;
      const exited = new Promise<void>((resolve) => {
        retire = resolve;
      });
      let recovery: Promise<TerminalWorkerConnection | null> | undefined;
      const manager = createWorkerTerminalManager({
        worker,
        resolveCreateEnvironment: () => ({
          baseEnv: { PATH: "/usr/bin:/bin", LANG: "C.UTF-8" },
          paseoCliPath: null,
        }),
        reconnect: () => {
          recovery = (async () => {
            if (retired || closing || signal.aborted) return null;
            try {
              const connection = await connect(false);
              if (!connection) retireWorker();
              return connection;
            } catch {
              retireWorker();
              return null;
            }
          })();
          return recovery;
        },
      });
      function retireWorker() {
        if (retired) return;
        retired = true;
        retire();
      }
      function retireIfEmpty() {
        if (retired || closing || creations || manager.listDirectories().length) return;
        retireWorker();
        releasing = manager
          .detach({ afterPendingRequests: true })
          .then(() => open("DELETE"))
          .then(
            () => undefined,
            () => undefined,
          );
      }
      manager.subscribeTerminalsChanged(retireIfEmpty);
      const create = manager.createTerminal;
      manager.createTerminal = async (options) => {
        creations++;
        try {
          return await create(options);
        } finally {
          creations--;
          retireIfEmpty();
        }
      };
      try {
        await manager.adoptTerminals();
      } catch (error) {
        retireWorker();
        await manager.detach();
        throw error;
      }
      return {
        manager,
        workerPid: worker.workerPid,
        exited,
        ready: async () => {
          await recovery;
          return !retired;
        },
        stopRecovery: retireWorker,
      };
    },
    closeAll: async () => {
      if (active) await open("DELETE");
    },
  });
  return {
    ...pool,
    async createTerminal(options) {
      const cwd = posix.normalize(options.cwd);
      if (cwd !== "/workspace" && !cwd.startsWith("/workspace/")) {
        throw new Error("Worker terminal directory is outside /workspace");
      }
      if (options.command || options.args?.length) {
        throw new Error("Worker terminals only support the isolated default shell");
      }
      const { workspaceId, name, rows, cols, defaultColors } = options;
      return pool.createTerminal({
        cwd,
        workspaceId,
        name,
        rows,
        cols,
        defaultColors,
        args: [cwd],
        command: "/usr/local/bin/worker-terminal-shell",
      });
    },
    async closeTerminals() {
      closing = true;
      await pool.closeTerminals();
    },
  };
}
