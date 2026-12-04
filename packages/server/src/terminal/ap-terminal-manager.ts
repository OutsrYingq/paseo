import { request } from "node:https";
import { posix } from "node:path";
import type { WorkerBridgeTarget } from "../server/logical-host-config.js";
import { loadWorkerBridgeTlsOptions } from "../server/worker-bridge-tls.js";
import {
  AP_CODEX_ACTIVITY,
  createApCodexActivity,
  readApCodexActivityStreamKey,
} from "./ap-codex-activity.js";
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
const ISOLATED_LAUNCH = "isolated-argv-v1";
const WORKSPACE_ROOT = "workspace-root-v1";
const ROOT_SELECTOR = "AP_TERMINAL_ROOT";
const LAUNCH_FLAG = `--${ISOLATED_LAUNCH}`;
const CODEX_ACTIVITY_FLAG = `--${AP_CODEX_ACTIVITY}`;
const CODEX_PROGRAM = "/opt/agents/codex/node_modules/.bin/codex";
const WORKER_SHELL = "/usr/local/bin/worker-terminal-shell";

function workerShellArgs(
  cwd: string,
  { command, args, env }: Parameters<DaemonTerminalManager["createTerminal"]>[0],
  flag = LAUNCH_FLAG,
): string[] {
  if (command === undefined && args?.length) {
    throw new Error("Worker terminal arguments require a profile command");
  }
  const argv = command === undefined ? [] : [command, ...(args ?? [])];
  const entries = Object.entries(env ?? {});
  if (argv.length === 0 && entries.length === 0) return [cwd];
  if (argv.length > 64 || entries.length > 32 || command === "" || command?.startsWith("-")) {
    throw new Error("Invalid isolated Worker terminal launch");
  }
  const payload = entries.map(([name, value]) => `${name}=${value}`);
  payload.push("--", ...argv);
  let bytes = 0;
  for (const value of payload) {
    bytes += Buffer.byteLength(value) + 1;
    if (bytes > 32 * 1024 || value.includes("\0")) {
      throw new Error("Invalid or oversized isolated Worker terminal launch");
    }
  }
  return [cwd, flag, ...payload];
}

function requestsWorkspaceRoot(args: readonly string[] | undefined): boolean {
  if (!args) return false;
  for (let index = 2; index < args.length; index++) {
    const arg = args[index];
    if (arg === "--") return false;
    if (arg.startsWith(`${ROOT_SELECTOR}=`)) return true;
  }
  return false;
}

function restrictProfileLaunch(
  connection: TerminalWorkerConnection,
  supportsLaunch: boolean,
  supportsWorkspaceRoot: boolean,
  activityKey: string | null,
): TerminalWorkerConnection {
  const send = connection.send.bind(connection);
  connection.send = (message, callback) => {
    const mode = message.type === "createTerminal" ? message.options.args?.[1] : undefined;
    if (
      (mode === LAUNCH_FLAG && !supportsLaunch) ||
      (mode === CODEX_ACTIVITY_FLAG && !activityKey)
    ) {
      callback(
        new Error(
          mode === CODEX_ACTIVITY_FLAG
            ? "This Worker tunnel does not support isolated Codex terminal activity"
            : "This Worker does not support terminal profiles",
        ),
      );
      return false;
    }
    if (
      !supportsWorkspaceRoot &&
      message.type === "createTerminal" &&
      requestsWorkspaceRoot(message.options.args)
    ) {
      callback(new Error("This Worker tunnel does not support workspace-root terminals"));
      return false;
    }
    return send(message, callback);
  };
  return connection;
}

export interface ApTerminalManager extends DaemonTerminalManager {
  applyCodexActivity(selection: boolean): Promise<void>;
  suspendCodexActivity(): void;
}

export function createApTerminalManager(input: {
  url: string;
  workerId: string;
  target: WorkerBridgeTarget;
  signal: AbortSignal;
  codexActivitySelection?: () => Promise<boolean>;
}): ApTerminalManager {
  const { url, workerId, target, signal } = input;
  let active = false;
  let creations = 0;
  let releasing: Promise<void> | undefined;
  let closing = false;
  const activity = createApCodexActivity(input);
  const activityKeys = new WeakMap<TerminalWorkerConnection, string>();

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
        if (
          response.statusCode !== 101 ||
          response.headers.upgrade !== UPGRADE ||
          typeof secret !== "string" ||
          head.length
        ) {
          socket.destroy();
          reject(new Error("Invalid Worker terminal upgrade"));
          return;
        }
        // Recheck on each connection. A queued create may be sent after recovery.
        const supportsLaunch = response.headers["x-ap-terminal-launch"] === ISOLATED_LAUNCH;
        const supportsWorkspaceRoot = response.headers["x-ap-terminal-root"] === WORKSPACE_ROOT;
        const activityKey = readApCodexActivityStreamKey(response.headers);
        void authenticateTerminalWorkerSocket(socket, secret, url)
          .then((connection) => {
            if (activityKey) activityKeys.set(connection, activityKey);
            return restrictProfileLaunch(
              connection,
              supportsLaunch,
              supportsWorkspaceRoot,
              activityKey,
            );
          })
          .then(resolve, reject);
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
      const manager: DaemonTerminalManager = createWorkerTerminalManager({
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
              if (connection && (retired || closing || signal.aborted)) {
                connection.disconnect();
                return null;
              }
              if (!connection) retireWorker();
              return connection;
            } catch {
              retireWorker();
              return null;
            }
          })();
          return recovery;
        },
        onWorkerReattached: (connection) => {
          if (retired || closing || signal.aborted) return;
          activity.bind(connection, activityKeys.get(connection) ?? null, manager);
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
        activity.bind(worker, activityKeys.get(worker) ?? null, manager);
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
    applyCodexActivity: activity.apply,
    suspendCodexActivity: activity.suspend,
    async createTerminal(options) {
      const cwd = posix.normalize(options.cwd);
      if (cwd !== "/workspace" && !cwd.startsWith("/workspace/")) {
        throw new Error("Worker terminal directory is outside /workspace");
      }
      const codex = options.command === "codex" || options.command === CODEX_PROGRAM;
      const rootSelector = options.env?.[ROOT_SELECTOR];
      if (rootSelector !== undefined && rootSelector !== "1") {
        throw new Error(`${ROOT_SELECTOR} must be 1`);
      }
      const withActivity = codex && (await input.codexActivitySelection?.()) === true;
      if (withActivity && rootSelector === "1") {
        throw new Error("Workspace-root terminals do not support isolated Codex terminal hooks");
      }
      if (withActivity && !activity.enabled) {
        throw new Error("Isolated Codex terminal hooks are not applied to the current Worker Pod");
      }
      const args = workerShellArgs(
        cwd,
        withActivity ? { ...options, command: CODEX_PROGRAM } : options,
        withActivity ? CODEX_ACTIVITY_FLAG : LAUNCH_FLAG,
      );
      const { workspaceId, name, rows, cols, defaultColors } = options;
      return pool.createTerminal({
        cwd,
        workspaceId,
        name,
        rows,
        cols,
        defaultColors,
        args,
        command: WORKER_SHELL,
      });
    },
    async closeTerminals() {
      closing = true;
      activity.close();
      await pool.closeTerminals();
    },
  };
}
