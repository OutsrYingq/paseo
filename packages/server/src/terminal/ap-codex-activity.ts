import { request } from "node:https";
import type { IncomingMessage } from "node:http";
import type { WorkerBridgeTarget } from "../server/logical-host-config.js";
import { loadWorkerBridgeTlsOptions } from "../server/worker-bridge-tls.js";
import type { TerminalWorkerConnection } from "./terminal-worker-client.js";
import type { DaemonTerminalManager } from "./worker-terminal-manager.js";

export const AP_CODEX_ACTIVITY = "codex-activity-v1";
const capabilityHeader = "x-ap-terminal-codex-activity";
const streamHeader = "x-ap-terminal-activity-stream";
const stateMap = { running: "working", idle: "idle", "needs-input": "attention" } as const;
const tokenPattern = /^[A-Za-z0-9_-]{43}$/;

export function readApCodexActivityStreamKey(headers: IncomingMessage["headers"]) {
  const key = headers[streamHeader];
  return headers[capabilityHeader] === AP_CODEX_ACTIVITY &&
    typeof key === "string" &&
    /^[A-Z2-7]{26}$/.test(key)
    ? key
    : null;
}

type ActivityOwner = Pick<
  DaemonTerminalManager,
  "validateTerminalActivityToken" | "setTerminalActivity"
>;

interface ActivityReport {
  terminalId: string;
  token: string;
  state: keyof typeof stateMap;
}

function parseReport(line: string): ActivityReport | null {
  const report: unknown = JSON.parse(line);
  if (
    typeof report !== "object" ||
    report === null ||
    !("terminalId" in report) ||
    typeof report.terminalId !== "string" ||
    !/^[A-Za-z0-9_-]{1,80}$/.test(report.terminalId) ||
    !("token" in report) ||
    typeof report.token !== "string" ||
    !tokenPattern.test(report.token) ||
    !("state" in report) ||
    (report.state !== "running" && report.state !== "idle" && report.state !== "needs-input")
  )
    return null;
  return { terminalId: report.terminalId, token: report.token, state: report.state };
}

export function createApCodexActivity({
  url,
  workerId,
  target,
  signal,
}: {
  url: string;
  workerId: string;
  target: WorkerBridgeTarget;
  signal: AbortSignal;
}) {
  const settingsUrl = new URL("/v1/terminal/codex-hooks", url);
  const activityUrl = new URL("/v1/terminal/activity", url);
  let enabled = false;
  let tunnel: { worker: TerminalWorkerConnection; key: string; owner: ActivityOwner } | undefined;
  let stream: AbortController | undefined;

  async function openHttp(endpoint: URL, method: string, abort: AbortSignal, key?: string) {
    const opening = new AbortController();
    const timer = setTimeout(() => opening.abort(), 8_000);
    const requestSignal = AbortSignal.any([abort, opening.signal]);
    try {
      const tls = await loadWorkerBridgeTlsOptions(target, requestSignal);
      return await new Promise<IncomingMessage>((resolve, reject) => {
        const req = request(
          endpoint,
          {
            ...tls,
            method,
            signal: requestSignal,
            agent: false,
            headers: {
              "x-ap-worker-id": workerId,
              "x-ap-pod-uid": target.podUid,
              "x-ap-terminal-launch": "native-argv-v1",
              ...(method === "PUT" || method === "DELETE" ? { "content-length": "0" } : {}),
              ...(key ? { [streamHeader]: key } : {}),
            },
          },
          resolve,
        );
        req.once("error", reject);
        req.end();
      });
    } finally {
      clearTimeout(timer);
    }
  }

  async function consume(current: NonNullable<typeof tunnel>, controller: AbortController) {
    const abort = AbortSignal.any([signal, controller.signal]);
    const response = await openHttp(activityUrl, "GET", abort, current.key);
    if (
      response.statusCode !== 200 ||
      response.headers["content-type"] !== "application/x-ndjson"
    ) {
      response.destroy();
      return;
    }
    let pending = "";
    response.setEncoding("utf8");
    for await (const chunk of response) {
      pending += String(chunk);
      let newline: number;
      while ((newline = pending.indexOf("\n")) !== -1) {
        if (
          newline > 512 ||
          abort.aborted ||
          !enabled ||
          tunnel !== current ||
          !current.worker.connected
        )
          return;
        const report = parseReport(pending.slice(0, newline));
        pending = pending.slice(newline + 1);
        if (!report) return;
        if (
          current.owner.validateTerminalActivityToken(report.terminalId, report.token) === "valid"
        ) {
          // Use the owner of this actual v7 connection, never search across hosts.
          await current.owner.setTerminalActivity(report.terminalId, stateMap[report.state]);
        }
      }
      if (pending.length > 512) return;
    }
  }

  function stopStream() {
    stream?.abort();
    stream = undefined;
  }

  function startStream() {
    if (stream || !enabled || !tunnel?.worker.connected || signal.aborted) return;
    const controller = new AbortController();
    stream = controller;
    void consume(tunnel, controller)
      .catch(() => {
        // Activity is best effort; never log a stream line, token, or request headers.
      })
      .finally(() => {
        if (stream === controller) stream = undefined;
      });
  }

  return {
    get enabled() {
      return enabled;
    },
    suspend() {
      enabled = false;
      stopStream();
    },
    async apply(selection: boolean): Promise<void> {
      if (!selection) {
        enabled = false;
        stopStream();
      }
      const status = await openHttp(settingsUrl, "HEAD", signal);
      status.resume();
      const capable =
        status.statusCode === 204 && status.headers[capabilityHeader] === AP_CODEX_ACTIVITY;
      if (!capable && !selection && (status.statusCode === 404 || status.statusCode === 405))
        return;
      if (!capable) throw new Error("Codex terminal activity is unavailable on this Worker Pod");
      // Repeat explicit writes to obtain native file readback, including after uncertain removal.
      const result = await openHttp(settingsUrl, selection ? "PUT" : "DELETE", signal);
      result.resume();
      if (result.statusCode !== 204)
        throw new Error("Worker did not confirm Codex terminal hook settings");
      signal.throwIfAborted();
      enabled = selection;
      startStream();
    },
    bind(worker: TerminalWorkerConnection, key: string | null, owner: ActivityOwner) {
      stopStream();
      tunnel = key ? { worker, key, owner } : undefined;
      worker.on("close", () => {
        if (tunnel?.worker !== worker) return;
        stopStream();
        tunnel = undefined;
      });
      startStream();
    },
    close() {
      stopStream();
      tunnel = undefined;
    },
  };
}
