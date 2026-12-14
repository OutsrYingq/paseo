import { request } from "node:https";
import type { IncomingMessage } from "node:http";
import { setTimeout as delay } from "node:timers/promises";
import type { WorkerBridgeTarget } from "../server/logical-host-config.js";
import { workerBridgeAgent } from "../server/worker-bridge-tls.js";
import type { TerminalWorkerConnection } from "./terminal-worker-client.js";
import type { DaemonTerminalManager } from "./worker-terminal-manager.js";

export const AP_CODEX_ACTIVITY = "codex-activity-v1";
const capabilityHeader = "x-ap-terminal-codex-activity";
const streamHeader = "x-ap-terminal-activity-stream";
const stateMap = { running: "working", idle: "idle", "needs-input": "attention" } as const;
const tokenPattern = /^[A-Za-z0-9_-]{43}$/;
const RECONNECT_BACKOFF_MS = [250, 500, 1_000, 2_000, 5_000] as const;
const STABLE_STREAM_MS = 5_000;
const NON_RETRYABLE_STATUSES = new Set([401, 403, 404, 405, 409]);

function reconnectDelayMs(attempt: number): number {
  return RECONNECT_BACKOFF_MS[Math.min(attempt, RECONNECT_BACKOFF_MS.length - 1)]!;
}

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
  interface TunnelBinding {
    readonly worker: TerminalWorkerConnection;
    readonly key: string;
    readonly owner: ActivityOwner;
    readonly generation: number;
    readonly onClose: () => void;
  }

  let enabled = false;
  let generation = 0;
  let tunnel: TunnelBinding | undefined;
  let stream: { controller: AbortController; generation: number } | undefined;

  function isCurrent(
    current: TunnelBinding,
    streamGeneration: number,
    abort: AbortSignal,
  ): boolean {
    return (
      !abort.aborted &&
      enabled &&
      tunnel === current &&
      stream?.generation === streamGeneration &&
      generation === streamGeneration &&
      current.worker.connected
    );
  }

  async function openHttp(endpoint: URL, method: string, abort: AbortSignal, key?: string) {
    const opening = new AbortController();
    const timer = setTimeout(() => opening.abort(), 8_000);
    const requestSignal = AbortSignal.any([abort, opening.signal]);
    try {
      const agent = await workerBridgeAgent(target, requestSignal);
      return await new Promise<IncomingMessage>((resolve, reject) => {
        const req = request(
          endpoint,
          {
            method,
            signal: requestSignal,
            agent,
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

  async function applyReportLine(
    line: string,
    current: TunnelBinding,
    streamGeneration: number,
    abort: AbortSignal,
  ): Promise<"applied" | "ignored" | "invalid" | "stop"> {
    if (!isCurrent(current, streamGeneration, abort)) return "stop";
    const report = parseReport(line);
    if (!report) return "invalid";
    if (current.owner.validateTerminalActivityToken(report.terminalId, report.token) !== "valid") {
      return "ignored";
    }
    if (!isCurrent(current, streamGeneration, abort)) return "stop";
    // Use the owner of this actual v7 connection, never search across hosts.
    await current.owner.setTerminalActivity(report.terminalId, stateMap[report.state]);
    if (!isCurrent(current, streamGeneration, abort)) return "stop";
    return "applied";
  }

  async function consume(
    current: TunnelBinding,
    streamGeneration: number,
    abort: AbortSignal,
  ): Promise<{ outcome: "retry" | "stop"; resetBackoff: boolean }> {
    const response = await openHttp(activityUrl, "GET", abort, current.key);
    let appliedAny = false;
    let openedAt: number | undefined;
    const retryResult = () => ({
      outcome: "retry" as const,
      resetBackoff:
        appliedAny || (openedAt !== undefined && Date.now() - openedAt >= STABLE_STREAM_MS),
    });
    try {
      if (
        response.statusCode !== 200 ||
        response.headers["content-type"] !== "application/x-ndjson"
      ) {
        const stop =
          response.statusCode !== undefined && NON_RETRYABLE_STATUSES.has(response.statusCode);
        return { outcome: stop ? "stop" : "retry", resetBackoff: false };
      }
      openedAt = Date.now();
      let pending = "";
      response.setEncoding("utf8");
      for await (const chunk of response) {
        pending += String(chunk);
        let newline: number;
        while ((newline = pending.indexOf("\n")) !== -1) {
          if (newline > 512) return retryResult();
          const line = pending.slice(0, newline);
          pending = pending.slice(newline + 1);
          const status = await applyReportLine(line, current, streamGeneration, abort);
          if (status === "stop") return { outcome: "stop", resetBackoff: false };
          if (status === "invalid") return retryResult();
          if (status === "applied") appliedAny = true;
        }
        if (pending.length > 512) return retryResult();
      }
      return retryResult();
    } catch {
      // Activity is best effort; never log a stream line, token, or request headers.
      return retryResult();
    } finally {
      response.destroy();
    }
  }

  async function runStreamLoop(
    current: TunnelBinding,
    controller: AbortController,
    streamGeneration: number,
  ) {
    const abort = AbortSignal.any([signal, controller.signal]);
    let attempt = 0;
    while (isCurrent(current, streamGeneration, abort)) {
      let result: { outcome: "retry" | "stop"; resetBackoff: boolean };
      try {
        result = await consume(current, streamGeneration, abort);
      } catch {
        // Activity is best effort; never log a stream line, token, or request headers.
        result = { outcome: "retry", resetBackoff: false };
      }
      if (result.outcome === "stop" || !isCurrent(current, streamGeneration, abort)) {
        return;
      }
      if (result.resetBackoff) {
        attempt = 0;
      }
      const waitMs = reconnectDelayMs(attempt);
      attempt++;
      try {
        await delay(waitMs, undefined, { signal: abort, ref: false });
      } catch {
        return;
      }
    }
  }

  function clearTunnel() {
    const prior = tunnel;
    if (!prior) return;
    tunnel = undefined;
    prior.worker.off("close", prior.onClose);
  }

  function stopStream() {
    generation++;
    const active = stream;
    stream = undefined;
    active?.controller.abort();
  }

  function startStream() {
    if (stream || !enabled || !tunnel?.worker.connected || signal.aborted) return;
    const current = tunnel;
    const controller = new AbortController();
    const streamGeneration = ++generation;
    const active = { controller, generation: streamGeneration };
    stream = active;
    void runStreamLoop(current, controller, streamGeneration)
      .catch(() => {
        // Activity is best effort; never log a stream line, token, or request headers.
      })
      .finally(() => {
        if (stream === active) stream = undefined;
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
      clearTunnel();
      if (!key) return;
      const bindingGeneration = ++generation;
      const onClose = () => {
        if (tunnel !== binding) return;
        stopStream();
        clearTunnel();
      };
      const binding: TunnelBinding = {
        worker,
        key,
        owner,
        generation: bindingGeneration,
        onClose,
      };
      tunnel = binding;
      worker.on("close", onClose);
      startStream();
    },
    close() {
      stopStream();
      clearTunnel();
    },
  };
}
