import { addAbortListener } from "node:events";
import type { Logger } from "pino";
import type { ActiveWorkerTarget, WorkerAuthority, WorkerLeases } from "./leases.js";

const DISCOVERY_INTERVAL_MS = 15_000;

export function startScheduledWorkers(options: {
  authority: WorkerAuthority;
  leases: WorkerLeases;
  logger: Logger;
  start(target: ActiveWorkerTarget, signal: AbortSignal): Promise<AbortSignal>;
}) {
  const { authority, leases, logger, start } = options;
  const listHosts = authority.listScheduleHosts?.bind(authority);
  if (!listHosts || !authority.admitSchedule) return () => {};
  const lifetime = new AbortController();
  const running = new Set<string>();
  let timer: ReturnType<typeof setTimeout> | undefined;

  async function activate(hostname: string) {
    const admitted = await leases.admitSchedule(hostname);
    if (admitted.kind !== "allowed") return;
    const { lease } = admitted;
    try {
      const authorization = AbortSignal.any([lease.signal, lifetime.signal]);
      authorization.throwIfAborted();
      const connection = await start(lease.execution, authorization);
      const active = AbortSignal.any([authorization, connection]);
      if (!active.aborted) {
        await new Promise<void>((resolve) => addAbortListener(active, () => resolve()));
      }
    } finally {
      leases.release(lease);
    }
  }

  async function discover() {
    try {
      const deadline = AbortSignal.any([lifetime.signal, AbortSignal.timeout(5_000)]);
      const hosts = await listHosts!(deadline);
      if (lifetime.signal.aborted) return;
      for (const hostname of hosts) {
        if (running.has(hostname)) continue;
        running.add(hostname);
        void activate(hostname).catch((err) => {
          if (!lifetime.signal.aborted) logger.warn({ err, hostname }, "Could not start worker schedules");
        }).finally(() => running.delete(hostname));
      }
    } catch (err) {
      if (!lifetime.signal.aborted) logger.warn({ err }, "Could not discover Hosts for scheduling");
    } finally {
      if (!lifetime.signal.aborted) {
        timer = setTimeout(() => void discover(), DISCOVERY_INTERVAL_MS);
        timer.unref();
      }
    }
  }

  void discover();
  return () => {
    lifetime.abort();
    clearTimeout(timer);
  };
}
