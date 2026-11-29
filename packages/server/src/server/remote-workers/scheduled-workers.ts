import { addAbortListener } from "node:events";
import type { Logger } from "pino";
import type { WorkerAuthority, WorkerLease, WorkerLeases } from "./leases.js";

const DISCOVERY_INTERVAL_MS = 15_000;

type BackgroundPurpose = "schedule" | "hub";

export function startBackgroundWorkers(options: {
  authority: WorkerAuthority;
  leases: WorkerLeases;
  logger: Logger;
  activate(lease: WorkerLease, purpose: BackgroundPurpose, signal: AbortSignal): Promise<AbortSignal>;
}) {
  const { authority, leases, logger, activate } = options;
  const listHosts = authority.listScheduleHosts?.bind(authority);
  const purposes: BackgroundPurpose[] = [];
  if (authority.admitSchedule) purposes.push("schedule");
  if (authority.admitHub) purposes.push("hub");
  if (!listHosts || purposes.length === 0) return () => {};
  const lifetime = new AbortController();
  const running = new Set<string>();
  let timer: ReturnType<typeof setTimeout> | undefined;

  async function start(hostname: string, purpose: BackgroundPurpose) {
    const admitted = await (purpose === "schedule" ? leases.admitSchedule(hostname) : leases.admitHub(hostname));
    if (admitted.kind !== "allowed") return;
    const { lease } = admitted;
    try {
      const authorization = AbortSignal.any([lease.signal, lifetime.signal]);
      authorization.throwIfAborted();
      const connection = await activate(lease, purpose, authorization);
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
        for (const purpose of purposes) {
          const key = `${purpose}:${hostname}`;
          if (running.has(key)) continue;
          running.add(key);
          void start(hostname, purpose).catch((err) => {
            if (!lifetime.signal.aborted) logger.warn({ err, hostname, purpose }, "Could not activate worker");
          }).finally(() => running.delete(key));
        }
      }
    } catch (err) {
      if (!lifetime.signal.aborted) logger.warn({ err }, "Could not discover background worker Hosts");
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
