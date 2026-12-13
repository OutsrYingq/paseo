import { readFile, stat } from "node:fs/promises";
import { Agent, type AgentOptions } from "node:https";
import type { Socket } from "node:net";
import { createSecureContext } from "node:tls";

const DRAIN_GRACE_MS = 30_000;

function destroyIdleSockets(agent: Agent): void {
  for (const sockets of Object.values(agent.freeSockets)) {
    if (!sockets) continue;
    for (const socket of Array.from(sockets)) socket.destroy();
  }
}

function activeSocketsOf(agent: Agent): Socket[] {
  const active: Socket[] = [];
  for (const sockets of Object.values(agent.sockets)) {
    if (sockets) active.push(...sockets);
  }
  return active;
}

function hasPendingWork(agent: Agent): boolean {
  for (const sockets of Object.values(agent.sockets)) {
    if (sockets && sockets.length > 0) return true;
  }
  for (const requests of Object.values(agent.requests)) {
    if (requests && requests.length > 0) return true;
  }
  return false;
}

export class MtlsConnectionPool {
  private current?: { fingerprint: string; agent: Agent };
  private loading?: Promise<Agent>;
  private closed = false;
  private readonly draining = new Map<Agent, () => void>();

  constructor(
    private readonly files: readonly [ca: string, cert: string, key: string],
    private readonly options: AgentOptions = {},
  ) {}

  async get(signal?: AbortSignal): Promise<Agent> {
    signal?.throwIfAborted();
    if (this.closed) throw new Error("TLS connection pool is closed");
    this.loading ??= this.refresh().finally(() => {
      this.loading = undefined;
    });
    const agent = await this.loading;
    signal?.throwIfAborted();
    if (this.closed || this.current?.agent !== agent)
      throw new Error("TLS connection pool changed");
    return agent;
  }

  private async fingerprint() {
    const entries = await Promise.all(this.files.map((path) => stat(path, { bigint: true })));
    return entries
      .map((entry) => `${entry.dev}:${entry.ino}:${entry.size}:${entry.mtimeNs}:${entry.ctimeNs}`)
      .join(";");
  }

  private async refresh(): Promise<Agent> {
    try {
      const fingerprint = await this.fingerprint();
      if (this.closed) throw new Error("TLS connection pool is closed");
      if (this.current?.fingerprint === fingerprint) return this.current.agent;
      const [ca, cert, key] = await Promise.all(this.files.map((path) => readFile(path)));
      if ((await this.fingerprint()) !== fingerprint || this.closed)
        throw new Error("TLS credentials changed while loading");
      const secureContext = createSecureContext({
        ca,
        cert,
        key,
        minVersion: "TLSv1.3",
        maxVersion: "TLSv1.3",
      });
      const options: AgentOptions & { secureContext: typeof secureContext } = {
        ...this.options,
        secureContext,
        rejectUnauthorized: true,
        minVersion: "TLSv1.3",
        maxVersion: "TLSv1.3",
        keepAlive: true,
        maxFreeSockets: 2,
        timeout: 10_000,
        maxCachedSessions: 0,
      };
      const agent = new Agent(options);
      const previous = this.current;
      this.current = { fingerprint, agent };
      if (previous) this.drainAgent(previous.agent);
      return agent;
    } catch (error) {
      const previous = this.current;
      this.current = undefined;
      if (previous) this.drainAgent(previous.agent);
      throw error;
    }
  }

  private drainAgent(agent: Agent): void {
    if (this.closed) {
      agent.destroy();
      return;
    }
    agent.maxFreeSockets = 0;
    destroyIdleSockets(agent);
    if (!hasPendingWork(agent)) {
      agent.destroy();
      return;
    }
    if (this.draining.has(agent)) return;

    const trackedSockets = new Set<Socket>();
    let finished = false;

    const finish = () => {
      if (finished) return;
      finished = true;
      this.draining.delete(agent);
      clearTimeout(timer);
      agent.off("free", onFree);
      for (const socket of trackedSockets) {
        socket.off("close", onSocketClose);
      }
      trackedSockets.clear();
      agent.destroy();
    };

    const checkDone = () => {
      if (finished) return;
      destroyIdleSockets(agent);
      if (!hasPendingWork(agent)) finish();
    };

    const onSocketClose = () => {
      checkDone();
    };

    const onFree = (socket: Socket) => {
      socket.destroy();
      queueMicrotask(checkDone);
    };

    for (const socket of activeSocketsOf(agent)) {
      trackedSockets.add(socket);
      socket.once("close", onSocketClose);
    }
    agent.on("free", onFree);
    const timer = setTimeout(finish, DRAIN_GRACE_MS);
    timer.unref();
    this.draining.set(agent, finish);
    checkDone();
  }

  close() {
    this.closed = true;
    const current = this.current?.agent;
    this.current = undefined;
    current?.destroy();
    for (const destroy of Array.from(this.draining.values())) {
      destroy();
    }
    this.draining.clear();
  }
}
