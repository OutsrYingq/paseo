import { readFile, stat } from "node:fs/promises";
import { Agent, type AgentOptions } from "node:https";
import { createSecureContext } from "node:tls";

export class MtlsConnectionPool {
  private current?: { fingerprint: string; agent: Agent };
  private loading?: Promise<Agent>;
  private closed = false;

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
    if (this.closed || this.current?.agent !== agent) throw new Error("TLS connection pool changed");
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
      this.retire();
      const [ca, cert, key] = await Promise.all(this.files.map((path) => readFile(path)));
      if (await this.fingerprint() !== fingerprint || this.closed)
        throw new Error("TLS credentials changed while loading");
      const secureContext = createSecureContext({
        ca, cert, key, minVersion: "TLSv1.3", maxVersion: "TLSv1.3",
      });
      const options: AgentOptions & { secureContext: typeof secureContext } = {
        ...this.options,
        secureContext,
        rejectUnauthorized: true,
        keepAlive: true,
        maxFreeSockets: 2,
        timeout: 10_000,
        maxCachedSessions: 0,
      };
      const agent = new Agent(options);
      this.current = { fingerprint, agent };
      return agent;
    } catch (error) {
      this.retire();
      throw error;
    }
  }

  private retire() {
    this.current?.agent.destroy();
    this.current = undefined;
  }

  close() {
    this.closed = true;
    this.retire();
  }
}
