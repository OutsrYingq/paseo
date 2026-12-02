import { AsyncLocalStorage } from "node:async_hooks";
import { setMaxListeners } from "node:events";
import { readFile } from "node:fs/promises";
import type { IncomingMessage } from "node:http";
import { request, type RequestOptions } from "node:https";
import { join } from "node:path";
import { createSecureContext, type ConnectionOptions, type SecureContext } from "node:tls";
import { DaemonPermissionSchema } from "@getpaseo/protocol/messages";
import { z } from "zod";
import { parsePaseoAdmissionOrigin, type PaseoAdmissionConfig } from "./config-environment.js";
import type { WorkerBridgeTarget } from "./logical-host-config.js";

const MAX_LEASE_MS = 60_000;
const REQUEST_TIMEOUT_MS = 8_000;
const MAX_RESPONSE_BYTES = 8192;
const RETRY_MS = 2_000;
const Grant = z.string().min(1).max(4096);
const WorkerProvider = z.enum(["codex", "omp"]);
const WorkerProviders = z
  .array(WorkerProvider)
  .min(1)
  .max(WorkerProvider.options.length)
  .refine((providers) => providers.length === new Set(providers).size)
  .transform((providers) => providers.sort())
  .readonly();

const Lease = z.object({
  workerId: z.string().regex(/^ctr-[a-f0-9]{12}$/),
  serverId: z.string().regex(/^srv_[A-Za-z0-9_-]{12}$/),
  target: z.object({
    url: z
      .string()
      .url()
      .regex(/^wss:\/\/[^/?#@\\\s]+\/v1\/process$/),
    podUid: z.string().regex(/^[a-z0-9-]+$/),
    tlsServerName: z.string().regex(/^[a-z0-9.-]+$/),
  }),
  workerProviders: WorkerProviders,
  permissions: z.array(DaemonPermissionSchema),
  grant: Grant,
  expiresAt: z.int(),
});

export type PaseoLease = z.infer<typeof Lease>;

const AdmissionRejection = z.object({
  code: z.enum([
    "invalid_request",
    "invalid_credentials",
    "authorization_revoked",
    "unknown_worker",
    "worker_released",
    "target_changed",
    "target_unavailable",
    "temporarily_unavailable",
  ]),
});

export class AdmissionError extends Error {
  constructor(readonly code: z.infer<typeof AdmissionRejection>["code"] | "invalid_response") {
    super(
      code === "temporarily_unavailable"
        ? "Worker admission temporarily unavailable"
        : "Worker admission rejected",
    );
  }

  get transient(): boolean {
    return this.code === "temporarily_unavailable";
  }
}

export class PaseoAdmissionClient {
  private constructor(
    private readonly origin: URL,
    private readonly secureContext: SecureContext,
    private readonly bridgeDirectory: string,
  ) {}

  static async create(config: PaseoAdmissionConfig): Promise<PaseoAdmissionClient> {
    const origin = parsePaseoAdmissionOrigin(config.origin);
    try {
      const [ca, cert, key] = await Promise.all(
        ["ca.crt", "tls.crt", "tls.key"].map((name) => readFile(join(config.tlsDirectory, name))),
      );
      return new PaseoAdmissionClient(
        origin,
        createSecureContext({ ca, cert, key, minVersion: "TLSv1.3", maxVersion: "TLSv1.3" }),
        config.bridgeDirectory,
      );
    } catch {
      throw new Error("Could not load Central admission TLS credentials");
    }
  }

  admit(host: string, password: string, signal?: AbortSignal): Promise<PaseoLease> {
    if (!host || Buffer.byteLength(host) > 253 || !password || Buffer.byteLength(password) > 1024) {
      throw new AdmissionError("invalid_credentials");
    }
    return this.post("remote-admit", { host, password }, signal);
  }

  renew(grant: string, signal: AbortSignal): Promise<PaseoLease> {
    return this.post("remote-renew", { grant }, signal);
  }

  bridgeTarget({ target }: PaseoLease): WorkerBridgeTarget {
    return {
      ...target,
      workerCaFile: join(this.bridgeDirectory, "worker-ca.pem"),
      clientCertFile: join(this.bridgeDirectory, "client.pem"),
      clientKeyFile: join(this.bridgeDirectory, "client.key"),
    };
  }

  private async post(
    action: "remote-admit" | "remote-renew",
    input: { host: string; password: string } | { grant: string },
    parent?: AbortSignal,
  ): Promise<PaseoLease> {
    const timeout = AbortSignal.timeout(REQUEST_TIMEOUT_MS);
    const signal = parent ? AbortSignal.any([parent, timeout]) : timeout;
    const body = JSON.stringify(input);
    let status: number | undefined;
    let output: unknown;
    try {
      const options: RequestOptions & Pick<ConnectionOptions, "secureContext"> = {
        method: "POST",
        agent: false,
        secureContext: this.secureContext,
        rejectUnauthorized: true,
        signal,
        headers: { "content-type": "application/json", "content-length": Buffer.byteLength(body) },
      };
      const url = new URL(`/internal/paseo/v1/${action}`, this.origin);
      const response = await new Promise<IncomingMessage>((resolve, reject) => {
        const req = request(url, options, resolve);
        req.once("error", reject);
        req.end(body);
      });
      status = response.statusCode;
      const chunks: Buffer[] = [];
      let size = 0;
      for await (const chunk of response as AsyncIterable<Buffer>) {
        size += chunk.length;
        if (size > MAX_RESPONSE_BYTES) throw new AdmissionError("invalid_response");
        chunks.push(chunk);
      }
      output = JSON.parse(Buffer.concat(chunks, size).toString("utf8"));
    } catch (error) {
      if (error instanceof AdmissionError) throw error;
      // Once CP sent a rejection, a truncated or malformed body cannot extend a lease.
      const unavailable =
        status === undefined || (status === 200 && !(error instanceof SyntaxError));
      throw new AdmissionError(unavailable ? "temporarily_unavailable" : "invalid_response");
    }
    if (status !== 200) {
      const rejection = AdmissionRejection.safeParse(output);
      throw new AdmissionError(rejection.success ? rejection.data.code : "invalid_response");
    }
    const result = Lease.safeParse(output);
    if (!result.success) throw new AdmissionError("invalid_response");
    const lease = result.data;
    const now = Date.now();
    if (lease.expiresAt <= now || lease.expiresAt > now + MAX_LEASE_MS + REQUEST_TIMEOUT_MS) {
      throw new AdmissionError("invalid_response");
    }
    // CP and Central may run on different machines. Skew must not lengthen a local lease.
    lease.expiresAt = Math.min(lease.expiresAt, now + MAX_LEASE_MS);
    lease.permissions = [...new Set(lease.permissions)].sort();
    return lease;
  }
}

export function sameWorkerTarget(
  a: Pick<PaseoLease, "workerId" | "serverId" | "target" | "workerProviders">,
  b: PaseoLease,
): boolean {
  return (
    a.workerId === b.workerId &&
    a.serverId === b.serverId &&
    a.target.podUid === b.target.podUid &&
    a.target.url === b.target.url &&
    a.target.tlsServerName === b.target.tlsServerName &&
    a.workerProviders.length === b.workerProviders.length &&
    a.workerProviders.every((provider, index) => provider === b.workerProviders[index])
  );
}

export const workerAdmission = new AsyncLocalStorage<LiveWorkerLease>();

/** Each successful handshake keeps its own grant, even if the target did not change. */
export class LiveWorkerLease {
  private readonly revoked = new AbortController();
  private timer?: NodeJS.Timeout;
  private uncertain = false;
  private references = 0;

  constructor(
    private readonly client: PaseoAdmissionClient,
    private lease: PaseoLease,
    readonly host: object,
    private readonly onEnd: () => void,
  ) {
    setMaxListeners(0, this.signal);
    this.arm(Math.floor((lease.expiresAt - Date.now()) / 2));
  }

  get signal(): AbortSignal {
    return this.revoked.signal;
  }

  get allowsWork(): boolean {
    return !this.signal.aborted && !this.uncertain && Date.now() < this.lease.expiresAt;
  }

  retain(): () => void {
    this.references++;
    return () => {
      this.references--;
    };
  }

  async track<T>(operation: Promise<T>, cancel?: () => void): Promise<T> {
    const release = this.retain();
    if (cancel) {
      if (this.signal.aborted) cancel();
      else this.signal.addEventListener("abort", cancel, { once: true });
    }
    try {
      return await operation;
    } finally {
      if (cancel) this.signal.removeEventListener("abort", cancel);
      release();
    }
  }

  isValid(): boolean {
    if (!this.signal.aborted && Date.now() >= this.lease.expiresAt) this.end();
    return !this.signal.aborted;
  }

  assertAllowed(): void {
    if (!this.isValid()) throw new Error("Worker admission expired or revoked");
    if (this.uncertain) throw new Error("Worker admission temporarily unavailable");
  }

  end(): void {
    if (this.signal.aborted) return;
    clearTimeout(this.timer);
    this.lease.grant = "";
    this.revoked.abort();
    this.onEnd();
  }

  private arm(delay: number): void {
    this.timer = setTimeout(() => void this.renew(), Math.max(0, delay));
    this.timer.unref();
  }

  private async renew(): Promise<void> {
    const remaining = this.lease.expiresAt - Date.now();
    if (remaining <= 0 || this.references === 0) {
      this.end();
      return;
    }
    // A stalled CP request must not postpone revocation past the old deadline.
    this.timer = setTimeout(() => this.end(), remaining);
    this.timer.unref();
    try {
      const renewed = await this.client.renew(this.lease.grant, this.signal);
      if (this.signal.aborted) return;
      if (
        Date.now() >= this.lease.expiresAt ||
        !sameWorkerTarget(this.lease, renewed) ||
        this.lease.permissions.length !== renewed.permissions.length ||
        this.lease.permissions.some(
          (permission, index) => permission !== renewed.permissions[index],
        )
      ) {
        this.end();
        return;
      }
      clearTimeout(this.timer);
      this.lease = renewed;
      this.uncertain = false;
      this.arm(Math.floor((renewed.expiresAt - Date.now()) / 2));
    } catch (error) {
      if (this.signal.aborted) return;
      if (error instanceof AdmissionError && error.transient) {
        this.uncertain = true;
        clearTimeout(this.timer);
        this.arm(Math.min(RETRY_MS, this.lease.expiresAt - Date.now()));
      } else {
        this.end();
      }
    }
  }
}
