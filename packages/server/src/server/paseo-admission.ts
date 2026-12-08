import { AsyncLocalStorage } from "node:async_hooks";
import { readFile } from "node:fs/promises";
import type { IncomingMessage } from "node:http";
import { request, type RequestOptions } from "node:https";
import { join } from "node:path";
import { createSecureContext, type ConnectionOptions, type SecureContext } from "node:tls";
import { DaemonPermissionSchema, type DaemonPermission } from "@getpaseo/protocol/messages";
import { z } from "zod";
import { parsePaseoAdmissionOrigin, type PaseoAdmissionConfig } from "./config-environment.js";
import type { LogicalHost } from "./logical-hosts.js";
import type { WorkerBridgeTarget } from "./logical-host-config.js";

const REQUEST_TIMEOUT_MS = 8_000;
const MAX_RESPONSE_BYTES = 32 * 1024;
const WorkerId = z.string().regex(/^ctr-[a-f0-9]{12}$/);
const Revision = z.number().int().positive().max(Number.MAX_SAFE_INTEGER);
const ObservationVersion = z.object({ epoch: Revision, sequence: Revision }).strict();
export type PaseoObservationVersion = z.infer<typeof ObservationVersion>;
const PurgedWorkersResponse = z
  .object({
    version: ObservationVersion,
    workerIds: z.array(WorkerId).max(1024),
  })
  .strict();
const PodUid = z.string().regex(/^[a-z0-9-]+$/);
const ObservedWorker = { revision: Revision, agentConversationsRevision: Revision.optional() };
const WorkerState = z.discriminatedUnion("state", [
  z.object({ ...ObservedWorker, state: z.literal("released") }).strict(),
  z.object({ ...ObservedWorker, state: z.literal("unknown") }).strict(),
  z.object({ ...ObservedWorker, state: z.literal("connected"), podUid: PodUid }).strict(),
  z.object({ ...ObservedWorker, state: z.literal("unreachable"), podUid: PodUid }).strict(),
]);
const WorkerSnapshot = z
  .object({
    version: ObservationVersion,
    workers: z.record(WorkerId, WorkerState),
  })
  .strict();
export type PaseoWorkerSnapshot = z.infer<typeof WorkerSnapshot>;

export function comparePaseoObservations(a: PaseoObservationVersion, b: PaseoObservationVersion) {
  return a.epoch - b.epoch || a.sequence - b.sequence;
}
const WorkerProvider = z.enum(["codex", "omp"]);
const WorkerProviders = z
  .array(WorkerProvider)
  .min(1)
  .max(WorkerProvider.options.length)
  .refine((providers) => providers.length === new Set(providers).size)
  .transform((providers) => providers.sort())
  .readonly();

const Admission = z.object({
  version: ObservationVersion,
  revision: Revision,
  workerId: WorkerId,
  serverId: z.string().regex(/^srv_[A-Za-z0-9_-]{12}$/),
  target: z.object({
    url: z
      .string()
      .url()
      .regex(/^wss:\/\/[^/?#@\\\s]+\/v1\/process$/),
    podUid: z.string().regex(/^[a-z0-9-]+$/),
    tlsServerName: z.string().regex(/^[a-z0-9.-]+$/),
  }),
  terminalUrl: z
    .string()
    .url()
    .regex(/^https:\/\/[a-z0-9.-]+:4602\/v1\/terminal$/)
    .optional(),
  workerSkillsVersion: z.literal("1").optional(),
  agentConversationsVersion: z.literal("1").optional(),
  workerProviders: WorkerProviders,
  permissions: z.array(DaemonPermissionSchema),
});

export type PaseoAdmission = z.infer<typeof Admission>;

const AdmissionRejection = z.object({
  code: z.enum([
    "invalid_request",
    "incompatible_admission_protocol",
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

  async admit(host: string, password: string, parent?: AbortSignal): Promise<PaseoAdmission> {
    if (!host || Buffer.byteLength(host) > 253 || !password || Buffer.byteLength(password) > 1024) {
      throw new AdmissionError("invalid_credentials");
    }
    const { status, output } = await this.post(
      "/internal/paseo/v1/remote-admit",
      { mode: "online-v2", host, password },
      parent,
    );
    if (status !== 200) {
      const rejection = AdmissionRejection.safeParse(output);
      throw new AdmissionError(rejection.success ? rejection.data.code : "invalid_response");
    }
    const result = Admission.safeParse(output);
    if (!result.success) throw new AdmissionError("invalid_response");
    if (
      result.data.terminalUrl &&
      result.data.terminalUrl !== `https://${result.data.target.tlsServerName}:4602/v1/terminal`
    )
      throw new AdmissionError("invalid_response");
    return result.data;
  }

  async purgedWorkers(workerIds: ReadonlySet<string>, signal: AbortSignal) {
    const { status, output } = await this.post(
      "/internal/paseo/v1/purged-workers",
      { workerIds: [...workerIds] },
      signal,
    );
    const result = PurgedWorkersResponse.safeParse(output);
    if (
      status !== 200 ||
      !result.success ||
      result.data.workerIds.some((id) => !workerIds.has(id))
    ) {
      throw new AdmissionError("invalid_response");
    }
    return result.data;
  }

  async *watchWorkerStates(signal: AbortSignal): AsyncGenerator<PaseoWorkerSnapshot | null> {
    const response = await new Promise<IncomingMessage>((resolve, reject) => {
      const options: RequestOptions & Pick<ConnectionOptions, "secureContext"> = {
        agent: false,
        secureContext: this.secureContext,
        rejectUnauthorized: true,
        signal,
      };
      const req = request(
        new URL("/internal/paseo/v1/worker-states", this.origin),
        options,
        resolve,
      );
      req.once("error", reject);
      req.setTimeout(45_000, () => req.destroy(new Error("Worker state stream timed out")));
      req.end();
    });
    try {
      if (
        response.statusCode !== 200 ||
        response.headers["content-type"] !== "application/x-ndjson"
      ) {
        throw new AdmissionError("invalid_response");
      }
      response.setEncoding("utf8");
      let pending = "";
      for await (const chunk of response as AsyncIterable<string>) {
        pending += chunk;
        let end: number;
        while ((end = pending.indexOf("\n")) !== -1) {
          if (end > 1024 * 1024) throw new AdmissionError("invalid_response");
          const value: unknown = JSON.parse(pending.slice(0, end));
          pending = pending.slice(end + 1);
          yield value === null ? null : WorkerSnapshot.parse(value);
        }
        if (pending.length > 1024 * 1024) throw new AdmissionError("invalid_response");
      }
    } finally {
      response.destroy();
    }
  }

  bridgeTarget({ target }: PaseoAdmission): WorkerBridgeTarget {
    return {
      ...target,
      workerCaFile: join(this.bridgeDirectory, "worker-ca.pem"),
      clientCertFile: join(this.bridgeDirectory, "client.pem"),
      clientKeyFile: join(this.bridgeDirectory, "client.key"),
    };
  }

  async requestAgentConversations(
    target: Pick<PaseoAdmission, "workerId" | "target">,
    suffix: string,
    signal: AbortSignal,
    payload?: object,
  ): Promise<{ status: number | undefined; output: unknown }> {
    return this.requestJson(
      `/internal/paseo/v1/workers/${target.workerId}/agent-conversations${suffix}`,
      payload,
      signal,
      { "x-ap-pod-uid": target.target.podUid },
      16 * 1024 * 1024,
      payload !== undefined,
    );
  }

  private async post(
    path: string,
    payload: object,
    parent?: AbortSignal,
  ): Promise<{ status: number | undefined; output: unknown }> {
    return this.requestJson(path, payload, parent, { "ap-paseo-worker-skills": "1" });
  }

  private async requestJson(
    path: string,
    payload: object | undefined,
    parent: AbortSignal | undefined,
    headers: Record<string, string>,
    maxBytes = MAX_RESPONSE_BYTES,
    conversationWrite = false,
  ): Promise<{ status: number | undefined; output: unknown }> {
    const timeout = AbortSignal.timeout(REQUEST_TIMEOUT_MS);
    const signal = parent ? AbortSignal.any([parent, timeout]) : timeout;
    const body = payload === undefined ? undefined : JSON.stringify(payload);
    let status: number | undefined;
    let output: unknown;
    try {
      const options: RequestOptions & Pick<ConnectionOptions, "secureContext"> = {
        method: body === undefined ? "GET" : "POST",
        agent: false,
        secureContext: this.secureContext,
        rejectUnauthorized: true,
        signal,
        headers: {
          ...headers,
          ...(body === undefined
            ? {}
            : {
                "content-type": "application/json",
                "content-length": Buffer.byteLength(body),
              }),
        },
      };
      const url = new URL(path, this.origin);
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
        if (size > maxBytes) throw new AdmissionError("invalid_response");
        chunks.push(chunk);
      }
      output = JSON.parse(Buffer.concat(chunks, size).toString("utf8"));
    } catch (error) {
      if (conversationWrite && status !== undefined) {
        parent?.throwIfAborted();
        return { status, output: undefined };
      }
      if (error instanceof AdmissionError) throw error;
      // Once CP sent a rejection, a malformed body remains a rejection.
      const unavailable =
        status === undefined || (status === 200 && !(error instanceof SyntaxError));
      throw new AdmissionError(unavailable ? "temporarily_unavailable" : "invalid_response");
    }
    parent?.throwIfAborted();
    return { status, output };
  }
}

export function sameWorkerTarget(
  a: Pick<PaseoAdmission, "workerId" | "serverId" | "target" | "workerProviders">,
  b: PaseoAdmission,
): boolean {
  return (
    a.workerId === b.workerId &&
    a.serverId === b.serverId &&
    a.target.podUid === b.target.podUid &&
    a.target.url === b.target.url &&
    a.target.tlsServerName === b.target.tlsServerName &&
    a.workerProviders.includes("codex") === b.workerProviders.includes("codex") &&
    a.workerProviders.includes("omp") === b.workerProviders.includes("omp")
  );
}

export const workerAdmission = new AsyncLocalStorage<WorkerAuthority>();

/** An admitted operation can run until its Worker generation is retired. */
export class WorkerAuthority {
  constructor(
    readonly host: LogicalHost,
    private readonly permissions: readonly DaemonPermission[],
  ) {}

  get signal(): AbortSignal {
    return this.host.signal;
  }

  get allowsWork(): boolean {
    return !this.signal.aborted;
  }

  hasPermission(permission: DaemonPermission): boolean {
    return this.allowsWork && this.permissions.includes(permission);
  }

  track<T>(operation: Promise<T>, cancel?: () => void): Promise<T> {
    if (!cancel) return this.host.track(operation);
    if (this.signal.aborted) cancel();
    else this.signal.addEventListener("abort", cancel, { once: true });
    const detach = () => this.signal.removeEventListener("abort", cancel);
    void operation.then(detach, detach);
    return this.host.track(operation);
  }

  assertAllowed(): void {
    if (!this.allowsWork) throw new Error("Worker generation was retired");
  }
}
