import type { IncomingMessage } from "node:http";
import { request } from "node:https";
import {
  AgentSkillsConfirmationSchema,
  AgentSkillsStatusSchema,
  type AgentSkillSelection,
  type DaemonPermission,
} from "@getpaseo/protocol/messages";
import { z } from "zod";
import type { LogicalHost } from "../logical-hosts.js";
import type { WorkerBridgeTarget } from "../logical-host-config.js";
import { workerAdmission } from "../paseo-admission.js";
import { workerBridgeAgent } from "../worker-bridge-tls.js";
import type { OrchestrationSkills } from "./index.js";
import {
  coerceSkillNames,
  coerceSkillSelection,
  createSkillSelectionStore,
} from "./internal/selection-store.js";

const MAX_BODY_BYTES = 32 * 1024;
const TIMEOUT_MS = 10_000;
const replySchema = z.strictObject({
  podUid: z.string(),
  status: AgentSkillsStatusSchema.omit({ selection: true }).strict(),
});
const saveReplySchema = replySchema.extend({
  confirmationRequired: AgentSkillsConfirmationSchema.nullable(),
});

interface SaveCommand {
  op: "save";
  selection: AgentSkillSelection;
  previousSelection: AgentSkillSelection;
  confirmedRemovals: string[];
}

interface StatusCommand {
  op: "status" | "reconcile" | "uninstall";
  selection: AgentSkillSelection;
}

export class WorkerSkillsError extends Error {
  constructor(
    readonly code: "unavailable" | "access_denied" | "handler_error",
    message: string,
  ) {
    super(message);
  }
}

function unavailable(): WorkerSkillsError {
  return new WorkerSkillsError(
    "unavailable",
    "Native orchestration skills are unavailable on the current Worker",
  );
}

async function callWorkerSkills<T extends z.infer<typeof replySchema>>(
  target: WorkerBridgeTarget,
  signal: AbortSignal,
  command: StatusCommand | SaveCommand,
  schema: z.ZodType<T>,
): Promise<T> {
  const url = new URL("/v1/skills", `https://${new URL(target.url).host}`);
  const body = JSON.stringify({ podUid: target.podUid, ...command });
  const length = Buffer.byteLength(body);
  if (length > MAX_BODY_BYTES) throw new Error("Worker skills request exceeds its size limit");
  const requestSignal = AbortSignal.any([signal, AbortSignal.timeout(TIMEOUT_MS)]);
  let response: IncomingMessage | undefined;
  try {
    const agent = await workerBridgeAgent(target, requestSignal);
    response = await new Promise<IncomingMessage>((resolve, reject) => {
      request(
        url,
        {
          agent,
          method: "POST",
          signal: requestSignal,
          headers: { "content-type": "application/json", "content-length": length },
        },
        resolve,
      )
        .once("error", reject)
        .end(body);
    });
    if (response.statusCode === 422) {
      throw new WorkerSkillsError(
        "handler_error",
        "Worker skill files conflict with managed content",
      );
    }
    if (response.statusCode !== 200) throw unavailable();
    const chunks: Buffer[] = [];
    let size = 0;
    for await (const chunk of response as AsyncIterable<Buffer>) {
      size += chunk.length;
      if (size > MAX_BODY_BYTES) throw unavailable();
      chunks.push(chunk);
    }
    const reply = schema.parse(JSON.parse(Buffer.concat(chunks, size).toString("utf8")));
    if (reply.podUid !== target.podUid || requestSignal.aborted) throw unavailable();
    return reply;
  } catch (error) {
    throw error instanceof WorkerSkillsError ? error : unavailable();
  } finally {
    if (response && !response.readableEnded) response.destroy();
  }
}

const services = new WeakMap<LogicalHost, WorkerOrchestrationSkills>();
type WorkerOrchestrationSkills = Pick<
  OrchestrationSkills,
  "getStatus" | "reconcile" | "uninstall" | "saveSelection"
>;

export function workerOrchestrationSkillsForHost(host: LogicalHost): WorkerOrchestrationSkills {
  const existing = services.get(host);
  if (existing) return existing;
  const store = createSkillSelectionStore(host.configStore);
  let queue: Promise<unknown> = Promise.resolve();

  function serialize<T>(
    permission: DaemonPermission,
    run: (target: WorkerBridgeTarget, signal: AbortSignal) => Promise<T>,
  ) {
    const authority = workerAdmission.getStore();
    if (authority?.host !== host) return Promise.reject(unavailable());
    const next = queue.then(async () => {
      const runtime = host.getWorkerRuntime();
      if (!runtime || authority.signal.aborted) throw unavailable();
      // A Session may be shared by multiple sockets; use this request's admission.
      if (!authority.hasPermission(permission)) {
        throw new WorkerSkillsError("access_denied", `Worker skills require ${permission}`);
      }
      const result = await run(await runtime.resolveTarget(), authority.signal);
      if (authority.signal.aborted) throw unavailable();
      return result;
    });
    queue = next.catch(() => undefined);
    return next;
  }

  const converge = (op: StatusCommand["op"]) =>
    serialize(op === "status" ? "daemon.read" : "daemon.manage", async (target, signal) => {
      const selection = await store.get();
      const { status } = await callWorkerSkills(target, signal, { op, selection }, replySchema);
      return { ...status, selection };
    });

  const service: WorkerOrchestrationSkills = {
    getStatus: () => converge("status"),
    reconcile: () => converge("reconcile"),
    uninstall: () => converge("uninstall"),
    saveSelection: (requested, confirmedRemovals) =>
      serialize("daemon.manage", async (target, signal) => {
        const previousSelection = await store.get();
        const selection = coerceSkillSelection(requested);
        const { status, confirmationRequired } = await callWorkerSkills(
          target,
          signal,
          {
            op: "save",
            previousSelection,
            selection,
            confirmedRemovals: coerceSkillNames(confirmedRemovals),
          },
          saveReplySchema,
        );
        if (confirmationRequired) {
          return { ...status, selection: previousSelection, confirmationRequired };
        }
        if (status.ops.length > 0) {
          throw new Error("Worker skills did not converge to the requested selection");
        }
        // Keep the desired selection once the bridge acknowledges convergence, even if the
        // socket detaches. Host retirement waits for this tracked operation before reopening.
        await store.set(selection);
        return { ...status, selection, confirmationRequired: null };
      }),
  };
  services.set(host, service);
  return service;
}
