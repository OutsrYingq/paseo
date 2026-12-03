import { createInterface } from "node:readline";
import {
  negotiateProviderCapabilities,
  parseProviderEvent,
  type ProviderEvent,
  type ProviderInput,
  type ProviderRegistration,
} from "@getpaseo/plugin/server/provider";
import { z } from "zod";
import type { CustomOmpDefinition } from "./paseo-admission.js";
import type { WorkerBridgeProcess, WorkerLaunch } from "./worker-bridge-process.js";

const refSchema = z.object({
  configId: z.string().regex(/^[a-z0-9][a-z0-9-]{0,62}$/),
  revision: z.number().int().positive(),
});
const capabilities = [
  "prompt.message",
  "prompt.command",
  "session.persistence",
  "session.configure",
  "permission",
] as const;

function choiceId(ref: z.infer<typeof refSchema>) {
  return `${ref.configId}@${ref.revision}`;
}

function selectDefinition(
  catalog: readonly CustomOmpDefinition[],
  { config, persistence }: Extract<ProviderInput, { type: "session.open" }>,
) {
  const explicit = refSchema.safeParse(config.providerOptions);
  if (persistence) {
    const saved = refSchema.parse(persistence.data);
    if (explicit.success && choiceId(explicit.data) !== choiceId(saved)) {
      throw new Error(`Stored Custom OMP definition is ${choiceId(saved)}`);
    }
    return findDefinition(catalog, choiceId(saved));
  }
  return findDefinition(catalog, explicit.success ? choiceId(explicit.data) : config.model);
}

function findDefinition(catalog: readonly CustomOmpDefinition[], id: string | undefined) {
  if (!id) throw new Error("Select a Custom OMP Agent version");
  const selected = catalog.find((definition) => choiceId(definition) === id);
  if (!selected) throw new Error(`Custom OMP definition ${id} is unavailable on this Worker`);
  return selected;
}

export function createWorkerCustomOmp(
  getCatalog: () => readonly CustomOmpDefinition[],
  launch: (input: WorkerLaunch) => WorkerBridgeProcess,
): ProviderRegistration {
  return {
    id: "ap-omp",
    label: "Custom OMP Agent",
    async connect(request) {
      const sessions = new Map<string, { process: WorkerBridgeProcess; closeRequestId?: string }>();
      const listeners = new Set<(event: ProviderEvent) => void>();
      function emit(event: ProviderEvent) {
        for (const listener of listeners) listener(event);
      }
      function open(input: Extract<ProviderInput, { type: "session.open" }>) {
        const { sessionId, requestId, config, persistence, history } = input;
        const { configId, revision, model } = selectDefinition(getCatalog(), input);
        if (sessions.has(sessionId)) throw new Error("Custom OMP Agent already has a live writer");
        const process = launch({
          launch: "omp-custom-agent",
          writerKey: sessionId,
          cwd: config.cwd,
          customOmp: { configId, revision },
        });
        const session: { process: WorkerBridgeProcess; closeRequestId?: string } = { process };
        const closeEvents: ProviderEvent[] = [];
        sessions.set(sessionId, session);
        let ready = false;
        let openFailure: Extract<ProviderEvent, { type: "request.failed" }> | undefined;
        let reaped = false;
        let failure = "Custom OMP Worker runner exited";
        const lines = createInterface({ input: process.stdout });
        process.stderr.resume();
        process.once("exit", () => {
          reaped = true;
        });
        process.on("error", (error) => {
          failure = error.message;
        });
        lines.on("line", (line) => {
          try {
            const event = parseProviderEvent(JSON.parse(line));
            if (!event || ("sessionId" in event && event.sessionId !== sessionId)) {
              throw new Error("Unexpected Custom OMP Worker event");
            }
            if (event.type === "session.ready") ready = true;
            if (event.type === "request.failed" && event.requestId === requestId) {
              openFailure = event;
              process.stdin.end();
              return;
            }
            if (event.type === "session.runtime_failed") {
              void process
                .terminate()
                .catch(() => undefined)
                .finally(() => emit(event));
              return;
            }
            if (
              event.type === "session.closed" ||
              ("requestId" in event && event.requestId === session.closeRequestId)
            ) {
              closeEvents.push(event);
              return;
            }
            emit(event);
          } catch {
            void process.terminate().catch(() => undefined);
          }
        });
        void process.closed.then(() => {
          lines.close();
          if (sessions.get(sessionId) === session) sessions.delete(sessionId);
          if (reaped && closeEvents.length) {
            for (const event of closeEvents) emit(event);
            return undefined;
          }
          if (session.closeRequestId && !reaped) {
            emit({
              type: "request.failed",
              requestId: session.closeRequestId,
              error: { message: failure },
            });
          }
          if (openFailure) {
            emit(openFailure);
            return undefined;
          }
          if (!ready) emit({ type: "request.failed", requestId, error: { message: failure } });
          else if (!process.intentionallyTerminated)
            emit({ type: "session.runtime_failed", sessionId, error: { message: failure } });
          return undefined;
        });
        process.writeNative(
          `${JSON.stringify({
            type: "session.open",
            sessionId,
            requestId,
            history,
            persistence,
            config: {
              cwd: config.cwd,
              model,
              mode: config.mode,
              thinkingOption: config.thinkingOption,
              providerOptions: { configId, revision },
              persist: true,
              env: {},
              mcpServers: {},
              settings: {},
            },
          } satisfies ProviderInput)}\n`,
        );
      }
      return {
        version: 1,
        capabilities: negotiateProviderCapabilities(request.capabilities, capabilities),
        onEvent(listener) {
          listeners.add(listener);
          return () => {
            listeners.delete(listener);
          };
        },
        async send(input) {
          if (input.type === "catalog") {
            const models = getCatalog().map((definition) => ({
              id: choiceId(definition),
              label: `${definition.name} · v${definition.revision} · ${definition.model}`,
            }));
            emit({ type: "catalog", requestId: input.requestId, catalog: { models, modes: [] } });
            return;
          }
          if (input.type === "session.open") {
            try {
              open(input);
            } catch (error) {
              emit({
                type: "request.failed",
                requestId: input.requestId,
                error: { message: error instanceof Error ? error.message : String(error) },
              });
            }
            return;
          }
          if (!("sessionId" in input)) return;
          const session = sessions.get(input.sessionId);
          if (!session) throw new Error("Custom OMP Worker runner is unavailable");
          if (input.type === "session.close") session.closeRequestId = input.requestId;
          session.process.writeNative(`${JSON.stringify(input)}\n`);
          if (input.type === "session.close") session.process.stdin.end();
        },
        async close() {
          await Promise.all([...sessions.values()].map(({ process }) => process.terminate()));
        },
      };
    },
  };
}
