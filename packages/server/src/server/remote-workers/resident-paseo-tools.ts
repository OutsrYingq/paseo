import { randomUUID } from "node:crypto";
import type { CallToolResult, StandardSchemaWithJSON } from "@modelcontextprotocol/server";
import type { ProviderPaseoToolsPolicy } from "@getpaseo/protocol/provider-config";
import { isPaseoToolEnabled } from "../agent/paseo-tool-policy.js";
import { addModelVisibleStructuredContent } from "../agent/tools/paseo-tool-serialization.js";
import {
  RemotePaseoToolsEvents,
  type RemotePaseoToolsEvent,
  type RemotePaseoToolsOperation,
  type RemotePaseoToolsResult,
} from "./remote-paseo-tools-protocol.js";
import type { ResidentAgentMcp, ResidentMcpBinding } from "./resident-voice-mcp.js";

type Bind = Extract<RemotePaseoToolsOperation, { kind: "paseoToolsBind" }>;
type Binding = { id: string; stop: AbortController; registration?: ResidentMcpBinding };
type OperationResult<T extends RemotePaseoToolsOperation> =
  T extends Bind ? ResidentMcpBinding["descriptor"] | null : null;

export function openResidentPaseoTools({ mcp, publish, signal, resolvePolicy }: {
  mcp: ResidentAgentMcp;
  publish(event: RemotePaseoToolsEvent): void;
  signal: AbortSignal;
  resolvePolicy(): { enabled: boolean; providerPolicy?: ProviderPaseoToolsPolicy };
}) {
  const bindings = new Map<string, Binding>();
  const pending = new Map<string, {
    agentId: string;
    bindingId: string;
    finish(result: RemotePaseoToolsResult): void;
  }>();
  let closed = false;

  function unbind(agentId: string, bindingId?: string) {
    const binding = bindings.get(agentId);
    if (!binding || (bindingId !== undefined && binding.id !== bindingId)) return;
    bindings.delete(agentId);
    binding.stop.abort();
    binding.registration?.revoke();
  }

  function close() {
    closed = true;
    signal.removeEventListener("abort", close);
    for (const agentId of bindings.keys()) unbind(agentId);
  }
  if (signal.aborted) close();
  else signal.addEventListener("abort", close, { once: true });

  async function bind({ agentId, bindingId, tools }: Bind) {
    const policy = resolvePolicy();
    if (closed) throw new Error("worker_paseo_tools_closed");
    if (!policy.enabled || !tools.some(({ name }) => isPaseoToolEnabled(policy.providerPolicy, name))) {
      unbind(agentId);
      return null;
    }
    const previous = bindings.get(agentId);
    const stop = new AbortController();
    const binding: Binding = { id: bindingId, stop, registration: previous?.registration };
    bindings.set(agentId, binding);
    previous?.stop.abort();
    try {
      await mcp.start();
      stop.signal.throwIfAborted();
    } catch (error) {
      if (bindings.get(agentId) === binding) unbind(agentId);
      throw error;
    }
    // Register first to retain the existing descriptor across a refresh.
    binding.registration = mcp.registerPaseoTools(agentId, (server) => {
      const policy = resolvePolicy();
      if (!policy.enabled || stop.signal.aborted) return;
      for (const { name, title, description, inputSchema } of tools) {
        if (!isPaseoToolEnabled(policy.providerPolicy, name)) continue;
        const schema: StandardSchemaWithJSON = {
          "~standard": {
            version: 1,
            vendor: "paseo",
            jsonSchema: { input: () => inputSchema, output: () => inputSchema },
            validate: (value) => ({ value }),
          },
        };
        server.registerTool(name, {
          title,
          description,
          // Input is validated by the authoritative Zod catalog on Central.
          inputSchema: schema,
        }, async (input, context) => {
          const policy = resolvePolicy();
          if (!policy.enabled || !isPaseoToolEnabled(policy.providerPolicy, name)) {
            throw new Error("worker_paseo_tool_disabled");
          }
          const callSignal = context?.mcpReq?.signal;
          const signal = callSignal ? AbortSignal.any([stop.signal, callSignal]) : stop.signal;
          return request(agentId, bindingId, name, input, signal);
        });
      }
    });
    return binding.registration.descriptor;
  }

  function request(agentId: string, bindingId: string, tool: string, input: unknown, stop: AbortSignal) {
    stop.throwIfAborted();
    const args = RemotePaseoToolsEvents[0].shape.input.parse(input);
    const requestId = randomUUID();
    return new Promise<CallToolResult>((resolve, reject) => {
      const abort = () => finish({ ok: false, error: "worker_paseo_tool_cancelled" });
      const finish = (result: RemotePaseoToolsResult) => {
        if (!pending.delete(requestId)) return;
        clearTimeout(timeout);
        stop.removeEventListener("abort", abort);
        if (result.ok) resolve(addModelVisibleStructuredContent(result.result) as CallToolResult);
        else reject(new Error(result.error));
      };
      const timeout = setTimeout(() => finish({ ok: false, error: "worker_paseo_tool_timeout" }), 60_000);
      pending.set(requestId, { agentId, bindingId, finish });
      stop.addEventListener("abort", abort, { once: true });
      try {
        publish({ type: "paseoToolsAction", agentId, bindingId, requestId, tool, input: args });
      } catch (error) {
        finish({ ok: false, error: error instanceof Error ? error.message : "worker_paseo_tool_failed" });
      }
    });
  }

  function execute<T extends RemotePaseoToolsOperation>(operation: T): Promise<OperationResult<T>>;
  async function execute(operation: RemotePaseoToolsOperation) {
      switch (operation.kind) {
        case "paseoToolsBind":
          return bind(operation);
        case "paseoToolsUnbind":
          unbind(operation.agentId, operation.bindingId);
          return null;
        case "paseoToolsResult": {
          const request = pending.get(operation.requestId);
          if (request?.agentId === operation.agentId && request.bindingId === operation.bindingId) {
            request.finish(operation.result);
          }
          return null;
        }
      }
  }
  return { execute, close };
}
