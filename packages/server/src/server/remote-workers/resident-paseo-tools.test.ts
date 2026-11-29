import { randomUUID } from "node:crypto";
import { expect, test } from "vitest";
import type { RemotePaseoToolsEvent } from "./remote-paseo-tools-protocol.js";
import { openResidentPaseoTools } from "./resident-paseo-tools.js";
import { createResidentVoiceMcp, type ResidentMcpBinding } from "./resident-voice-mcp.js";

test("a delayed unbind or result cannot revoke or complete a newer Paseo MCP call", async () => {
  const connection = new AbortController();
  const mcp = createResidentVoiceMcp();
  const published = Promise.withResolvers<RemotePaseoToolsEvent>();
  const resident = openResidentPaseoTools({
    mcp,
    publish: published.resolve,
    signal: connection.signal,
    resolvePolicy: () => ({ enabled: true }),
  });
  const agentId = "agent-1";
  const first = randomUUID();
  const second = randomUUID();
  function bind(bindingId: string) {
    return resident.execute({
      kind: "paseoToolsBind",
      agentId,
      bindingId,
      provider: "codex",
      tools: [{ name: "list_hosts", description: "List this Host", inputSchema: { type: "object" } }],
    });
  }
  function rpc(endpoint: ResidentMcpBinding["descriptor"], method: string, params?: object) {
    return fetch(endpoint.url, {
      method: "POST",
      headers: {
        authorization: `Bearer ${endpoint.token}`,
        "content-type": "application/json",
        accept: "application/json, text/event-stream",
        "mcp-protocol-version": "2025-06-18",
      },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
    });
  }
  try {
    await bind(first);
    const endpoint = await bind(second);
    if (!endpoint) throw new Error("Paseo MCP unavailable");
    await resident.execute({ kind: "paseoToolsUnbind", agentId, bindingId: first });
    const call = rpc(endpoint, "tools/call", { name: "list_hosts", arguments: {} });
    const event = await Promise.race([published.promise, call.then(() => { throw new Error("Call ended before dispatch"); })]);
    expect(event).toMatchObject({ agentId, bindingId: second, tool: "list_hosts" });
    await resident.execute({
      kind: "paseoToolsResult", agentId, bindingId: first, requestId: event.requestId,
      result: { ok: true, result: { content: [{ type: "text", text: "unrelated-result" }] } },
    });
    await resident.execute({ kind: "paseoToolsUnbind", agentId, bindingId: second });
    expect(await (await call).text()).toContain("worker_paseo_tool_cancelled");
    expect((await rpc(endpoint, "tools/list")).status).toBe(401);
  } finally {
    connection.abort();
    await mcp.close();
  }
});
