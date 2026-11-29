import type {
  SessionInboundMessage,
  SessionOutboundMessage,
  WorkspaceScriptPayload,
} from "@getpaseo/protocol/messages";
import type { WorkerConnection } from "./worker-connection.js";

export type RemoteScriptRequest = Extract<
  SessionInboundMessage,
  {
    type:
      | "workspace.script.list.request"
      | "workspace.script.start.request"
      | "workspace.script.stop.request"
      | "start_workspace_script_request";
  }
>;

export function createRemoteScripts(connection: WorkerConnection) {
  const list = (workspaceId: string) => connection.call({ kind: "scriptList", workspaceId });
  return {
    list,
    async dispatch(request: RemoteScriptRequest): Promise<SessionOutboundMessage> {
      const { requestId, workspaceId } = request;
      const base = { requestId, workspaceId };
      let error: string | null = null;
      if (request.type === "workspace.script.list.request") {
        let scripts: WorkspaceScriptPayload[] = [];
        try {
          scripts = await list(workspaceId);
        } catch (err) {
          error = err instanceof Error ? err.message : String(err);
        }
        return { type: "workspace.script.list.response", payload: { ...base, scripts, error } };
      }

      const { scriptName } = request;
      const kind = request.type === "workspace.script.stop.request" ? "scriptStop" : "scriptStart";
      let script: WorkspaceScriptPayload | null = null;
      try {
        script = await connection.call({ kind, workspaceId, scriptName });
      } catch (err) {
        error = err instanceof Error ? err.message : String(err);
      }
      if (request.type === "start_workspace_script_request") {
        return {
          type: "start_workspace_script_response",
          payload: { ...base, scriptName, terminalId: script?.terminalId ?? null, error },
        };
      }
      return {
        type: kind === "scriptStop" ? "workspace.script.stop.response" : "workspace.script.start.response",
        payload: { ...base, scriptName, script, error },
      };
    },
  };
}

export function projectRemoteScriptPreviews(
  message: SessionOutboundMessage,
  issue: (workspaceId: string, scriptName: string) => string | null,
): SessionOutboundMessage {
  function script(workspaceId: string, value: WorkspaceScriptPayload): WorkspaceScriptPayload {
    if (value.type !== "service" || value.lifecycle !== "running" || value.port === null) return value;
    const url = issue(workspaceId, value.scriptName);
    return url ? { ...value, localProxyUrl: null, publicProxyUrl: url, proxyUrl: url } : value;
  }

  function workspace<T extends { id: string; scripts?: WorkspaceScriptPayload[] }>(value: T): T {
    return value.scripts?.length
      ? { ...value, scripts: value.scripts.map((entry) => script(value.id, entry)) }
      : value;
  }

  function list<T extends { workspaceId: string; scripts?: WorkspaceScriptPayload[] }>(payload: T): T {
    return payload.scripts?.length
      ? { ...payload, scripts: payload.scripts.map((entry) => script(payload.workspaceId, entry)) }
      : payload;
  }

  switch (message.type) {
    case "workspace.script.list.response":
      return { ...message, payload: list(message.payload) };
    case "script_status_update":
      return { ...message, payload: list(message.payload) };
    case "workspace.script.start.response":
    case "workspace.script.stop.response": {
      const { payload } = message;
      return { ...message, payload: {
        ...payload, script: payload.script && script(payload.workspaceId, payload.script),
      } };
    }
    case "fetch_workspaces_response":
      return { ...message, payload: { ...message.payload, entries: message.payload.entries.map(workspace) } };
    case "workspace_update":
      if (message.payload.kind !== "upsert") return message;
      return { ...message, payload: { ...message.payload, workspace: workspace(message.payload.workspace) } };
    case "open_project_response":
      return { ...message, payload: {
        ...message.payload, workspace: message.payload.workspace && workspace(message.payload.workspace),
      } };
    default:
      return message;
  }
}
