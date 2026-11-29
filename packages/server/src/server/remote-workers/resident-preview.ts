import type { IncomingMessage } from "node:http";
import { z } from "zod";
import { requestLocalService } from "../local-service-connection.js";
import type { ServiceProxySubsystem } from "../service-proxy.js";
import { sameWorkerBinding, WorkerBindingSchema, type WorkerBinding } from "./leases.js";
import {
  SCRIPT_PREVIEW_HEADER, denyPreview, previewAuthority, proxyPreview, type PreviewEndpoint,
} from "./script-preview-proxy.js";

const targetSchema = z.strictObject({
  binding: WorkerBindingSchema,
  host: z.string().min(1),
  workspaceId: z.string().min(1),
  scriptName: z.string().min(1),
});

type ResidentPreviewTarget = z.infer<typeof targetSchema>;

export function readResidentPreview(
  request: IncomingMessage, ownBinding: WorkerBinding,
): ResidentPreviewTarget | null {
  const header = request.headers[SCRIPT_PREVIEW_HEADER];
  if (typeof header !== "string" || request.headersDistinct[SCRIPT_PREVIEW_HEADER]?.length !== 1) return null;
  let value: unknown;
  try {
    value = JSON.parse(Buffer.from(header, "base64url").toString("utf8"));
  } catch {
    return null;
  }
  const result = targetSchema.safeParse(value);
  return result.success && result.data.host === previewAuthority(request) &&
    sameWorkerBinding(result.data.binding, ownBinding) ? result.data : null;
}

export type ResidentScriptPreview = (
  target: ResidentPreviewTarget, request: IncomingMessage, endpoint: PreviewEndpoint,
) => Promise<void>;

export function createResidentPreview(
  serviceProxy: ServiceProxySubsystem,
  workspaceAvailable: (workspaceId: string) => Promise<boolean>,
  signal: AbortSignal,
): ResidentScriptPreview {
  return async ({ workspaceId, scriptName }, request, endpoint) => {
    if (signal.aborted || !(await workspaceAvailable(workspaceId))) return denyPreview(endpoint);
    const route = serviceProxy.getWorkspaceHealthTargets(workspaceId).find((entry) => entry.scriptName === scriptName);
    if (!route) return denyPreview(endpoint);
    proxyPreview(request, endpoint, signal, (path, headers, onResponse) => requestLocalService({
      port: route.port,
      path,
      method: request.method,
      headers,
    }, onResponse), (headers, host) => {
      headers["x-forwarded-host"] = host;
      headers["x-forwarded-proto"] = "https";
    });
  };
}
