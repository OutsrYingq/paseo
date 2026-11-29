import { randomBytes } from "node:crypto";
import { request as httpsRequest, type Agent } from "node:https";
import type { IncomingMessage } from "node:http";
import { isIP } from "node:net";
import type { WorkerBinding, WorkerLease } from "./leases.js";
import {
  SCRIPT_PREVIEW_HEADER, denyPreview, previewAuthority, proxyPreview, type PreviewEndpoint,
} from "./script-preview-proxy.js";
import { createWorkerTlsAgent, type WorkerTlsClientOptions } from "./worker-tls.js";

const dnsZone = /^(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z](?:[a-z0-9-]{0,61}[a-z0-9])?$/;

interface PreviewUpstream {
  url: URL;
  agent: Agent;
  signal: AbortSignal;
  binding: WorkerBinding;
}

export function createCentralPreview(baseUrl: string, workerTls: WorkerTlsClientOptions) {
  const base = new URL(baseUrl);
  const zone = base.hostname;
  // The capability occupies exactly one label under the operator's TLS wildcard.
  if (base.origin + "/" !== base.href || base.protocol !== "https:" || base.port ||
    zone.length > 220 || !dnsZone.test(zone)) {
    throw new Error("previewBaseUrl must be an HTTPS DNS origin without a port or path");
  }

  function upstreamFor(lease: WorkerLease, connection: AbortSignal): PreviewUpstream {
    const { endpoint, certFingerprint256, workerId, podUid, serverId } = lease.execution.target;
    const url = new URL(endpoint);
    url.protocol = "https:";
    const agent = createWorkerTlsAgent(workerTls, certFingerprint256);
    const signal = AbortSignal.any([lease.signal, lease.execution.signal, connection]);
    signal.addEventListener("abort", () => agent.destroy(), { once: true });
    return { url, agent, signal, binding: { workerId, podUid, serverId } };
  }

  type Route = { lease: WorkerLease; upstream: PreviewUpstream; header: string };
  const routes = new Map<string, Route>();
  const grants = new WeakMap<WorkerLease, { upstream: PreviewUpstream; hostByScript: Map<string, string> }>();

  function issue(lease: WorkerLease, connection: AbortSignal, workspaceId: string, scriptName: string) {
    if (lease.signal.aborted || lease.execution.signal.aborted || connection.aborted ||
      lease.grant.expiresAt <= Date.now() ||
      (lease.grant.scope !== "owner" && !lease.grant.scope.includes("workspace.read"))) return null;
    let grant = grants.get(lease);
    if (!grant || grant.upstream.signal.aborted) {
      const upstream = upstreamFor(lease, connection);
      const hostByScript = new Map<string, string>();
      grant = { upstream, hostByScript };
      grants.set(lease, grant);
      upstream.signal.addEventListener("abort", () => {
        for (const host of hostByScript.values()) routes.delete(host);
        hostByScript.clear();
      }, { once: true });
    }
    const key = JSON.stringify([workspaceId, scriptName]);
    let host = grant.hostByScript.get(key);
    if (!host) {
      host = `${randomBytes(16).toString("hex")}.${zone}`;
      grant.hostByScript.set(key, host);
      const header = Buffer.from(JSON.stringify({
        host, workspaceId, scriptName, binding: grant.upstream.binding,
      })).toString("base64url");
      routes.set(host, { lease, upstream: grant.upstream, header });
    }
    return `https://${host}`;
  }

  function handle(request: IncomingMessage, endpoint: PreviewEndpoint): boolean {
    const hostname = request.headers.host?.toLowerCase().replace(/:\d+$/, "").replace(/\.$/, "");
    if (!hostname || (hostname !== zone && !hostname.endsWith(`.${zone}`))) return false;
    const host = previewAuthority(request);
    const route = host ? routes.get(host) : undefined;
    if (!route || route.lease.grant.expiresAt <= Date.now() || route.upstream.signal.aborted) {
      denyPreview(endpoint);
      return true;
    }
    const { url, agent, signal } = route.upstream;
    proxyPreview(request, endpoint, signal, (path, headers, onResponse) => httpsRequest(url, {
      agent, path, method: request.method, headers,
      // The public Host is for the app, never for SNI or worker certificate verification.
      servername: isIP(url.hostname.replace(/^\[|\]$/g, "")) ? "" : url.hostname,
    }, onResponse), (headers) => {
      headers[SCRIPT_PREVIEW_HEADER] = route.header;
    });
    return true;
  }

  return { issue, handle };
}
