import { addAbortListener } from "node:events";
import type { ClientRequest, IncomingMessage, OutgoingHttpHeaders, ServerResponse } from "node:http";
import type { Duplex } from "node:stream";

export const SCRIPT_PREVIEW_HEADER = "x-paseo-script-preview";
export type PreviewEndpoint = { response: ServerResponse } | { socket: Duplex; head: Buffer };

const hopHeaders: Record<string, true | undefined> = {
  connection: true, "keep-alive": true, "proxy-authenticate": true, "proxy-authorization": true,
  "proxy-connection": true, te: true, trailer: true, "transfer-encoding": true, upgrade: true,
};

function endPreview(endpoint: PreviewEndpoint, status: number): void {
  if ("response" in endpoint) {
    if (endpoint.response.headersSent) endpoint.response.destroy();
    else endpoint.response.writeHead(status, { "cache-control": "no-store" }).end();
  } else {
    endpoint.socket.end(`HTTP/1.1 ${status} Preview unavailable\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`);
  }
}

export function denyPreview(endpoint: PreviewEndpoint): void {
  endPreview(endpoint, 404);
}

function headersFor(message: IncomingMessage): OutgoingHttpHeaders {
  const headers: OutgoingHttpHeaders = {};
  const nominated = message.headers.connection?.toLowerCase().split(",").map((part) => part.trim());
  for (const [name, value] of Object.entries(message.headers)) {
    if (Object.hasOwn(hopHeaders, name) || nominated?.includes(name) || name === SCRIPT_PREVIEW_HEADER ||
      name === "authorization" || name === "cookie" || name === "set-cookie" || name === "referer" ||
      name === "forwarded" || name.startsWith("x-forwarded-")) continue;
    headers[name] = value;
  }
  return headers;
}

export function previewAuthority(request: IncomingMessage): string | undefined {
  return request.headersDistinct.host?.length === 1 ? request.headers.host : undefined;
}

export function proxyPreview(
  request: IncomingMessage,
  endpoint: PreviewEndpoint,
  signal: AbortSignal,
  open: (path: string, headers: OutgoingHttpHeaders, onResponse: (response: IncomingMessage) => void) => ClientRequest,
  configureHeaders: (headers: OutgoingHttpHeaders, host: string) => void,
): void {
  const path = request.url;
  const host = previewAuthority(request);
  if (signal.aborted || !host || !path?.startsWith("/") || path.startsWith("//") ||
    (!("response" in endpoint) && request.headers.upgrade?.toLowerCase() !== "websocket")) {
    denyPreview(endpoint);
    return;
  }
  const headers = headersFor(request);
  headers.host = host;
  configureHeaders(headers, host);
  if ("socket" in endpoint) {
    headers.connection = "Upgrade";
    headers.upgrade = "websocket";
  }
  const upstream = open(path, headers, (response) => {
    if ("socket" in endpoint) {
      response.destroy();
      endPreview(endpoint, response.statusCode ?? 502);
      return;
    }
    const forwarded = headersFor(response);
    forwarded["referrer-policy"] = "no-referrer";
    forwarded["cache-control"] = "no-store";
    endpoint.response.writeHead(response.statusCode ?? 502, forwarded);
    response.on("error", () => endpoint.response.destroy());
    response.pipe(endpoint.response);
  });
  const downstream = "socket" in endpoint ? endpoint.socket : endpoint.response;
  let upgraded: Duplex | undefined;
  const abort = addAbortListener(signal, () => downstream.destroy());
  downstream.once("close", () => {
    abort[Symbol.dispose]();
    upstream.destroy();
    upgraded?.destroy();
  });
  downstream.on("error", () => downstream.destroy());
  upstream.on("error", () => {
    if (!downstream.destroyed) endPreview(endpoint, 502);
  });
  upstream.on("upgrade", (response, socket, head) => {
    if (!("socket" in endpoint) || downstream.destroyed || signal.aborted ||
      response.headers.upgrade?.toLowerCase() !== "websocket") {
      socket.destroy();
      if (!downstream.destroyed) endPreview(endpoint, 502);
      return;
    }
    upgraded = socket;
    const lines = ["HTTP/1.1 101 Switching Protocols", "Connection: Upgrade", "Upgrade: websocket"];
    for (const [name, value] of Object.entries(headersFor(response))) {
      if (Array.isArray(value)) for (const item of value) lines.push(`${name}: ${item}`);
      else if (value !== undefined) lines.push(`${name}: ${value}`);
    }
    endpoint.socket.write(`${lines.join("\r\n")}\r\n\r\n`);
    if (head.length) endpoint.socket.write(head);
    if (endpoint.head.length) socket.write(endpoint.head);
    socket.on("error", () => endpoint.socket.destroy());
    socket.once("close", () => endpoint.socket.destroy());
    socket.pipe(endpoint.socket);
    endpoint.socket.pipe(socket);
  });
  if ("response" in endpoint) request.pipe(upstream);
  else upstream.end();
}
