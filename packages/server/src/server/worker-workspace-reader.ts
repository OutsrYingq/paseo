import type { IncomingMessage } from "node:http";
import { Agent, get } from "node:https";
import { posix } from "node:path";
import { z } from "zod";
import {
  describeWorkerExplorerFile,
  type FileExplorerDirectory,
  type FileExplorerFileBytes,
} from "./file-explorer/service.js";
import type { WorkerBridgeTarget } from "./logical-host-config.js";
import { loadWorkerBridgeTlsOptions } from "./worker-bridge-tls.js";

const TIMEOUT_MS = 10_000;
const MAX_FILE_BYTES = 1_048_576;
const MAX_ENTRIES = 512;
// Bounds the encoded listing as well as the number of decoded entries.
const MAX_ENTRIES_BYTES = 1_048_576;
const ModifiedAt = z.iso.datetime({ offset: true });
const Entries = z.object({
  entries: z.array(
    z.object({
      name: z.string().min(1),
      kind: z.enum(["file", "directory"]),
      size: z.int().nonnegative(),
      modifiedAt: ModifiedAt,
    }),
  ),
});

const STATUS_ERRORS = {
  400: "Invalid Worker workspace path or file request",
  404: "File or folder no longer exists",
  409: "Worker bridge Pod UID mismatch",
  413: "Worker workspace response exceeds its limit",
  500: "Worker workspace I/O failed",
  503: "Worker bridge unavailable",
} as const;

class WorkerWorkspaceReadError extends Error {
  constructor(
    readonly status: keyof typeof STATUS_ERRORS,
    message: string = STATUS_ERRORS[status],
    options?: ErrorOptions,
  ) {
    super(message, options);
  }
}

interface ReadLocation {
  cwd: string;
  path: string;
  signal: AbortSignal;
}

export async function listWorkerWorkspaceEntries(
  target: WorkerBridgeTarget,
  location: ReadLocation,
): Promise<FileExplorerDirectory> {
  return readWorkerWorkspace(target, "/v1/workspace/entries", location, async (response, path) => {
    let size = 0;
    const chunks: Buffer[] = [];
    for await (const chunk of response as AsyncIterable<Buffer>) {
      size += chunk.length;
      if (size > MAX_ENTRIES_BYTES) throw new WorkerWorkspaceReadError(413);
      chunks.push(chunk);
    }
    let input: unknown;
    try {
      input = JSON.parse(Buffer.concat(chunks, size).toString("utf8"));
    } catch (cause) {
      throw new WorkerWorkspaceReadError(500, "Invalid Worker directory listing", { cause });
    }
    const parsed = Entries.safeParse(input);
    if (!parsed.success) {
      throw new WorkerWorkspaceReadError(500, "Invalid Worker directory listing");
    }
    if (parsed.data.entries.length > MAX_ENTRIES) throw new WorkerWorkspaceReadError(413);
    const prefix = path === "." ? "" : `${path}/`;
    return {
      path,
      entries: parsed.data.entries.map((entry) =>
        Object.assign(entry, { path: prefix + entry.name }),
      ),
    };
  });
}

export async function readWorkerWorkspaceFile(
  target: WorkerBridgeTarget,
  location: ReadLocation & { maxBytes?: number },
): Promise<Omit<FileExplorerFileBytes, "revision">> {
  const maxBytes = Math.min(location.maxBytes ?? MAX_FILE_BYTES, MAX_FILE_BYTES);
  return readWorkerWorkspace(
    target,
    "/v1/workspace/file",
    location,
    async (response, path) => {
      const length = response.headers["content-length"];
      const modifiedAt = ModifiedAt.safeParse(response.headers["x-ap-modified-at"]);
      if (typeof length !== "string" || !/^\d+$/.test(length)) {
        throw new WorkerWorkspaceReadError(500, "Invalid Worker file length");
      }
      const size = Number(length);
      if (size > maxBytes) throw new WorkerWorkspaceReadError(413, "File is too large to display");
      if (response.headers["content-type"] !== "application/octet-stream" || !modifiedAt.success) {
        throw new WorkerWorkspaceReadError(500, "Invalid Worker file metadata");
      }
      const bytes = Buffer.allocUnsafe(size);
      let received = 0;
      for await (const chunk of response as AsyncIterable<Buffer>) {
        if (received + chunk.length > size) {
          throw new WorkerWorkspaceReadError(500, "Invalid Worker file length");
        }
        received += chunk.copy(bytes, received);
      }
      if (received !== size) {
        throw new WorkerWorkspaceReadError(500, "Incomplete Worker file response");
      }
      return describeWorkerExplorerFile(path, bytes, modifiedAt.data);
    },
    maxBytes,
  );
}

async function readWorkerWorkspace<T>(
  target: WorkerBridgeTarget,
  endpoint: "/v1/workspace/entries" | "/v1/workspace/file",
  location: ReadLocation,
  decode: (response: IncomingMessage, path: string) => Promise<T>,
  maxBytes?: number,
): Promise<T> {
  const url = new URL(endpoint, `https://${new URL(target.url).host}`);
  url.searchParams.set("podUid", target.podUid);
  url.searchParams.set("cwd", location.cwd);
  url.searchParams.set("path", location.path);
  if (maxBytes !== undefined) url.searchParams.set("maxBytes", String(maxBytes));

  const signal = AbortSignal.any([location.signal, AbortSignal.timeout(TIMEOUT_MS)]);
  let agent: Agent | undefined;
  try {
    const tls = await loadWorkerBridgeTlsOptions(target, signal);
    signal.throwIfAborted();
    agent = new Agent(tls);
    // https.get returns redirects as responses and never follows them.
    const response = await new Promise<IncomingMessage>((resolve, reject) => {
      get(url, { agent, signal }, resolve).once("error", reject);
    });
    const status = response.statusCode;
    if (status !== 200) {
      switch (status) {
        case 400:
        case 404:
        case 409:
        case 500:
        case 503:
          throw new WorkerWorkspaceReadError(status);
        case 413:
          throw new WorkerWorkspaceReadError(
            status,
            maxBytes === undefined ? undefined : "File is too large to display",
          );
        default:
          throw new WorkerWorkspaceReadError(500, "Unexpected Worker bridge HTTP status");
      }
    }
    return await decode(response, posix.normalize(location.path).replace(/\/$/, "") || ".");
  } catch (cause) {
    if (cause instanceof WorkerWorkspaceReadError) throw cause;
    throw new WorkerWorkspaceReadError(503, undefined, { cause });
  } finally {
    agent?.destroy();
  }
}
