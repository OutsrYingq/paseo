import type { IncomingMessage } from "node:http";
import { request } from "node:https";
import { posix } from "node:path";
import { z } from "zod";
import {
  describeWorkerExplorerFile,
  type FileExplorerDirectory,
  type FileExplorerFileBytes,
} from "./file-explorer/service.js";
import type { WorkerBridgeTarget } from "./logical-host-config.js";
import { workerBridgeAgent } from "./worker-bridge-tls.js";

const TIMEOUT_MS = 10_000;
const CLONE_TIMEOUT_MS = 295_000;
const MAX_FILE_BYTES = 1_048_576;
const MAX_ENTRIES = 512;
// Bounds the encoded listing as well as the number of decoded entries.
const MAX_ENTRIES_BYTES = 1_048_576;
const MAX_DIFF_BYTES = 2 * 1_048_576;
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
  504: "Worker Git clone timed out",
} as const;

export class WorkerWorkspaceReadError extends Error {
  readonly gitErrorCode?: string;
  constructor(
    readonly status: keyof typeof STATUS_ERRORS,
    message: string = STATUS_ERRORS[status],
    options?: ErrorOptions & { gitErrorCode?: string },
  ) {
    super(message, options);
    this.gitErrorCode = options?.gitErrorCode;
  }
}

export class WorkerWorkspaceGitUnavailableError extends Error {
  constructor(message = "Worker workspace Git is unavailable") {
    super(message);
  }
}

export async function readWorkerCheckoutConfig(
  target: WorkerBridgeTarget,
  cwd: string,
  signal: AbortSignal,
  maxBytes: number,
): Promise<Uint8Array | null> {
  try {
    return (await readWorkerWorkspaceFile(target, { cwd, path: "paseo.json", signal, maxBytes }))
      .bytes;
  } catch (error) {
    if (error instanceof WorkerWorkspaceReadError && error.status === 404) return null;
    throw error;
  }
}

interface ReadLocation {
  cwd: string;
  path: string;
  signal: AbortSignal;
}

export function workerWorkspaceDirectoryExists(
  target: WorkerBridgeTarget,
  cwd: string,
  signal: AbortSignal,
): Promise<boolean> {
  return requestWorkerWorkspace(
    target,
    "/v1/workspace/directory",
    { method: "HEAD", cwd, signal },
    (response) => {
      response.resume();
      if (response.statusCode === 404) return false;
      checkStatus(response, 204);
      return true;
    },
  );
}

export type WorkerDirectoryCreateResult = "created" | "parent_missing" | "already_exists";

export function createWorkerWorkspaceDirectory(
  target: WorkerBridgeTarget,
  cwd: string,
  name: string,
  signal: AbortSignal,
): Promise<WorkerDirectoryCreateResult> {
  return requestWorkerWorkspace<WorkerDirectoryCreateResult>(
    target,
    "/v1/workspace/directory",
    { method: "POST", cwd, name, signal },
    (response) => {
      response.resume();
      if (response.statusCode === 404) return "parent_missing";
      if (
        response.statusCode === 409 &&
        response.headers["x-ap-directory-error"] === "already_exists"
      )
        return "already_exists";
      checkStatus(response, 201);
      return "created";
    },
  );
}

export interface WorkerWorkspaceGitCapabilities {
  worktrees: boolean;
  diff: boolean;
  switchBranch: boolean;
  clone: boolean;
}

export function probeWorkerWorkspaceGitCapabilities(
  target: WorkerBridgeTarget,
  signal: AbortSignal,
): Promise<WorkerWorkspaceGitCapabilities> {
  const body = JSON.stringify({ podUid: target.podUid, operation: "worktrees-capability" });
  return requestWorkerWorkspace(
    target,
    "/v1/workspace/git",
    { method: "POST", cwd: "/workspace", signal, body },
    (response) => {
      response.resume();
      checkStatus(response, 204);
      return {
        worktrees: response.headers["x-ap-workspace-worktrees"] === "1",
        diff: response.headers["x-ap-workspace-git-diff"] === "1",
        switchBranch: response.headers["x-ap-workspace-git-switch-branch"] === "1",
        clone: response.headers["x-ap-workspace-git-clone"] === "1",
      };
    },
  );
}

export async function probeWorkerWorkspaceWorktrees(
  target: WorkerBridgeTarget,
  signal: AbortSignal,
): Promise<boolean> {
  try {
    return (await probeWorkerWorkspaceGitCapabilities(target, signal)).worktrees;
  } catch (error) {
    if (error instanceof WorkerWorkspaceReadError && error.status !== 503) return false;
    throw error;
  }
}

export function requestWorkerWorkspaceGit(
  target: WorkerBridgeTarget,
  input: (
    | { operation: "clone"; cwd: string; url: string; project?: never }
    | { operation: string; cwd: string; project: string }
  ) &
    Record<string, unknown>,
  signal: AbortSignal,
): Promise<unknown> {
  const body = JSON.stringify({ ...input, podUid: target.podUid });
  const maxBytes =
    input.operation === "diff-meta" || input.operation === "diff-patch"
      ? MAX_DIFF_BYTES
      : MAX_ENTRIES_BYTES;
  return requestWorkerWorkspace(
    target,
    "/v1/workspace/git",
    {
      method: "POST",
      cwd: input.cwd,
      signal,
      body,
      ...(input.operation === "clone" ? { timeoutMs: CLONE_TIMEOUT_MS } : {}),
    },
    async (response) => {
      if (input.operation === "clone" && response.statusCode === 504) {
        throw new WorkerWorkspaceReadError(504);
      }
      if (response.statusCode === 404 && input.operation !== "clone") {
        throw new WorkerWorkspaceGitUnavailableError();
      }
      if (response.statusCode === 422) {
        const rawCode = response.headers["x-ap-workspace-git-error"];
        const gitErrorCode =
          typeof rawCode === "string" && rawCode.length > 0 ? rawCode : undefined;
        throw new WorkerWorkspaceReadError(400, "Worker rejected the workspace Git operation", {
          gitErrorCode,
        });
      }
      checkStatus(response, 200);
      let size = 0;
      const chunks: Buffer[] = [];
      for await (const chunk of response as AsyncIterable<Buffer>) {
        size += chunk.length;
        if (size > maxBytes) throw new WorkerWorkspaceReadError(413);
        chunks.push(chunk);
      }
      try {
        return JSON.parse(Buffer.concat(chunks, size).toString("utf8"));
      } catch (cause) {
        throw new WorkerWorkspaceReadError(500, "Invalid Worker Git response", { cause });
      }
    },
  );
}

function checkStatus(response: IncomingMessage, expected: number, maxBytes?: number): void {
  const status = response.statusCode;
  if (status === expected) return;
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

function readWorkerWorkspace<T>(
  target: WorkerBridgeTarget,
  endpoint: "/v1/workspace/entries" | "/v1/workspace/file",
  location: ReadLocation,
  decode: (response: IncomingMessage, path: string) => Promise<T>,
  maxBytes?: number,
): Promise<T> {
  return requestWorkerWorkspace(
    target,
    endpoint,
    { method: "GET", ...location, maxBytes },
    (response) => {
      checkStatus(response, 200, maxBytes);
      return decode(response, posix.normalize(location.path).replace(/\/$/, "") || ".");
    },
  );
}

async function requestWorkerWorkspace<T>(
  target: WorkerBridgeTarget,
  endpoint:
    | "/v1/workspace/entries"
    | "/v1/workspace/file"
    | "/v1/workspace/directory"
    | "/v1/workspace/git",
  location: { cwd: string; signal: AbortSignal; timeoutMs?: number } & (
    | { method: "GET"; path: string; maxBytes?: number }
    | { method: "HEAD" }
    | { method: "POST"; name: string }
    | { method: "POST"; body: string }
  ),
  decode: (response: IncomingMessage) => T | Promise<T>,
): Promise<T> {
  const url = new URL(endpoint, `https://${new URL(target.url).host}`);
  const body = "body" in location ? location.body : undefined;
  if (body === undefined) {
    url.searchParams.set("podUid", target.podUid);
    url.searchParams.set("cwd", location.cwd);
  }
  if (location.method === "GET") {
    url.searchParams.set("path", location.path);
    if (location.maxBytes !== undefined)
      url.searchParams.set("maxBytes", String(location.maxBytes));
  } else if ("name" in location) {
    url.searchParams.set("name", location.name);
  }

  const deadline = AbortSignal.timeout(location.timeoutMs ?? TIMEOUT_MS);
  const signal = AbortSignal.any([location.signal, deadline]);
  let response: IncomingMessage | undefined;
  try {
    const agent = await workerBridgeAgent(target, signal);
    // https.request does not follow redirects.
    response = await new Promise<IncomingMessage>((resolve, reject) => {
      request(
        url,
        {
          agent,
          signal,
          method: location.method,
          ...(body === undefined
            ? {}
            : {
                headers: {
                  "Content-Type": "application/json",
                  "Content-Length": Buffer.byteLength(body),
                },
              }),
        },
        resolve,
      )
        .once("error", reject)
        .end(body);
    });
    return await decode(response);
  } catch (cause) {
    if (
      cause instanceof WorkerWorkspaceReadError ||
      cause instanceof WorkerWorkspaceGitUnavailableError
    )
      throw cause;
    if (location.timeoutMs !== undefined && deadline.aborted && !location.signal.aborted) {
      throw new WorkerWorkspaceReadError(504);
    }
    throw new WorkerWorkspaceReadError(503, undefined, { cause });
  } finally {
    if (location.method !== "HEAD" && response && !response.readableEnded) response.destroy();
  }
}
