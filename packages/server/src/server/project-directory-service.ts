import { mkdir, rmdir, stat } from "node:fs/promises";
import { isAbsolute, posix, relative, resolve, sep, win32 } from "node:path";
import type {
  DirectorySuggestionsRequest,
  DirectorySuggestionsResponse,
  ProjectCreateDirectoryErrorCode,
} from "@getpaseo/protocol/messages";
import { expandTilde } from "../utils/path.js";
import type { PersistedProjectRecord } from "./workspace-registry.js";
import type { WorkerBridgeTarget } from "./logical-host-config.js";
import {
  createWorkerWorkspaceDirectory,
  listWorkerWorkspaceEntries,
  workerWorkspaceDirectoryExists,
  type WorkerDirectoryCreateResult,
} from "./worker-workspace-reader.js";

export class ProjectDirectoryRequestError extends Error {
  constructor(
    readonly code: ProjectCreateDirectoryErrorCode,
    message: string,
    readonly directoryPath: string | null = null,
  ) {
    super(message);
    this.name = "ProjectDirectoryRequestError";
  }
}

export interface CreateProjectDirectoryInput {
  parentPath: string;
  name: string;
}

export interface CreateProjectDirectoryResult {
  directoryPath: string;
  project: PersistedProjectRecord;
}

interface ProjectDirectoryFileSystem {
  stat(path: string): Promise<{ isDirectory(): boolean }>;
  mkdir(path: string): Promise<void>;
  rmdir(path: string): Promise<void>;
}

interface CreateProjectDirectoryDependencies {
  filesystem?: ProjectDirectoryFileSystem;
  registerProject(directoryPath: string): Promise<PersistedProjectRecord>;
}

export interface ProjectDirectoryBackend {
  resolvePath(path: string): string;
  isDirectory(path: string): Promise<boolean>;
  suggestDirectories?(
    request: DirectorySuggestionsRequest,
  ): Promise<DirectorySuggestionsResponse["payload"]>;
  createDirectory(
    input: CreateProjectDirectoryInput,
    dependencies: Pick<CreateProjectDirectoryDependencies, "registerProject">,
  ): Promise<CreateProjectDirectoryResult>;
}

const WORKER_PROJECT_ROOT = "/workspace";

export function resolveWorkerProjectDirectory(path: string): string {
  const absolute =
    path === "~" || path.startsWith("~/") ? WORKER_PROJECT_ROOT + path.slice(1) : path;
  if (
    !posix.isAbsolute(absolute) ||
    absolute.includes("\\") ||
    absolute.includes("\0") ||
    absolute.split("/").includes("..")
  ) {
    throw new Error("Worker project directory must be a POSIX path within /workspace");
  }
  const normalized = posix.resolve(absolute);
  if (normalized !== WORKER_PROJECT_ROOT && !normalized.startsWith(`${WORKER_PROJECT_ROOT}/`)) {
    throw new Error("Worker project directory must be within /workspace");
  }
  return normalized;
}

export function createWorkerProjectDirectoryBackend(
  resolveTarget: () => Promise<WorkerBridgeTarget>,
  getSignal: () => AbortSignal,
): ProjectDirectoryBackend {
  return {
    resolvePath: resolveWorkerProjectDirectory,
    async isDirectory(path) {
      return workerWorkspaceDirectoryExists(await resolveTarget(), path, getSignal());
    },
    async suggestDirectories(request) {
      const { cwd, includeDirectories, includeFiles, matchMode, limit = 30, requestId } = request;
      const query = request.query.trim();
      try {
        const explicitParent =
          query === "~" ||
          query === WORKER_PROJECT_ROOT ||
          (query.endsWith("/") && (query.startsWith("~/") || query.startsWith("/")));
        if (
          !explicitParent ||
          cwd !== undefined ||
          includeDirectories === false ||
          includeFiles === true ||
          matchMode === "suffix"
        ) {
          throw new Error(
            "Worker folder search requires ~/ or a parent path ending in /. You can also enter an exact path to add it.",
          );
        }
        const parent = resolveWorkerProjectDirectory(query);
        const listing = await listWorkerWorkspaceEntries(await resolveTarget(), {
          cwd: parent,
          path: ".",
          signal: getSignal(),
        });
        const directories: string[] = [];
        const entries: DirectorySuggestionsResponse["payload"]["entries"] = [];
        for (const { kind, name } of listing.entries) {
          if (kind !== "directory") continue;
          // The picker trims suggestions, and the Worker project resolver rejects backslashes.
          if (name !== name.trimEnd() || name.includes("\\")) continue;
          const path = `${parent}/${name}`;
          directories.push(path);
          entries.push({ path, kind });
          if (entries.length === limit) break;
        }
        return { directories, entries, error: null, requestId };
      } catch (error) {
        return { directories: [], entries: [], error: errorMessage(error), requestId };
      }
    },
    async createDirectory({ parentPath, name }, { registerProject }) {
      validateDirectoryName(name);
      let parent: string;
      try {
        parent = resolveWorkerProjectDirectory(parentPath.trim());
      } catch (error) {
        throw new ProjectDirectoryRequestError("parent_directory_not_found", errorMessage(error));
      }
      const directoryPath = posix.join(parent, name);
      let result: WorkerDirectoryCreateResult;
      try {
        result = await createWorkerWorkspaceDirectory(
          await resolveTarget(),
          parent,
          name,
          getSignal(),
        );
      } catch (error) {
        throw new ProjectDirectoryRequestError("filesystem_error", errorMessage(error));
      }
      if (result === "parent_missing") {
        throw new ProjectDirectoryRequestError(
          "parent_directory_not_found",
          `Parent directory not found: ${parent}`,
          directoryPath,
        );
      }
      if (result === "already_exists") {
        throw new ProjectDirectoryRequestError(
          "directory_exists",
          `Directory already exists: ${directoryPath}`,
          directoryPath,
        );
      }
      try {
        return { directoryPath, project: await registerProject(directoryPath) };
      } catch (error) {
        // The bridge only creates directories. The user can add this directory after recovery.
        throw new ProjectDirectoryRequestError(
          "registration_failed",
          `Directory created, but project registration failed: ${errorMessage(error)}`,
          directoryPath,
        );
      }
    },
  };
}

const nodeProjectDirectoryFileSystem: ProjectDirectoryFileSystem = {
  stat,
  async mkdir(path) {
    await mkdir(path);
  },
  rmdir,
};

export async function createProjectDirectory(
  input: CreateProjectDirectoryInput,
  dependencies: CreateProjectDirectoryDependencies,
): Promise<CreateProjectDirectoryResult> {
  validateDirectoryName(input.name);

  const requestedParentPath = input.parentPath.trim();
  if (!requestedParentPath) {
    throw new ProjectDirectoryRequestError(
      "parent_directory_not_found",
      "Parent directory is required",
    );
  }
  const parentDirectory = resolve(expandTilde(requestedParentPath));
  const directoryPath = resolve(parentDirectory, input.name);
  if (!isPathInside(parentDirectory, directoryPath)) {
    throw new ProjectDirectoryRequestError(
      "invalid_name",
      "Directory name must resolve inside the selected parent",
    );
  }

  const filesystem = dependencies.filesystem ?? nodeProjectDirectoryFileSystem;
  await requireExistingParent(filesystem, parentDirectory);

  try {
    await filesystem.mkdir(directoryPath);
  } catch (error) {
    throw mapCreateDirectoryError(error, directoryPath);
  }

  try {
    const project = await dependencies.registerProject(directoryPath);
    return { directoryPath, project };
  } catch (registrationError) {
    try {
      await filesystem.rmdir(directoryPath);
    } catch (rollbackError) {
      throw new ProjectDirectoryRequestError(
        "registration_failed",
        `Failed to register project and roll back directory: ${errorMessage(rollbackError)}`,
        directoryPath,
      );
    }
    throw new ProjectDirectoryRequestError(
      "registration_failed",
      `Failed to register project: ${errorMessage(registrationError)}`,
      directoryPath,
    );
  }
}

export function validateDirectoryName(name: string): void {
  if (name.trim().length === 0) {
    throw new ProjectDirectoryRequestError("invalid_name", "Directory name cannot be empty");
  }
  if (name !== name.trim()) {
    throw new ProjectDirectoryRequestError(
      "invalid_name",
      "Directory name cannot start or end with whitespace",
    );
  }
  if (name === "." || name === "..") {
    throw new ProjectDirectoryRequestError("invalid_name", "Directory name cannot be . or ..");
  }
  if (name.includes("/") || name.includes("\\") || name.includes("\0")) {
    throw new ProjectDirectoryRequestError(
      "invalid_name",
      "Directory name must be a single name without path separators",
    );
  }
  if (isAbsolute(name) || win32.isAbsolute(name) || /^[A-Za-z]:/.test(name)) {
    throw new ProjectDirectoryRequestError(
      "invalid_name",
      "Directory name cannot be an absolute path",
    );
  }
}

async function requireExistingParent(
  filesystem: ProjectDirectoryFileSystem,
  parentDirectory: string,
): Promise<void> {
  try {
    const parent = await filesystem.stat(parentDirectory);
    if (parent.isDirectory()) {
      return;
    }
    throw new ProjectDirectoryRequestError(
      "parent_directory_not_found",
      `Parent directory not found: ${parentDirectory}`,
    );
  } catch (error) {
    if (error instanceof ProjectDirectoryRequestError) {
      throw error;
    }
    const code = nodeErrorCode(error);
    if (code === "EACCES" || code === "EPERM") {
      throw new ProjectDirectoryRequestError(
        "permission_denied",
        `Permission denied reading parent directory: ${parentDirectory}`,
      );
    }
    if (code === "ENOENT" || code === "ENOTDIR") {
      throw new ProjectDirectoryRequestError(
        "parent_directory_not_found",
        `Parent directory not found: ${parentDirectory}`,
      );
    }
    throw new ProjectDirectoryRequestError(
      "filesystem_error",
      `Failed to inspect parent directory: ${errorMessage(error)}`,
    );
  }
}

function mapCreateDirectoryError(
  error: unknown,
  directoryPath: string,
): ProjectDirectoryRequestError {
  const code = nodeErrorCode(error);
  if (code === "EEXIST") {
    return new ProjectDirectoryRequestError(
      "directory_exists",
      `Directory already exists: ${directoryPath}`,
      directoryPath,
    );
  }
  if (code === "ENOENT" || code === "ENOTDIR") {
    return new ProjectDirectoryRequestError(
      "parent_directory_not_found",
      `Parent directory not found: ${resolve(directoryPath, "..")}`,
      directoryPath,
    );
  }
  if (code === "EACCES" || code === "EPERM" || code === "EROFS") {
    return new ProjectDirectoryRequestError(
      "permission_denied",
      `Permission denied creating directory: ${directoryPath}`,
      directoryPath,
    );
  }
  return new ProjectDirectoryRequestError(
    "filesystem_error",
    `Failed to create directory: ${errorMessage(error)}`,
    directoryPath,
  );
}

function isPathInside(parentDirectory: string, directoryPath: string): boolean {
  const relativePath = relative(parentDirectory, directoryPath);
  return (
    relativePath.length > 0 &&
    relativePath !== ".." &&
    !relativePath.startsWith(`..${sep}`) &&
    !isAbsolute(relativePath)
  );
}

function nodeErrorCode(error: unknown): string | null {
  if (!error || typeof error !== "object" || !("code" in error)) {
    return null;
  }
  return typeof error.code === "string" ? error.code : null;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
