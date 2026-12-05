import { access, mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { DirectorySuggestionsRequest } from "@getpaseo/protocol/messages";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  createProjectDirectory,
  createWorkerProjectDirectoryBackend,
  ProjectDirectoryRequestError,
  resolveWorkerProjectDirectory,
  validateDirectoryName,
} from "./project-directory-service.js";
import * as workerWorkspaceReader from "./worker-workspace-reader.js";

vi.mock("./worker-workspace-reader.js", async (importOriginal) => ({
  ...(await importOriginal<typeof workerWorkspaceReader>()),
  listWorkerWorkspaceEntries: vi.fn(),
}));

describe("project directory creation", () => {
  const roots: string[] = [];

  afterEach(async () => {
    await Promise.all(roots.splice(0).map((root) => rm(root, { recursive: true, force: true })));
  });

  async function createRoot(): Promise<string> {
    const root = await mkdtemp(join(tmpdir(), "paseo-project-directory-"));
    roots.push(root);
    return root;
  }

  it.each(["", "   ", ".", "..", "nested/name", "nested\\name", "/absolute", "C:\\absolute"])(
    "rejects invalid single directory name %j",
    (name) => {
      expect(() => validateDirectoryName(name)).toThrow(ProjectDirectoryRequestError);
    },
  );

  it("expands the Worker virtual home without aliasing a project name to the root", () => {
    expect(resolveWorkerProjectDirectory("~")).toBe("/workspace");
    expect(resolveWorkerProjectDirectory("~/project/Team Folder/")).toBe(
      "/workspace/project/Team Folder",
    );
    expect(() => resolveWorkerProjectDirectory("~/../central-only")).toThrow(/within \/workspace/);
  });

  it("requires the selected parent directory to already exist", async () => {
    const root = await createRoot();

    await expect(
      createProjectDirectory(
        { parentPath: join(root, "missing"), name: "project" },
        {
          registerProject: async () => {
            throw new Error("registration should not be attempted");
          },
        },
      ),
    ).rejects.toMatchObject({ code: "parent_directory_not_found" });
  });

  it("does not substitute the daemon cwd for a missing parent selection", async () => {
    await expect(
      createProjectDirectory(
        { parentPath: "  ", name: "project" },
        {
          registerProject: async () => {
            throw new Error("registration should not be attempted");
          },
        },
      ),
    ).rejects.toMatchObject({
      code: "parent_directory_not_found",
      message: "Parent directory is required",
    });
  });

  it("rejects collisions without changing the existing directory", async () => {
    const root = await createRoot();
    const existing = join(root, "existing");
    await mkdir(existing);
    let registrationAttempted = false;

    await expect(
      createProjectDirectory(
        { parentPath: root, name: "existing" },
        {
          registerProject: async () => {
            registrationAttempted = true;
            throw new Error("registration should not be attempted");
          },
        },
      ),
    ).rejects.toMatchObject({ code: "directory_exists", directoryPath: existing });
    await expect(access(existing)).resolves.toBeUndefined();
    expect(registrationAttempted).toBe(false);
  });

  it("rolls back the newly created directory when registration fails", async () => {
    const root = await createRoot();
    const directoryPath = join(root, "unregistered");

    await expect(
      createProjectDirectory(
        { parentPath: root, name: "unregistered" },
        {
          registerProject: async () => {
            throw new Error("registry unavailable");
          },
        },
      ),
    ).rejects.toMatchObject({ code: "registration_failed", directoryPath });
    await expect(access(directoryPath)).rejects.toMatchObject({ code: "ENOENT" });
  });

  it("returns the registered project and created path together", async () => {
    const root = await createRoot();
    const directoryPath = join(root, "new-project");
    const project = {
      projectId: `directory:${directoryPath}`,
      rootPath: directoryPath,
      kind: "non_git" as const,
      displayName: "new-project",
      customName: null,
      createdAt: "2026-07-15T10:00:00Z",
      updatedAt: "2026-07-15T10:00:00Z",
      archivedAt: null,
    };

    await expect(
      createProjectDirectory(
        { parentPath: root, name: "new-project" },
        { registerProject: async () => project },
      ),
    ).resolves.toEqual({ directoryPath, project });
    await expect(access(directoryPath)).resolves.toBeUndefined();
  });
});

describe("Worker project directory suggestions", () => {
  const listEntries = vi.mocked(workerWorkspaceReader.listWorkerWorkspaceEntries);
  const target = {
    url: "wss://worker.test/v1/process",
    podUid: "pod-1",
    tlsServerName: "worker.test",
    workerCaFile: "ca.pem",
    clientCertFile: "client.pem",
    clientKeyFile: "client.key",
  };
  const signal = new AbortController().signal;
  const resolveTarget = vi.fn(async () => target);
  const backend = createWorkerProjectDirectoryBackend(resolveTarget, () => signal);
  const request = {
    type: "directory_suggestions_request",
    query: "~/",
    includeDirectories: true,
    includeFiles: false,
    limit: 30,
    requestId: "browse",
  } satisfies DirectorySuggestionsRequest;

  afterEach(() => {
    listEntries.mockReset();
    resolveTarget.mockClear();
  });

  it.each([
    ["~/", "/workspace"],
    ["/workspace", "/workspace"],
    ["/workspace/", "/workspace"],
    ["/workspace/Engineering/", "/workspace/Engineering"],
  ])("lists addable child directories under %s", async (query, parent) => {
    const modifiedAt = "2026-07-15T10:00:00Z";
    listEntries.mockResolvedValueOnce({
      path: ".",
      entries: [
        { name: "README.md", path: "README.md", kind: "file", size: 14, modifiedAt },
        { name: "Team ", path: "Team ", kind: "directory", size: 0, modifiedAt },
        { name: "Team Folder", path: "Team Folder", kind: "directory", size: 0, modifiedAt },
        { name: "More", path: "More", kind: "directory", size: 0, modifiedAt },
      ],
    });

    await expect(backend.suggestDirectories?.({ ...request, query, limit: 1 })).resolves.toEqual({
      directories: [`${parent}/Team Folder`],
      entries: [{ path: `${parent}/Team Folder`, kind: "directory" }],
      error: null,
      requestId: "browse",
    });
    expect(listEntries).toHaveBeenCalledWith(target, { cwd: parent, path: ".", signal });
  });

  it.each([
    { query: "engineering" },
    { query: "~/partial" },
    { query: "/workspace/../central/" },
    { cwd: "/workspace" },
    { includeFiles: true },
    { matchMode: "suffix" },
  ] satisfies Array<Partial<DirectorySuggestionsRequest>>)(
    "returns an error without browsing for %j",
    async (overrides) => {
      await expect(backend.suggestDirectories?.({ ...request, ...overrides })).resolves.toEqual({
        directories: [],
        entries: [],
        error: expect.stringMatching(/Worker/),
        requestId: "browse",
      });
      expect(resolveTarget).not.toHaveBeenCalled();
    },
  );

  it("surfaces the bridge listing limit to the picker", async () => {
    const error = "Worker workspace response exceeds its limit";
    listEntries.mockRejectedValueOnce(new Error(error));

    await expect(backend.suggestDirectories?.(request)).resolves.toEqual({
      directories: [],
      entries: [],
      error,
      requestId: "browse",
    });
  });
});
