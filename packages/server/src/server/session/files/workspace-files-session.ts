import path from "node:path";
import type pino from "pino";
import type { SessionDelivery } from "../owned-subscriptions/index.js";
import type { FileVersion } from "@getpaseo/protocol/messages";
import { getErrorMessage } from "@getpaseo/protocol/error-utils";
import {
  encodeFileTransferFrame,
  FileTransferOpcode,
  type FileTransferFrame,
} from "@getpaseo/protocol/binary-frames/index";
import type {
  FileDownloadTokenRequest,
  FileEntryCreateRequest,
  FileEntryDeleteRequest,
  FileEntryDuplicateRequest,
  FileEntryRenameRequest,
  FileExplorerRequest,
  FileUploadRequest,
  FileSubscribeRequest,
  FileUnsubscribeRequest,
  FileWriteRequest,
  SessionInboundMessage,
  SessionOutboundMessage,
} from "../../messages.js";
import { FileUploadStore, readWorkerUploadedImagePreviewFile } from "../../file-upload/index.js";
import type { DownloadTokenStore } from "../../file-download/token-store.js";
import {
  createExplorerEntry,
  deleteExplorerEntry,
  duplicateExplorerEntry,
  FILE_EXPLORER_STREAM_CHUNK_BYTES,
  formatInlineExplorerFile,
  getDownloadableFileInfo,
  getExplorerFileVersion,
  listDirectoryEntries,
  readExplorerFile,
  renameExplorerEntry,
  streamExplorerFile,
  writeExplorerFile,
  type FileExplorerFileStream,
} from "../../file-explorer/service.js";
import type { FileObserver } from "../../file-explorer/observer.js";
import { getProjectIcon } from "../../../utils/project-icon.js";
import { DAEMON_STATE_ACCESS_MESSAGE, type DaemonStateGuard } from "../../daemon-state-guard.js";
import type { WorkerBridgeTarget } from "../../logical-host-config.js";
import {
  listWorkerWorkspaceEntries,
  readWorkerWorkspaceFile,
} from "../../worker-workspace-reader.js";
import type { WorkspaceRegistry } from "../../workspace-registry.js";

function isWorkerUploadedImageReadCwd(cwd: string): boolean {
  const trimmed = cwd.trim();
  return trimmed === "" || trimmed === "/" || /^[A-Za-z]:[\\/]?$/.test(trimmed);
}

function* workerFileChunks(bytes: Uint8Array, signal: AbortSignal): Iterable<Uint8Array> {
  for (let offset = 0; offset < bytes.length; offset += FILE_EXPLORER_STREAM_CHUNK_BYTES) {
    signal.throwIfAborted();
    yield bytes.subarray(offset, offset + FILE_EXPLORER_STREAM_CHUNK_BYTES);
  }
}

/**
 * What a workspace file-access request reaches outside its own domain: the
 * outbound message channel (text + binary). `hasBinaryChannel` gates the
 * binary file-explorer transfer path the same way the terminal subsystem does
 * — old clients without a binary channel fall back to inline JSON file content.
 */
export interface WorkspaceFilesSessionHost {
  emit(msg: SessionOutboundMessage, source?: object): void;
  emitBinary(frame: Uint8Array, source?: object): Promise<void>;
  hasBinaryChannel(): boolean;
  retainWorkspaceDemand(key: string, cwd: string): () => void;
}

export interface WorkspaceFilesSessionOptions {
  host: WorkspaceFilesSessionHost;
  downloadTokenStore: DownloadTokenStore;
  paseoHome: string;
  daemonState: DaemonStateGuard;
  logger: pino.Logger;
  fileObserver: FileObserver;
  workerHost?: boolean;
}

/**
 * A client's workspace file-access surface: browsing directories, reading file
 * contents (inline JSON or binary frames), receiving uploads, issuing download
 * tokens, and reading project icons. It owns the upload store and reaches no
 * workspace-git, registry, or subscription state — file I/O scoped to a cwd is
 * the whole concern. Every request is refused when its path resolves into the
 * daemon's own state, whatever cwd the client names.
 */
export class WorkspaceFilesSession {
  private readonly host: WorkspaceFilesSessionHost;
  private readonly downloadTokenStore: DownloadTokenStore;
  private readonly logger: pino.Logger;
  private readonly paseoHome: string;
  private readonly fileUploads: FileUploadStore;
  private readonly fileObserver: FileObserver;
  private readonly daemonState: DaemonStateGuard;
  private readonly workerHost: boolean;

  constructor(options: WorkspaceFilesSessionOptions) {
    this.host = options.host;
    this.downloadTokenStore = options.downloadTokenStore;
    this.logger = options.logger;
    this.paseoHome = options.paseoHome;
    this.fileUploads = new FileUploadStore({ paseoHome: options.paseoHome });
    this.fileObserver = options.fileObserver;
    this.daemonState = options.daemonState;
    this.workerHost = options.workerHost ?? false;
  }

  private reachesDaemonState(cwd: string, relativePath: string): boolean {
    return this.daemonState.reachesDaemonState({ cwd, relativePath });
  }

  private assertOutsideDaemonState(cwd: string, relativePath: string): void {
    if (this.reachesDaemonState(cwd, relativePath)) throw new Error(DAEMON_STATE_ACCESS_MESSAGE);
  }

  async handleFileSubscribeRequest(
    request: FileSubscribeRequest,
    ownership: SessionDelivery,
  ): Promise<void> {
    let bootstrap: ReturnType<FileObserver["subscribe"]> | undefined;
    let releaseDemand: (() => void) | undefined;
    const owner = ownership.begin(
      "files",
      request.subscriptionId,
      async () => {
        releaseDemand?.();
        await bootstrap?.then(
          (subscription) => subscription.unsubscribe(),
          () => undefined,
        );
      },
      `file:${request.subscriptionId}`,
    );
    if (!owner.signal.aborted) {
      releaseDemand = this.host.retainWorkspaceDemand(`file:${owner.id}`, request.cwd);
    }
    let ready = false;
    let pending: FileVersion | null = null;
    const emitVersion = (version: FileVersion) =>
      owner.emit({
        type: "fs.file.update",
        payload: { subscriptionId: owner.responseId, version },
      });
    try {
      this.assertOutsideDaemonState(request.cwd, request.path);
      bootstrap = this.fileObserver.subscribe(
        { cwd: request.cwd, path: request.path },
        (version) => {
          if (owner.signal.aborted) return;
          if (ready) emitVersion(version);
          else pending = version;
        },
      );
      const subscription = await bootstrap;
      if (owner.signal.aborted) {
        subscription.unsubscribe();
        return;
      }
      this.host.emit({
        type: "fs.file.subscribe.response",
        payload: {
          subscriptionId: owner.responseId,
          initial: subscription.initial,
          requestId: request.requestId,
        },
      });
      ready = true;
      if (pending) emitVersion(pending);
    } catch (error) {
      await owner.release();
      this.host.emit({
        type: "fs.file.subscribe.response",
        payload: {
          subscriptionId: owner.responseId,
          initial: {
            status: "error",
            cwd: request.cwd,
            path: request.path,
            error: getErrorMessage(error),
          },
          requestId: request.requestId,
        },
      });
    }
  }

  async handleFileUnsubscribeRequest(
    request: FileUnsubscribeRequest,
    ownership: SessionDelivery,
  ): Promise<void> {
    await ownership.release(request.subscriptionId);
    this.host.emit({
      type: "fs.file.unsubscribe.response",
      payload: { subscriptionId: request.subscriptionId, requestId: request.requestId },
    });
  }

  async handleFileWriteRequest(request: FileWriteRequest): Promise<void> {
    const result = this.reachesDaemonState(request.cwd, request.path)
      ? ({ status: "error", error: DAEMON_STATE_ACCESS_MESSAGE } as const)
      : await writeExplorerFile({
          root: request.cwd,
          relativePath: request.path,
          content: request.content,
          contentEncoding: request.contentEncoding,
          expectedModifiedAt: request.expectedModifiedAt,
          expectedRevision: request.expectedRevision,
        });
    this.host.emit({
      type: "fs.file.write.response",
      payload: { result, requestId: request.requestId },
    });
  }

  async handleFileEntryCreateRequest(request: FileEntryCreateRequest): Promise<void> {
    const targetPath = path.join(request.parentPath, request.name);
    const result =
      this.reachesDaemonState(request.cwd, request.parentPath) ||
      this.reachesDaemonState(request.cwd, targetPath)
        ? DAEMON_STATE_REFUSAL
        : await createExplorerEntry({
            root: request.cwd,
            parentPath: request.parentPath,
            name: request.name,
            kind: request.kind,
          });
    this.host.emit({
      type: "fs.entry.create.response",
      payload: {
        cwd: request.cwd,
        parentPath: request.parentPath,
        path: result.status === "ok" ? result.path : null,
        success: result.status === "ok",
        error: result.status === "ok" ? null : result.error,
        requestId: request.requestId,
      },
    });
  }

  async handleFileEntryRenameRequest(request: FileEntryRenameRequest): Promise<void> {
    const renamedPath = path.join(path.dirname(request.path), request.name);
    const result =
      this.reachesDaemonState(request.cwd, request.path) ||
      this.reachesDaemonState(request.cwd, renamedPath)
        ? DAEMON_STATE_REFUSAL
        : await renameExplorerEntry({
            root: request.cwd,
            relativePath: request.path,
            name: request.name,
          });
    this.host.emit({
      type: "fs.entry.rename.response",
      payload: {
        cwd: request.cwd,
        path: request.path,
        renamedPath: result.status === "ok" ? result.path : null,
        success: result.status === "ok",
        error: result.status === "ok" ? null : result.error,
        requestId: request.requestId,
      },
    });
  }

  async handleFileEntryDuplicateRequest(request: FileEntryDuplicateRequest): Promise<void> {
    const result = this.reachesDaemonState(request.cwd, request.path)
      ? DAEMON_STATE_REFUSAL
      : await duplicateExplorerEntry({
          root: request.cwd,
          relativePath: request.path,
        });
    this.host.emit({
      type: "fs.entry.duplicate.response",
      payload: {
        cwd: request.cwd,
        path: request.path,
        duplicatedPath: result.status === "ok" ? result.path : null,
        success: result.status === "ok",
        error: result.status === "ok" ? null : result.error,
        requestId: request.requestId,
      },
    });
  }

  async handleFileEntryDeleteRequest(request: FileEntryDeleteRequest): Promise<void> {
    const result = this.reachesDaemonState(request.cwd, request.path)
      ? DAEMON_STATE_REFUSAL
      : await deleteExplorerEntry({
          root: request.cwd,
          relativePath: request.path,
        });
    this.host.emit({
      type: "fs.entry.delete.response",
      payload: {
        cwd: request.cwd,
        path: request.path,
        success: result.status === "ok",
        error: result.status === "ok" ? null : result.error,
        requestId: request.requestId,
      },
    });
  }

  async handleFileExplorerRequest(request: FileExplorerRequest, source?: object): Promise<void> {
    const { cwd: workspaceCwd, path: requestedPath = ".", mode, requestId } = request;
    const cwd = workspaceCwd.trim();
    if (!cwd) {
      this.host.emit(
        {
          type: "file_explorer_response",
          payload: {
            cwd: workspaceCwd,
            path: requestedPath,
            mode,
            directory: null,
            file: null,
            error: "cwd is required",
            requestId,
          },
        },
        source,
      );
      return;
    }

    try {
      this.assertOutsideDaemonState(cwd, requestedPath);
      if (mode === "list") {
        const listed = await listDirectoryEntries({
          root: cwd,
          relativePath: requestedPath,
        });
        const directory = {
          ...listed,
          entries: listed.entries.filter((entry) => !this.reachesDaemonState(cwd, entry.path)),
        };

        this.host.emit(
          {
            type: "file_explorer_response",
            payload: {
              cwd,
              path: directory.path,
              mode,
              directory,
              file: null,
              error: null,
              requestId,
            },
          },
          source,
        );
        return;
      }

      if (request.ifRevision) {
        const version = await getExplorerFileVersion({
          root: cwd,
          relativePath: requestedPath,
        });
        if (version.status === "ready") {
          if (request.maxBytes && version.size > request.maxBytes) {
            throw new Error("File is too large to display");
          }
          if (version.revision === request.ifRevision) {
            this.host.emit(
              {
                type: "file_explorer_response",
                payload: {
                  cwd,
                  path: version.path,
                  mode,
                  directory: null,
                  file: null,
                  error: null,
                  requestId,
                  notModified: true,
                  revision: version.revision,
                  modifiedAt: version.modifiedAt,
                  size: version.size,
                  mimeType: version.mimeType,
                  kind: version.kind,
                },
              },
              source,
            );
            return;
          }
        }
      } else if (request.maxBytes) {
        const file = await getDownloadableFileInfo({ root: cwd, relativePath: requestedPath });
        if (file.size > request.maxBytes) {
          throw new Error("File is too large to display");
        }
      }
      if (request.acceptBinary && this.host.hasBinaryChannel()) {
        await streamExplorerFile({ root: cwd, relativePath: requestedPath }, (file) =>
          this.emitFileTransfer(requestId, file, file.chunks, source),
        );
      } else {
        const file = await readExplorerFile({
          root: cwd,
          relativePath: requestedPath,
        });

        this.host.emit(
          {
            type: "file_explorer_response",
            payload: {
              cwd,
              path: file.path,
              mode,
              directory: null,
              file,
              error: null,
              requestId,
            },
          },
          source,
        );
      }
    } catch (error) {
      this.logger.error(
        { err: error, cwd, path: requestedPath },
        `Failed to fulfill file explorer request for workspace ${cwd}`,
      );
      this.host.emit(
        {
          type: "file_explorer_response",
          payload: {
            cwd,
            path: requestedPath,
            mode,
            directory: null,
            file: null,
            error: getErrorMessage(error),
            requestId,
          },
        },
        source,
      );
    }
  }

  private async emitFileTransfer(
    requestId: string,
    file: Omit<FileExplorerFileStream, "chunks" | "revision"> & { revision?: string },
    chunks: AsyncIterable<Uint8Array> | Iterable<Uint8Array>,
    source?: object,
  ): Promise<void> {
    await this.host.emitBinary(
      encodeFileTransferFrame({
        opcode: FileTransferOpcode.FileBegin,
        requestId,
        metadata: {
          mime: file.mimeType,
          size: file.size,
          encoding: file.encoding,
          modifiedAt: file.modifiedAt,
          revision: file.revision,
        },
      }),
      source,
    );
    for await (const chunk of chunks) {
      await this.host.emitBinary(
        encodeFileTransferFrame({
          opcode: FileTransferOpcode.FileChunk,
          requestId,
          payload: chunk,
        }),
        source,
      );
    }
    await this.host.emitBinary(
      encodeFileTransferFrame({ opcode: FileTransferOpcode.FileEnd, requestId }),
      source,
    );
  }

  private async tryServeWorkerUploadedImagePreview(
    request: FileExplorerRequest,
    payload: Extract<SessionOutboundMessage, { type: "file_explorer_response" }>["payload"],
    signal: AbortSignal,
    source?: object,
  ): Promise<boolean> {
    if (request.mode !== "file" || !request.path || !isWorkerUploadedImageReadCwd(request.cwd)) {
      return false;
    }
    const uploaded = await readWorkerUploadedImagePreviewFile({
      paseoHome: this.paseoHome,
      requestedPath: request.path,
      maxBytes: request.maxBytes,
    });
    if (!uploaded) return false;
    if (signal.aborted) return true;
    if (request.ifRevision && uploaded.revision === request.ifRevision) {
      this.host.emit(
        {
          type: "file_explorer_response",
          payload: {
            cwd: request.cwd,
            path: uploaded.resolvedPath,
            mode: request.mode,
            directory: null,
            file: null,
            error: null,
            requestId: request.requestId,
            notModified: true,
            revision: uploaded.revision,
            modifiedAt: uploaded.modifiedAt,
            size: uploaded.size,
            mimeType: uploaded.mimeType,
            kind: "image",
          },
        },
        source,
      );
      return true;
    }
    const file = {
      path: uploaded.resolvedPath,
      kind: "image" as const,
      encoding: "binary" as const,
      bytes: uploaded.bytes,
      mimeType: uploaded.mimeType,
      size: uploaded.size,
      modifiedAt: uploaded.modifiedAt,
      revision: uploaded.revision,
    };
    if (request.acceptBinary && this.host.hasBinaryChannel()) {
      await this.emitFileTransfer(
        request.requestId,
        file,
        workerFileChunks(file.bytes, signal),
        source,
      );
      return true;
    }
    payload.file = formatInlineExplorerFile(file);
    payload.path = file.path;
    this.host.emit({ type: "file_explorer_response", payload }, source);
    return true;
  }

  async handleWorkerFileExplorerRequest(
    request: FileExplorerRequest,
    {
      target,
      workspaces,
      signal,
      allowUploadedImagePreview = true,
    }: {
      target: WorkerBridgeTarget | (() => Promise<WorkerBridgeTarget>) | undefined;
      workspaces: Pick<WorkspaceRegistry, "listActive">;
      signal: AbortSignal;
      allowUploadedImagePreview?: boolean;
    },
    source?: object,
  ): Promise<void> {
    const { cwd, mode, requestId } = request;
    const payload: Extract<SessionOutboundMessage, { type: "file_explorer_response" }>["payload"] =
      { cwd, path: request.path ?? ".", mode, requestId, directory: null, file: null, error: null };
    try {
      if (signal.aborted) return;
      const workspace = (await workspaces.listActive()).find((record) => record.cwd === cwd);
      if (!workspace) {
        if (
          allowUploadedImagePreview &&
          (await this.tryServeWorkerUploadedImagePreview(request, payload, signal, source))
        ) {
          return;
        }
        throw new Error("Worker workspace not found");
      }
      const binding = typeof target === "function" ? await target() : target;
      if (!binding) throw new Error("Worker bridge unavailable");

      const location = { cwd: workspace.cwd, path: request.path ?? "", signal };
      if (mode === "list") {
        payload.directory = await listWorkerWorkspaceEntries(binding, location);
        payload.path = payload.directory.path;
      } else {
        const file = await readWorkerWorkspaceFile(binding, {
          ...location,
          maxBytes: request.maxBytes,
        });
        if (signal.aborted) return;
        if (request.acceptBinary && this.host.hasBinaryChannel()) {
          await this.emitFileTransfer(
            requestId,
            file,
            workerFileChunks(file.bytes, signal),
            source,
          );
          return;
        }
        if (file.kind === "binary" && file.size > 0) {
          throw new Error("Worker binary file requires binary file transfer");
        }
        payload.file = formatInlineExplorerFile(file);
        payload.path = file.path;
      }
    } catch (error) {
      payload.error = getErrorMessage(error);
    }
    if (!signal.aborted) this.host.emit({ type: "file_explorer_response", payload }, source);
  }

  handleFileUploadRequest(
    request: FileUploadRequest,
    ownership: SessionDelivery,
    publishOnComplete = false,
    onDone?: () => void,
  ): void {
    let cancel: (() => Promise<void>) | undefined;
    let operation: ReturnType<SessionDelivery["operation"]> | undefined;
    let done = false;
    const finish = () => {
      if (done) return;
      done = true;
      onDone?.();
    };
    try {
      operation = ownership.operation(
        (message) =>
          message.type === "file.upload.response" &&
          message.payload.requestId === request.requestId,
        async () => {
          try {
            await cancel?.();
          } finally {
            finish();
          }
        },
      );
      const activeOperation = operation;
      cancel = this.fileUploads.beginUpload(
        request,
        activeOperation.source,
        (response) => {
          finish();
          if (response) activeOperation.emit(response);
          void activeOperation
            .release()
            .catch((error) => this.logger.error({ err: error }, "Upload cleanup failed"));
        },
        publishOnComplete,
      );
    } catch (error) {
      void operation?.release().catch(() => {});
      finish();
      throw error;
    }
  }

  async handleFileTransferFrame(frame: FileTransferFrame, source: object): Promise<void> {
    await this.fileUploads.receiveFrame(frame, source);
  }

  async handleProjectIconRequest(
    request: Extract<SessionInboundMessage, { type: "project_icon_request" }>,
  ): Promise<void> {
    const { cwd: workspaceCwd, requestId } = request;
    const cwd = workspaceCwd.trim();
    if (!cwd) {
      this.host.emit({
        type: "project_icon_response",
        payload: {
          cwd: workspaceCwd,
          icon: null,
          error: "cwd is required",
          requestId,
        },
      });
      return;
    }

    if (this.workerHost) {
      this.host.emit({
        type: "project_icon_response",
        payload: {
          cwd,
          icon: null,
          error: null,
          requestId,
        },
      });
      return;
    }

    try {
      this.assertOutsideDaemonState(cwd, ".");
      const icon = await getProjectIcon(cwd, { daemonState: this.daemonState });
      this.host.emit({
        type: "project_icon_response",
        payload: {
          cwd,
          icon,
          error: null,
          requestId,
        },
      });
    } catch (error) {
      this.host.emit({
        type: "project_icon_response",
        payload: {
          cwd,
          icon: null,
          error: getErrorMessage(error),
          requestId,
        },
      });
    }
  }

  async handleFileDownloadTokenRequest(request: FileDownloadTokenRequest): Promise<void> {
    const { cwd: workspaceCwd, path: requestedPath, requestId } = request;
    const cwd = workspaceCwd.trim();
    if (!cwd) {
      this.host.emit({
        type: "file_download_token_response",
        payload: {
          cwd: workspaceCwd,
          path: requestedPath,
          token: null,
          fileName: null,
          mimeType: null,
          size: null,
          error: "cwd is required",
          requestId,
        },
      });
      return;
    }

    this.logger.debug(
      { cwd, path: requestedPath },
      `Handling file download token request for workspace ${cwd} (${requestedPath})`,
    );

    try {
      this.assertOutsideDaemonState(cwd, requestedPath);
      const info = await getDownloadableFileInfo({
        root: cwd,
        relativePath: requestedPath,
      });

      const entry = this.downloadTokenStore.issueToken({
        path: info.path,
        absolutePath: info.absolutePath,
        fileName: info.fileName,
        mimeType: info.mimeType,
        size: info.size,
      });

      this.host.emit({
        type: "file_download_token_response",
        payload: {
          cwd,
          path: info.path,
          token: entry.token,
          fileName: entry.fileName,
          mimeType: entry.mimeType,
          size: entry.size,
          error: null,
          requestId,
        },
      });
    } catch (error) {
      this.logger.error(
        { err: error, cwd, path: requestedPath },
        `Failed to issue download token for workspace ${cwd}`,
      );
      this.host.emit({
        type: "file_download_token_response",
        payload: {
          cwd,
          path: requestedPath,
          token: null,
          fileName: null,
          mimeType: null,
          size: null,
          error: getErrorMessage(error),
          requestId,
        },
      });
    }
  }
}

const DAEMON_STATE_REFUSAL = { status: "error", error: DAEMON_STATE_ACCESS_MESSAGE } as const;
