import { randomUUID } from "node:crypto";
import { constants, type BigIntStats } from "node:fs";
import { appendFile, lstat, mkdir, open, realpath, rename, rm, writeFile } from "node:fs/promises";
import { basename, extname, isAbsolute, join, relative, resolve, sep } from "node:path";

import { FileTransferOpcode, type FileTransferFrame } from "@getpaseo/protocol/binary-frames/index";
import { getErrorMessage } from "@getpaseo/protocol/error-utils";
import type { UploadedFileAttachment, UploadedImage } from "@getpaseo/protocol/messages";
import { sniffRasterMimeType, type SupportedRasterMimeType } from "../agent/image-dimensions.js";
import {
  isWorkerImageFileName,
  MAX_WORKER_UPLOADED_IMAGE_BYTES,
  WORKER_UPLOAD_ID_PATTERN,
} from "../agent/providers/worker-inline-images.js";
import type { FileUploadRequest, FileUploadResponse } from "../messages.js";

export const MAX_UPLOADED_IMAGE_BYTES = 50 * 1024 * 1024;
const READ_UPLOAD_OPEN_FLAGS =
  process.platform === "win32" ? constants.O_RDONLY : constants.O_RDONLY | constants.O_NOFOLLOW;

export interface ResolvedUploadedImageFile {
  bytes: Buffer;
  resolvedPath: string;
  size: number;
}

export interface ResolvedWorkerUploadedImageFile extends ResolvedUploadedImageFile {
  mimeType: SupportedRasterMimeType;
  modifiedAt: string;
  revision: string;
}

function sameResolvedPath(a: string, b: string): boolean {
  return process.platform === "win32" ? a.toLowerCase() === b.toLowerCase() : a === b;
}

function uploadFileRevision(stats: BigIntStats): string {
  return `${stats.dev}:${stats.ino}:${stats.size}:${stats.mtimeNs}`;
}

function splitStrictUploadSegments(root: string, candidatePath: string): [string, string] | null {
  const rel = relative(root, candidatePath);
  if (!rel || rel === ".." || rel.startsWith(`..${sep}`) || isAbsolute(rel)) {
    return null;
  }
  const parts = rel.split(/[\\/]+/);
  if (parts.length !== 2) return null;
  const [uploadId, fileName] = parts;
  if (!uploadId || !fileName) return null;
  return [uploadId, fileName];
}

async function openStrictWorkerUploadedImage(input: {
  uploadsRoot: string;
  id: string;
  fileName: string;
  maxBytes: number;
  rejectOversizeMessage?: string;
}): Promise<ResolvedWorkerUploadedImageFile> {
  if (!WORKER_UPLOAD_ID_PATTERN.test(input.id)) {
    throw new Error("Uploaded image unavailable on this Worker Host");
  }
  if (!isWorkerImageFileName(input.fileName)) {
    throw new Error("Uploaded image unavailable on this Worker Host");
  }
  const expectedPath = join(input.uploadsRoot, input.id, input.fileName);
  const actualPath = await realpath(expectedPath).catch(() => null);
  if (!actualPath || !sameResolvedPath(actualPath, expectedPath)) {
    throw new Error("Uploaded image unavailable on this Worker Host");
  }

  const handle = await open(expectedPath, READ_UPLOAD_OPEN_FLAGS);
  try {
    const stats = await handle.stat({ bigint: true });
    if (!stats.isFile()) {
      throw new Error("Uploaded image path is not a regular file.");
    }
    const size = Number(stats.size);
    if (size <= 0) {
      throw new Error("Worker image attachment must be non-empty");
    }
    if (size > MAX_WORKER_UPLOADED_IMAGE_BYTES) {
      throw new Error("Worker image attachment exceeds 15 MiB");
    }
    if (size > input.maxBytes) {
      throw new Error(input.rejectOversizeMessage ?? "File is too large to display");
    }
    const bytes = await handle.readFile();
    if (bytes.byteLength !== size || bytes.byteLength > MAX_WORKER_UPLOADED_IMAGE_BYTES) {
      throw new Error("Uploaded image size changed during read.");
    }
    const mimeType = sniffRasterMimeType(bytes);
    if (!mimeType) {
      throw new Error(
        "Uploaded image content is not a supported raster image (PNG, JPEG, WebP, or GIF)",
      );
    }
    return {
      bytes,
      resolvedPath: expectedPath,
      size: bytes.byteLength,
      mimeType,
      modifiedAt: stats.mtime.toISOString(),
      revision: uploadFileRevision(stats),
    };
  } finally {
    await handle.close();
  }
}

/**
 * Worker-strict uploaded image reader: derives the target exclusively from
 * `join(realpath(join(paseoHome, "uploads")), id, fileName)`, rejects mismatched or
 * `.pending-upload` client paths, opens with `O_NOFOLLOW`, caps size at 15 MiB,
 * and requires magic-byte raster sniffing (PNG, JPEG, WebP, or GIF).
 */
export async function readWorkerUploadedImageFile(input: {
  paseoHome: string;
  uploadedImage: UploadedImage;
  maxBytes?: number;
}): Promise<ResolvedWorkerUploadedImageFile> {
  const { id, fileName, path: clientPath } = input.uploadedImage;
  if (!WORKER_UPLOAD_ID_PATTERN.test(id) || !isWorkerImageFileName(fileName)) {
    throw new Error("Uploaded image unavailable on this Worker Host");
  }
  const trimmedClientPath = clientPath.trim();
  if (
    !trimmedClientPath ||
    trimmedClientPath
      .split(/[\\/]+/)
      .some((segment) => segment === ".." || segment === ".pending-upload")
  ) {
    throw new Error("Uploaded image path is invalid for this Worker Host");
  }

  const rawUploadsRoot = resolve(join(input.paseoHome, "uploads"));
  const uploadsRoot = await realpath(rawUploadsRoot).catch(() => null);
  if (!uploadsRoot) {
    throw new Error("Uploaded image unavailable on this Worker Host");
  }

  const rawExpectedPath = resolve(join(rawUploadsRoot, id, fileName));
  const canonicalExpectedPath = resolve(join(uploadsRoot, id, fileName));
  const resolvedClientPath = resolve(trimmedClientPath);
  if (
    !sameResolvedPath(resolvedClientPath, rawExpectedPath) &&
    !sameResolvedPath(resolvedClientPath, canonicalExpectedPath)
  ) {
    throw new Error("Uploaded image path does not match the expected Worker upload");
  }

  return openStrictWorkerUploadedImage({
    uploadsRoot,
    id,
    fileName,
    maxBytes: input.maxBytes ?? MAX_WORKER_UPLOADED_IMAGE_BYTES,
  });
}

/**
 * Safely reads a completed uploaded raster image by absolute path for Worker
 * thumbnail / rewind / queue-tray preview readback. Returns `null` when the
 * requested path does not address a completed upload under `paseoHome/uploads`.
 */
export async function readWorkerUploadedImagePreviewFile(input: {
  paseoHome: string;
  requestedPath: string;
  maxBytes?: number;
}): Promise<ResolvedWorkerUploadedImageFile | null> {
  const trimmed = input.requestedPath.trim();
  if (!trimmed || !isAbsolute(trimmed) || /\p{Cc}/u.test(trimmed)) {
    return null;
  }
  if (
    trimmed.split(/[\\/]+/).some((segment) => segment === ".." || segment === ".pending-upload")
  ) {
    return null;
  }

  const rawUploadsRoot = resolve(join(input.paseoHome, "uploads"));
  const uploadsRoot = await realpath(rawUploadsRoot).catch(() => null);
  if (!uploadsRoot) {
    return null;
  }

  const resolvedRequested = resolve(trimmed);
  const segments =
    splitStrictUploadSegments(uploadsRoot, resolvedRequested) ??
    splitStrictUploadSegments(rawUploadsRoot, resolvedRequested);
  if (!segments) {
    return null;
  }
  const [uploadId, fileName] = segments;
  if (!WORKER_UPLOAD_ID_PATTERN.test(uploadId) || !isWorkerImageFileName(fileName)) {
    return null;
  }

  return openStrictWorkerUploadedImage({
    uploadsRoot,
    id: uploadId,
    fileName,
    maxBytes: input.maxBytes ?? MAX_WORKER_UPLOADED_IMAGE_BYTES,
    rejectOversizeMessage: "File is too large to display",
  });
}

/**
 * Reads an uploaded image from disk after proving its canonical realpath is strictly
 * inside `join(paseoHome, "uploads")` and that the opened target is a bounded regular file.
 */
export async function readUploadedImageFile(input: {
  paseoHome: string;
  uploadedImage: UploadedImage;
}): Promise<ResolvedUploadedImageFile> {
  const uploadsRootPath = join(input.paseoHome, "uploads");
  let uploadsRoot: string;
  try {
    uploadsRoot = await realpath(uploadsRootPath);
  } catch {
    throw new Error("Uploaded image path is outside the uploads directory.");
  }

  const candidatePath = input.uploadedImage.path.trim();
  if (!candidatePath) {
    throw new Error("Uploaded image path is outside the uploads directory.");
  }

  let resolvedPath: string;
  try {
    resolvedPath = await realpath(candidatePath);
  } catch (error) {
    const code = (error as NodeJS.ErrnoException | null)?.code;
    if (code === "ENOENT" || code === "ENOTDIR") {
      throw new Error(`Uploaded image not found: ${input.uploadedImage.fileName}`, {
        cause: error,
      });
    }
    throw error;
  }

  const rel = relative(uploadsRoot, resolvedPath);
  if (!rel || rel === ".." || rel.startsWith(`..${sep}`) || isAbsolute(rel)) {
    throw new Error("Uploaded image path is outside the uploads directory.");
  }

  const handle = await open(resolvedPath, READ_UPLOAD_OPEN_FLAGS);
  try {
    const stats = await handle.stat();
    if (!stats.isFile()) {
      throw new Error("Uploaded image path is not a regular file.");
    }
    if (stats.size > MAX_UPLOADED_IMAGE_BYTES) {
      throw new Error(
        `Uploaded image exceeds the ${MAX_UPLOADED_IMAGE_BYTES} byte limit (${stats.size} bytes).`,
      );
    }
    const bytes = await handle.readFile();
    return { bytes, resolvedPath, size: bytes.byteLength };
  } finally {
    await handle.close();
  }
}

/** Saves an image a client sent inline, so records can name the file instead of its bytes. */
export async function writeUploadedImage(input: {
  paseoHome: string;
  data: string;
  mimeType: string;
}): Promise<UploadedFileAttachment & { role: "image" }> {
  const bytes = Buffer.from(input.data, "base64");
  const id = `upload_${randomUUID()}`;
  const subtype = input.mimeType.split("/")[1]?.replace(/[^a-z0-9]/gi, "") || "bin";
  const fileName = `image.${subtype}`;
  const directory = join(input.paseoHome, "uploads", id);
  const path = join(directory, fileName);
  await mkdir(directory, { recursive: true });
  await writeFile(path, bytes);
  return {
    type: "uploaded_file",
    role: "image",
    id,
    fileName,
    mimeType: input.mimeType,
    size: bytes.byteLength,
    path,
  };
}

interface FileUploadStoreOptions {
  paseoHome: string;
  staleUploadTimeoutMs?: number;
}

interface PendingUpload {
  requestId: string;
  id: string;
  source: object;
  completed: boolean;
  finished(response: FileUploadResponse | null): void;
  fileName: string;
  mimeType: string;
  size: number;
  path: string;
  writePath: string;
  receivedBytes: number;
  started: boolean;
  staleTimeout: ReturnType<typeof setTimeout>;
  queue: Promise<void>;
  cleanup?: Promise<void>;
}

export class FileUploadStore {
  private static readonly defaultStaleUploadTimeoutMs = 10 * 60 * 1000;

  private readonly paseoHome: string;
  private readonly staleUploadTimeoutMs: number;
  private readonly defaultSource = {};
  private readonly pending = new Map<object, Map<string, PendingUpload>>();

  constructor(options: FileUploadStoreOptions) {
    this.paseoHome = options.paseoHome;
    this.staleUploadTimeoutMs =
      options.staleUploadTimeoutMs ?? FileUploadStore.defaultStaleUploadTimeoutMs;
  }

  beginUpload(
    request: FileUploadRequest,
    source: object = this.defaultSource,
    finished: (response: FileUploadResponse | null) => void = () => {},
    publishOnComplete = false,
  ): () => Promise<void> {
    const existingUpload = this.pending.get(source)?.get(request.requestId);
    if (existingUpload) void this.cancel(existingUpload).catch(() => {});
    const fileName = sanitizeFileName(request.fileName);
    const id = `upload_${randomUUID()}`;
    const uploadDir = join(this.paseoHome, "uploads", id);
    const upload: PendingUpload = {
      requestId: request.requestId,
      id,
      source,
      completed: false,
      finished,
      fileName,
      mimeType: request.mimeType,
      size: request.size,
      path: join(uploadDir, fileName),
      writePath: join(uploadDir, publishOnComplete ? ".pending-upload" : fileName),
      receivedBytes: 0,
      started: false,
      staleTimeout: this.createStaleUploadTimeout(source, request.requestId),
      queue: Promise.resolve(),
    };
    const uploads = this.pending.get(source) ?? new Map<string, PendingUpload>();
    uploads.set(request.requestId, upload);
    this.pending.set(source, uploads);
    return () => this.cancel(upload);
  }

  async receiveFrame(
    frame: FileTransferFrame,
    source: object = this.defaultSource,
  ): Promise<FileUploadResponse | null> {
    const upload = this.pending.get(source)?.get(frame.requestId);
    if (!upload) {
      return null;
    }
    this.refreshStaleUploadTimeout(upload);

    const operation = upload.queue.then(() => this.applyFrame(upload, frame));
    void operation.then(
      (response) => {
        if (response) upload.finished(response);
        return undefined;
      },
      () => upload.finished(null),
    );
    upload.queue = operation.then(
      () => undefined,
      () => undefined,
    );
    return operation;
  }

  private async applyFrame(
    upload: PendingUpload,
    frame: FileTransferFrame,
  ): Promise<FileUploadResponse | null> {
    if (this.pending.get(upload.source)?.get(upload.requestId) !== upload) {
      return null;
    }

    try {
      if (frame.opcode === FileTransferOpcode.FileBegin) {
        await this.startWriting(upload);
        return null;
      }
      if (frame.opcode === FileTransferOpcode.FileChunk) {
        await this.writeChunk(upload, frame.payload);
        return null;
      }
      return await this.completeUpload(upload);
    } catch (error) {
      await this.removeFailedUpload(upload);
      return buildUploadResponse(upload, getErrorMessage(error));
    }
  }

  private async startWriting(upload: PendingUpload): Promise<void> {
    if (upload.started) throw new Error("Upload begin frame repeated.");
    await mkdir(join(this.paseoHome, "uploads", upload.id), { recursive: true });
    await writeFile(upload.writePath, new Uint8Array());
    upload.started = true;
  }

  private async writeChunk(upload: PendingUpload, bytes: Uint8Array): Promise<void> {
    if (!upload.started) {
      throw new Error("Upload chunks arrived before file begin.");
    }
    const nextReceivedBytes = upload.receivedBytes + bytes.byteLength;
    if (nextReceivedBytes > upload.size) {
      throw new Error(
        `Upload exceeded declared size: expected ${upload.size}, received ${nextReceivedBytes}.`,
      );
    }
    await appendFile(upload.writePath, bytes);
    upload.receivedBytes += bytes.byteLength;
  }

  private async completeUpload(upload: PendingUpload): Promise<FileUploadResponse> {
    if (!upload.started) throw new Error("Upload ended before file begin.");
    this.clearPendingUpload(upload);
    if (upload.receivedBytes !== upload.size) {
      await this.removeUploadDirectory(upload);
      return buildUploadResponse(
        upload,
        `Upload size mismatch: expected ${upload.size}, received ${upload.receivedBytes}.`,
      );
    }
    if (upload.writePath !== upload.path) await rename(upload.writePath, upload.path);
    await assertUploadedFileMatches(upload);
    upload.completed = true;
    return buildUploadResponse(upload, null);
  }

  private createStaleUploadTimeout(
    source: object,
    requestId: string,
  ): ReturnType<typeof setTimeout> {
    const timeout = setTimeout(() => {
      const upload = this.pending.get(source)?.get(requestId);
      if (upload) void this.cancel(upload).catch(() => {});
    }, this.staleUploadTimeoutMs);
    timeout.unref?.();
    return timeout;
  }

  private refreshStaleUploadTimeout(upload: PendingUpload): void {
    clearTimeout(upload.staleTimeout);
    upload.staleTimeout = this.createStaleUploadTimeout(upload.source, upload.requestId);
  }

  private cancel(upload: PendingUpload): Promise<void> {
    if (upload.cleanup) return upload.cleanup;
    this.clearPendingUpload(upload);
    upload.cleanup = upload.queue.then(async () => {
      if (!upload.completed) await this.removeUploadDirectory(upload);
      return undefined;
    });
    upload.finished(null);
    return upload.cleanup;
  }

  private clearPendingUpload(upload: PendingUpload): void {
    clearTimeout(upload.staleTimeout);
    const uploads = this.pending.get(upload.source);
    if (uploads?.get(upload.requestId) === upload) uploads.delete(upload.requestId);
    if (uploads?.size === 0) this.pending.delete(upload.source);
  }

  private async removeFailedUpload(upload: PendingUpload): Promise<void> {
    this.clearPendingUpload(upload);
    await this.removeUploadDirectory(upload);
  }

  private async removeUploadDirectory(upload: PendingUpload): Promise<void> {
    await rm(join(this.paseoHome, "uploads", upload.id), { recursive: true, force: true });
  }
}

function buildUploadResponse(upload: PendingUpload, error: string | null): FileUploadResponse {
  return {
    type: "file.upload.response",
    payload: {
      requestId: upload.requestId,
      file: error
        ? null
        : {
            type: "uploaded_file",
            id: upload.id,
            fileName: upload.fileName,
            mimeType: upload.mimeType,
            size: upload.size,
            path: upload.path,
          },
      error,
    },
  };
}

// lstat, not stat: the receipt must describe the path itself, not whatever a link points to.
async function assertUploadedFileMatches(upload: PendingUpload): Promise<void> {
  const stats = await lstat(upload.path).catch(() => null);
  if (!stats) throw new Error("Uploaded file is missing on disk.");
  if (!stats.isFile()) throw new Error("Uploaded file is not a regular file.");
  if (stats.size !== upload.size) {
    throw new Error(
      `Uploaded file size mismatch: expected ${upload.size}, found ${stats.size} on disk.`,
    );
  }
}

// Most file systems cap a single file name at 255 bytes.
const MAX_FILE_NAME_BYTES = 255;

// Keeps the client's file name, replacing only what cannot appear in a single
// file name on Linux, macOS, or Windows.
function sanitizeFileName(value: string): string {
  const name = basename(value)
    .replace(/[\p{Cc}\\/:*?"<>|]/gu, "_")
    .trim();
  return fitFileNameLength(name.length > 0 && name !== "." && name !== ".." ? name : "upload");
}

function fitFileNameLength(name: string): string {
  if (Buffer.byteLength(name) <= MAX_FILE_NAME_BYTES) return name;
  const extension = extname(name);
  const keptExtension = Buffer.byteLength(extension) < MAX_FILE_NAME_BYTES ? extension : "";
  let stem = "";
  for (const char of name.slice(0, name.length - keptExtension.length)) {
    if (Buffer.byteLength(stem + char + keptExtension) > MAX_FILE_NAME_BYTES) break;
    stem += char;
  }
  return stem + keptExtension;
}
