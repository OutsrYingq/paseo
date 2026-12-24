import type { ImageLimits } from "../preprocess-image.js";

const MAX_INLINE_IMAGES = 4;
const MAX_INLINE_IMAGE_BYTES = 1024 * 1024;
export const MAX_WORKER_IMAGES = MAX_INLINE_IMAGES;
export const MAX_WORKER_UPLOADED_IMAGE_BYTES = 15 * 1024 * 1024;
export const MAX_WORKER_IN_FLIGHT_UPLOADS = 4;

/**
 * Worker image preprocessing limits:
 * - `maxBytes: 1_398_100` base64 chars <= 1,048,575 raw bytes (fits inside `MAX_INLINE_IMAGE_BYTES`).
 * - `maxSourceBytes: 20 MiB` base64 chars == 15 MiB raw (`MAX_WORKER_UPLOADED_IMAGE_BYTES`).
 * - `maxSourcePixels: 25_000_000` caps WASM RGBA decode memory at ~100 MB on shared Central.
 */
export const WORKER_IMAGE_PREPROCESS_LIMITS: Required<ImageLimits> = {
  maxDimension: 2000,
  maxBytes: 1_398_100,
  maxSourceBytes: 20 * 1024 * 1024,
  maxSourcePixels: 25_000_000,
};

const INLINE_IMAGE_MIME_TYPES: Record<string, true> = {
  "image/png": true,
  "image/jpeg": true,
  "image/webp": true,
  "image/gif": true,
};

const WORKER_UPLOADED_IMAGE_NAME = /^[^/\\:\p{Cc}]+\.(?:png|jpe?g|webp|gif|img)$/iu;
const WORKER_IMAGE_CANDIDATE_EXT = /\.(?:png|jpe?g|webp|gif|svg|bmp|heic|heif|ico|tiff?|avif)$/iu;
export const WORKER_UPLOAD_ID_PATTERN = /^upload_[0-9a-f-]{36}$/u;

export function normalizeWorkerImageMimeType(mimeType: string): string {
  return mimeType.split(";")[0]!.trim().toLowerCase();
}

export function isAllowedWorkerImageMimeType(mimeType: string): boolean {
  return Object.hasOwn(INLINE_IMAGE_MIME_TYPES, normalizeWorkerImageMimeType(mimeType));
}

export function isWorkerImageFileName(name: string): boolean {
  if (!name || name === "." || name === ".." || name === ".pending-upload") return false;
  if (name !== name.trim() || !WORKER_UPLOADED_IMAGE_NAME.test(name)) return false;
  const dot = name.lastIndexOf(".");
  return dot > 0 && name.slice(0, dot).trim().length > 0;
}

export function isValidWorkerUploadRef(id: string, fileName: string): boolean {
  return WORKER_UPLOAD_ID_PATTERN.test(id) && isWorkerImageFileName(fileName);
}

export function isSafeWorkerUploadPath(rawPath: string): boolean {
  const trimmed = rawPath.trim();
  return (
    Boolean(trimmed) &&
    !trimmed.split(/[\\/]+/).some((segment) => segment === ".." || segment === ".pending-upload")
  );
}

export function createWorkerUploadSlotLimiter(
  limit = MAX_WORKER_IN_FLIGHT_UPLOADS,
): () => (() => void) | null {
  let inFlight = 0;
  return () => {
    if (inFlight >= limit) return null;
    inFlight += 1;
    let released = false;
    return () => {
      if (released) return;
      released = true;
      inFlight = Math.max(0, inFlight - 1);
    };
  };
}

export function isWorkerImageUploadCandidate(fileName: string, mimeType: string): boolean {
  return (
    normalizeWorkerImageMimeType(mimeType).startsWith("image/") ||
    WORKER_IMAGE_CANDIDATE_EXT.test(fileName)
  );
}

export function checkWorkerImageUpload(fileName: string, mimeType: string, size: number): void {
  if (!isAllowedWorkerImageMimeType(mimeType)) {
    throw new Error("Worker image attachments must be PNG, JPEG, WebP, or GIF");
  }
  if (!isWorkerImageFileName(fileName)) {
    throw new Error("Worker image attachment has an unsupported file name");
  }
  if (!Number.isInteger(size) || size <= 0) {
    throw new Error("Worker image attachment must be non-empty");
  }
  if (size > MAX_WORKER_UPLOADED_IMAGE_BYTES) {
    throw new Error("Worker image attachment exceeds 15 MiB");
  }
}

export function validateWorkerImageCount(count: number): void {
  if (count > MAX_INLINE_IMAGES) {
    throw new Error(
      `Worker sessions accept at most ${MAX_INLINE_IMAGES} inline images per message`,
    );
  }
}

export function validateWorkerImage({ data, mimeType }: { data: string; mimeType: string }): void {
  if (!Object.hasOwn(INLINE_IMAGE_MIME_TYPES, mimeType)) {
    throw new Error("Worker inline image has unsupported MIME type; use PNG, JPEG, WebP or GIF");
  }
  let padding = 0;
  if (data.endsWith("==")) padding = 2;
  else if (data.endsWith("=")) padding = 1;
  if ((data.length * 3) / 4 - padding > MAX_INLINE_IMAGE_BYTES) {
    throw new Error("Worker inline image exceeds 1 MiB");
  }
  // Check canonical base64 without allocating a decoded copy.
  if (
    data.length % 4 !== 0 ||
    !/^[A-Za-z0-9+/]+={0,2}$/.test(data) ||
    (padding === 2 && !"AQgw".includes(data.charAt(data.length - 3))) ||
    (padding === 1 && !"AEIMQUYcgkosw048".includes(data.charAt(data.length - 2)))
  ) {
    throw new Error("Worker inline image must contain valid base64");
  }
}
