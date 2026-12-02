const MAX_INLINE_IMAGES = 4;
const MAX_INLINE_IMAGE_BYTES = 1024 * 1024;
const INLINE_IMAGE_MIME_TYPES: Record<string, true> = {
  "image/png": true,
  "image/jpeg": true,
  "image/webp": true,
  "image/gif": true,
};

export function validateWorkerCodexImageCount(count: number): void {
  if (count > MAX_INLINE_IMAGES) {
    throw new Error(`Worker Codex accepts at most ${MAX_INLINE_IMAGES} inline images per message`);
  }
}

export function validateWorkerCodexImage({
  data,
  mimeType,
}: {
  data: string;
  mimeType: string;
}): void {
  if (!Object.hasOwn(INLINE_IMAGE_MIME_TYPES, mimeType)) {
    throw new Error(
      "Worker Codex inline image has unsupported MIME type; use PNG, JPEG, WebP or GIF",
    );
  }
  let padding = 0;
  if (data.endsWith("==")) padding = 2;
  else if (data.endsWith("=")) padding = 1;
  if ((data.length * 3) / 4 - padding > MAX_INLINE_IMAGE_BYTES) {
    throw new Error("Worker Codex inline image exceeds 1 MiB");
  }
  // Check canonical base64 without allocating a decoded copy.
  if (
    data.length % 4 !== 0 ||
    !/^[A-Za-z0-9+/]+={0,2}$/.test(data) ||
    (padding === 2 && !"AQgw".includes(data.charAt(data.length - 3))) ||
    (padding === 1 && !"AEIMQUYcgkosw048".includes(data.charAt(data.length - 2)))
  ) {
    throw new Error("Worker Codex inline image must contain valid base64");
  }
}
