import type {
  AgentAttachment,
  FirstAgentContext,
  UploadedFileAttachment,
  UploadedImage,
} from "@getpaseo/protocol/messages";
import { renderPromptAttachmentAsText } from "@getpaseo/protocol/prompt-attachment-text";
import type { Logger } from "pino";
import {
  readUploadedImageFile,
  readWorkerUploadedImageFile,
  writeUploadedImage,
} from "../file-upload/index.js";
import type { AgentPromptContentBlock, AgentPromptInput } from "./agent-sdk-types.js";
import { sniffRasterMimeType } from "./image-dimensions.js";
import { preprocessImages, type ImageLimits } from "./preprocess-image.js";
import { validateWorkerImage, validateWorkerImageCount } from "./providers/worker-inline-images.js";

export { renderPromptAttachmentAsText };

export interface ResolvedAgentPrompt {
  prompt: AgentPromptInput;
  /** Un-preprocessed v0.18.2-compatible prompt input for rollback-safe receipt fingerprinting. */
  fingerprintPrompt: AgentPromptInput;
  uploadedImages: UploadedImage[];
  /** The uploaded images the client sent, without the files just saved from inline images. */
  clientUploadedImages: UploadedImage[];
  /** Un-sniffed v0.18.2-compatible client uploaded image descriptors for receipt fingerprinting. */
  fingerprintUploadedImages: UploadedImage[];
  /** What a queued message saves: inline images as uploaded files, then the sent attachments. */
  attachments: AgentAttachment[];
}

export function buildAgentPrompt(
  text: string,
  images?: Array<{ data: string; mimeType: string }>,
  attachments?: AgentAttachment[],
): AgentPromptInput {
  const normalized = text.trim();
  const hasImages = (images?.length ?? 0) > 0;
  const hasAttachments = (attachments?.length ?? 0) > 0;
  if (!hasImages && !hasAttachments) {
    return normalized;
  }

  const chatHistoryAttachments: AgentAttachment[] = [];
  const otherAttachments: AgentAttachment[] = [];
  for (const attachment of attachments ?? []) {
    if (attachment.type === "text" && attachment.contextKind === "chat_history") {
      chatHistoryAttachments.push(attachment);
    } else {
      otherAttachments.push(attachment);
    }
  }

  const blocks: AgentPromptContentBlock[] = [...chatHistoryAttachments];
  if (normalized.length > 0) {
    blocks.push({ type: "text", text: normalized });
  }
  for (const image of images ?? []) {
    blocks.push({
      type: "image",
      data: image.data,
      mimeType: image.mimeType,
    });
  }
  blocks.push(...otherAttachments);
  return blocks;
}

function isUploadedImageAttachment(
  attachment: AgentAttachment,
): attachment is UploadedFileAttachment & { role: "image" } {
  return attachment.type === "uploaded_file" && attachment.role === "image";
}

function validateStrictInlineImages(
  inlineImages: readonly { data: string; mimeType: string }[],
  inputUploadedImageCount: number,
): void {
  validateWorkerImageCount(inlineImages.length + inputUploadedImageCount);
  for (const image of inlineImages) {
    validateWorkerImage(image);
    if (!sniffRasterMimeType(Buffer.from(image.data, "base64"))) {
      throw new Error(
        "Uploaded image content is not a supported raster image (PNG, JPEG, WebP, or GIF)",
      );
    }
  }
}

function validateStrictProcessedImages(
  processedImages: readonly { data: string; mimeType: string }[],
): void {
  if (processedImages.length === 0) return;
  validateWorkerImageCount(processedImages.length);
  for (const image of processedImages) {
    validateWorkerImage(image);
  }
}

/**
 * Inline images are saved as uploaded files, so history records name a file instead of its bytes.
 */
export async function resolveAgentPrompt(input: {
  paseoHome?: string;
  text: string;
  images?: Array<{ data: string; mimeType: string }>;
  attachments?: AgentAttachment[];
  imageLimits?: ImageLimits;
  strictUploadedImages?: boolean;
  logger?: Logger;
}): Promise<ResolvedAgentPrompt> {
  const inlineImages = input.images ?? [];
  const inputAttachments = input.attachments ?? [];
  if (input.strictUploadedImages) {
    validateStrictInlineImages(
      inlineImages,
      inputAttachments.filter(isUploadedImageAttachment).length,
    );
  }
  if (inlineImages.length > 0 && !input.paseoHome) {
    throw new Error("paseoHome is required to save inline images.");
  }
  const savedInlineImages = await Promise.all(
    inlineImages.map((image) =>
      writeUploadedImage({ paseoHome: input.paseoHome as string, ...image }),
    ),
  );
  const attachments = [...savedInlineImages, ...inputAttachments];
  const uploadedImages: UploadedImage[] = [];
  const uploadedImageAttachments: Array<UploadedFileAttachment & { role: "image" }> = [];
  const remainingAttachments: AgentAttachment[] = [];
  for (const attachment of attachments) {
    if (isUploadedImageAttachment(attachment)) {
      uploadedImageAttachments.push(attachment);
    } else {
      remainingAttachments.push(attachment);
    }
  }

  const savedInlineImageIds = new Set(savedInlineImages.map((image) => image.id));
  const uploadedPayloads: Array<{ data: string; mimeType: string }> = [];
  const rawFingerprintImages: Array<{ data: string; mimeType: string }> = [...inlineImages];
  const fingerprintUploadedImages: UploadedImage[] = [];
  if (uploadedImageAttachments.length > 0) {
    if (!input.paseoHome) {
      throw new Error("paseoHome is required to resolve uploaded image attachments.");
    }
    for (const attachment of uploadedImageAttachments) {
      const uploadedImage: UploadedImage = {
        id: attachment.id,
        fileName: attachment.fileName,
        mimeType: attachment.mimeType,
        size: attachment.size,
        path: attachment.path,
      };
      const isFreshInlineImage = savedInlineImageIds.has(attachment.id);
      const file = input.strictUploadedImages
        ? await readWorkerUploadedImageFile({
            paseoHome: input.paseoHome,
            uploadedImage,
          })
        : await readUploadedImageFile({
            paseoHome: input.paseoHome,
            uploadedImage,
          });
      const base64 = file.bytes.toString("base64");
      const storedMimeType = sniffRasterMimeType(file.bytes) ?? attachment.mimeType;
      uploadedPayloads.push({
        data: base64,
        mimeType: storedMimeType,
      });
      if (!isFreshInlineImage) {
        rawFingerprintImages.push({
          data: base64,
          mimeType: attachment.mimeType,
        });
        fingerprintUploadedImages.push({
          ...uploadedImage,
          size: file.size,
          path: file.resolvedPath,
        });
      }
      uploadedImages.push({
        ...uploadedImage,
        mimeType: storedMimeType,
        size: file.size,
        path: file.resolvedPath,
      });
    }
  }

  const processedImages =
    uploadedPayloads.length > 0
      ? ((await preprocessImages({
          images: uploadedPayloads,
          limits: input.imageLimits,
          logger: input.logger,
        })) ?? [])
      : [];

  if (input.strictUploadedImages) {
    validateStrictProcessedImages(processedImages);
  }

  return {
    prompt: buildAgentPrompt(input.text, processedImages, remainingAttachments),
    fingerprintPrompt: buildAgentPrompt(input.text, rawFingerprintImages, remainingAttachments),
    uploadedImages,
    clientUploadedImages: uploadedImages.filter((image) => !savedInlineImageIds.has(image.id)),
    fingerprintUploadedImages,
    attachments,
  };
}

export type WorkspaceNamingContext = FirstAgentContext & { imageCount?: number };

export function buildAgentBranchNameSeed(
  firstAgentContext:
    | { prompt?: string; imageCount?: number; attachments?: readonly AgentAttachment[] }
    | undefined,
): string | undefined {
  if (!firstAgentContext) {
    return undefined;
  }
  const parts: string[] = [];
  const prompt = firstAgentContext.prompt?.trim();
  if (prompt) {
    parts.push(["<user-prompt>", prompt, "</user-prompt>"].join("\n"));
  }
  const renderedAttachments: string[] = [];
  const { imageCount } = firstAgentContext;
  if (imageCount) {
    renderedAttachments.push(
      imageCount === 1 ? "1 image attachment" : String(imageCount) + " image attachments",
    );
  }
  for (const attachment of firstAgentContext.attachments ?? []) {
    const rendered = renderPromptAttachmentAsText(attachment).trim();
    if (rendered) {
      renderedAttachments.push(rendered);
    }
  }
  if (renderedAttachments.length > 0) {
    parts.push(["<attachments>", renderedAttachments.join("\n\n"), "</attachments>"].join("\n"));
  }
  return parts.length > 0 ? parts.join("\n\n") : undefined;
}
