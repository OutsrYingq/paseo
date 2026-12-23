import { constants } from "node:fs";
import { open, realpath } from "node:fs/promises";
import { join } from "node:path";
import type { AgentAttachment } from "@getpaseo/protocol/messages";
import type { AgentPromptInput } from "./agent-sdk-types.js";

const MAX_BYTES = 64 * 1024;
const textName =
  /^(?:Dockerfile|Makefile|[^/\\:\p{Cc}]+\.(?:md|go|tsx?|jsx?|py|rs|java|c|h|cpp|hpp|sh|sql|json|ya?ml|toml))$/iu;

export function workerDocumentBlock(text: string) {
  return { type: "text", mimeType: "text/plain", workerDocument: true, text } as const;
}

export function hasWorkerDocument(prompt: AgentPromptInput): boolean {
  return (
    Array.isArray(prompt) &&
    prompt.some((block) => "workerDocument" in block && block.workerDocument === true)
  );
}

export function normalizeWorkerUploadFileName(raw: string): string {
  if (/\p{Cc}/u.test(raw)) return raw;
  const withoutDrive = raw.replace(/^[A-Za-z]:/, "");
  const sep = Math.max(withoutDrive.lastIndexOf("/"), withoutDrive.lastIndexOf("\\"));
  return (sep >= 0 ? withoutDrive.slice(sep + 1) : withoutDrive).trim();
}

export function checkWorkerTextUpload(name: string, size: number): void {
  if (!textName.test(name)) throw new Error("Worker attachments must be Markdown or source files");
  if (size > MAX_BYTES) throw new Error("Worker text input exceeds 64 KiB");
}

export async function workerDocumentText(
  home: string,
  question: string,
  attachments: readonly AgentAttachment[],
): Promise<string> {
  const root = await realpath(join(home, "uploads")).catch(() => null);
  if (!root) throw new Error("Attachment unavailable on this Worker Host");
  const parts = [question ? `User request: ${question}` : "Attached documents:"];
  let remaining = MAX_BYTES - Buffer.byteLength(parts[0]!);
  for (const attachment of attachments) {
    if (
      attachment.type !== "uploaded_file" ||
      attachment.role === "image" ||
      !/^upload_[0-9a-f-]{36}$/u.test(attachment.id)
    ) {
      throw new Error("Expected a text file uploaded to the current Worker Host");
    }
    const { fileName, id, size } = attachment;
    checkWorkerTextUpload(fileName, size);
    const header = `\n\nFile: ${fileName}\n`,
      end = "\n[End of file]";
    remaining -= Buffer.byteLength(header) + Buffer.byteLength(end) + size;
    if (remaining < 0) throw new Error("Worker text input exceeds 64 KiB");
    // Only completed, server-named directories are addressable. Never open a client-supplied path.
    const path = join(root, id, fileName);
    if ((await realpath(path).catch(() => null)) !== path)
      throw new Error("Attachment unavailable on this Worker Host");
    const handle = await open(path, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0));
    try {
      const stat = await handle.stat();
      if (!stat.isFile() || stat.size !== size) throw new Error("Attachment size mismatch");
      const bytes = await handle.readFile();
      if (bytes.includes(0)) throw new Error("Binary files are not Worker text attachments");
      parts.push(
        header,
        new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes),
        end,
      );
    } finally {
      await handle.close();
    }
  }
  return parts.join("");
}
