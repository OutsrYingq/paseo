import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import path from "node:path";
import { z } from "zod";
import { writeJsonFileAtomic } from "../atomic-file.js";

const ReceiptSchema = z.object({
  fingerprint: z.string(),
  state: z.enum(["pending", "completed"]),
  agentId: z.string(),
});
const ConversationBinding = z.object({ fingerprint: z.string(), runId: z.string().nullable() });
interface SendMessageInput {
  agentId: string;
  messageId: string;
  request: unknown;
  /**
   * Delivers the message. It awaits `beforeDispatch` immediately before the provider can receive
   * the message; a failure before that call proves nothing was submitted and leaves no receipt.
   */
  send: (beforeDispatch: () => Promise<void>) => Promise<void>;
}

export const fingerprintMessageRequest = digest;

/** Owns message delivery receipts; creation is owned by CreationService. */
export class MessageReceipts {
  private readonly pending = new Map<string, Promise<void>>();
  constructor(private readonly directory: string) {}

  send(input: SendMessageInput): Promise<void> {
    // Preserve the existing on-disk identity and shape across daemon upgrades.
    const key = digest(["send", input.agentId, input.messageId]);
    const previous = this.pending.get(key);
    const result = (previous ? previous.catch(() => undefined) : Promise.resolve()).then(() =>
      this.sendOnce(key, input),
    );
    this.pending.set(key, result);
    void result
      .finally(() => {
        if (this.pending.get(key) === result) this.pending.delete(key);
      })
      .catch(() => undefined);
    return result;
  }

  /** Queue admission and dispatch are separate lifetimes on a Central Worker. */
  async beginQueued(
    agentId: string,
    messageId: string,
    fingerprint: string,
    reserve: () => void | Promise<void>,
  ): Promise<boolean> {
    const file = this.sendFile(agentId, messageId);
    if (await this.completed(file, fingerprint)) return false;
    await reserve();
    await writeJsonFileAtomic(file, { fingerprint, agentId, state: "pending" });
    return true;
  }

  completeQueued(agentId: string, messageId: string, fingerprint: string): Promise<void> {
    return writeJsonFileAtomic(this.sendFile(agentId, messageId), {
      fingerprint,
      agentId,
      state: "completed",
    });
  }

  /** Called inside the Host send lane for this request identity. AP owns the operation receipt. */
  async bindConversationRun(input: {
    agentId: string;
    messageId: string;
    operation: "send" | "stop";
    text?: string;
    capture: () => Promise<string | null>;
  }): Promise<string | null> {
    const file = path.join(
      this.directory,
      `${digest(["ap-conversation", input.operation, input.agentId, input.messageId])}.json`,
    );
    const fingerprint = digest(input.text ?? null);
    const saved = await readFile(file, "utf8").catch((error: unknown) => {
      if (error instanceof Error && "code" in error && error.code === "ENOENT") return null;
      throw error;
    });
    if (saved !== null) {
      const binding = ConversationBinding.parse(JSON.parse(saved));
      if (binding.fingerprint !== fingerprint) throw new Error("agent_request_key_conflict");
      return binding.runId;
    }
    const runId = await input.capture();
    await writeJsonFileAtomic(file, { fingerprint, runId });
    return runId;
  }

  private sendFile(agentId: string, messageId: string): string {
    return path.join(this.directory, `${digest(["send", agentId, messageId])}.json`);
  }

  private async completed(file: string, fingerprint: string): Promise<boolean> {
    const existing = await readReceipt(file);
    if (!existing) return false;
    if (existing.fingerprint !== fingerprint) throw new Error("agent_request_key_conflict");
    if (existing.state === "completed") return true;
    throw new Error("agent_request_outcome_unknown");
  }

  private async sendOnce(key: string, input: SendMessageInput): Promise<void> {
    const file = path.join(this.directory, `${key}.json`);
    const fingerprint = digest(input.request);
    if (await this.completed(file, fingerprint)) return;
    const receipt = { fingerprint, agentId: input.agentId };
    let pending: Promise<void> | null = null;
    await input.send(() => {
      pending ??= writeJsonFileAtomic(file, { ...receipt, state: "pending" });
      return pending;
    });
    await writeJsonFileAtomic(file, { ...receipt, state: "completed" });
  }
}

async function readReceipt(file: string): Promise<z.infer<typeof ReceiptSchema> | null> {
  try {
    return ReceiptSchema.parse(JSON.parse(await readFile(file, "utf8")));
  } catch (error) {
    if (error instanceof Error && "code" in error && error.code === "ENOENT") return null;
    throw error;
  }
}

function digest(value: unknown): string {
  return createHash("sha256")
    .update(
      JSON.stringify(value, (_key, candidate: unknown) => {
        if (candidate !== null && typeof candidate === "object" && !Array.isArray(candidate)) {
          return Object.fromEntries(
            Object.entries(candidate).sort(([a], [b]) => a.localeCompare(b)),
          );
        }
        return candidate;
      }),
    )
    .digest("hex");
}
