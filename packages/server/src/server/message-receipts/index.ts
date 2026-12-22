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

export type MessageReceiptState = "none" | "pending" | "completed" | "conflict";
interface SendMessageInput {
  agentId: string;
  messageId: string;
  request: unknown;
  /**
   * Delivers the message. It awaits `beforeDispatch` immediately before the provider can receive
   * the message; a failure before that call proves nothing was submitted and leaves no receipt.
   * Returning `"queued"` hands delivery ownership to the queue, so no completed receipt is written
   * until `complete` is called on dispatch.
   */
  send: (beforeDispatch: () => Promise<void>) => Promise<"queued" | void>;
}

interface AcceptMessageInput {
  agentId: string;
  messageId: string;
  request: unknown;
  /** Saves the message with its new owner. */
  admit: () => Promise<void>;
  /** When true, persist a v0.18.2-compatible durable `pending` receipt upon admission. */
  persistPending?: boolean;
}

/** The identity `send` and `accept` compare a retried request against. */
export function fingerprintRequest(request: unknown): string {
  return digest(request);
}

/** Alias matching v0.18.2 worker message receipt fingerprinting. */
export const fingerprintMessageRequest = fingerprintRequest;

/** Owns message delivery receipts; creation is owned by CreationService. */
export class MessageReceipts {
  private readonly pending = new Map<string, Promise<void>>();
  constructor(private readonly directory: string) {}

  send(input: SendMessageInput): Promise<void> {
    const key = receiptKey(input);
    return this.exclusive(key, () => this.sendOnce(key, input));
  }

  /**
   * Hands a message to an owner that delivers it later. A delivered message is not handed over
   * again, and no receipt is written until that owner calls `complete`.
   */
  accept(input: AcceptMessageInput): Promise<void> {
    const key = receiptKey(input);
    return this.exclusive(key, async () => {
      const fingerprint = digest(input.request);
      if (await this.isDelivered(key, fingerprint)) return;
      await input.admit();
      if (input.persistPending) {
        await writeJsonFileAtomic(this.file(key), {
          fingerprint,
          agentId: input.agentId,
          state: "pending",
        });
      }
    });
  }

  /** Records the delivery of an accepted message, so a client's retry reads as done. */
  complete(input: { agentId: string; messageId: string; fingerprint: string }): Promise<void> {
    const { agentId, fingerprint } = input;
    const key = receiptKey(input);
    return this.exclusive(key, () =>
      writeJsonFileAtomic(this.file(key), { fingerprint, agentId, state: "completed" }),
    );
  }

  /**
   * Records a durable `pending` receipt for an attempted delivery without downgrading an already
   * completed receipt. Keeps the exact v0.18.2 JSON shape for rollback compatibility.
   */
  markPending(agentId: string, messageId: string, fingerprint: string): Promise<void> {
    const key = receiptKey({ agentId, messageId });
    return this.exclusive(key, async () => {
      const existing = await readReceipt(this.file(key));
      if (existing) {
        if (existing.fingerprint !== fingerprint) throw new Error("agent_request_key_conflict");
        if (existing.state === "completed") return;
      }
      await writeJsonFileAtomic(this.file(key), { fingerprint, agentId, state: "pending" });
    });
  }

  /** Inspects the persisted receipt state for `(agentId, messageId)` against `fingerprint`. */
  getState(agentId: string, messageId: string, fingerprint: string): Promise<MessageReceiptState> {
    const key = receiptKey({ agentId, messageId });
    return this.exclusive(key, async () => {
      const existing = await readReceipt(this.file(key));
      if (!existing) return "none";
      if (existing.fingerprint !== fingerprint) return "conflict";
      return existing.state;
    });
  }

  /** Called inside the Host send lane for this request identity. AP owns the operation receipt. */
  bindConversationRun(input: {
    agentId: string;
    messageId: string;
    operation: "send" | "stop";
    text?: string;
    capture: () => Promise<string | null>;
  }): Promise<string | null> {
    const key = digest(["ap-conversation", input.operation, input.agentId, input.messageId]);
    return this.exclusive(key, async () => {
      const file = this.file(key);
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
    });
  }

  /** One operation per message at a time. */
  private exclusive<T>(key: string, action: () => Promise<T>): Promise<T> {
    const previous = this.pending.get(key);
    const result = (previous ? previous.catch(() => undefined) : Promise.resolve()).then(action);
    const tail = result.then(
      () => undefined,
      () => undefined,
    );
    this.pending.set(key, tail);
    void tail.finally(() => {
      if (this.pending.get(key) === tail) this.pending.delete(key);
    });
    return result;
  }

  private file(key: string): string {
    return path.join(this.directory, `${key}.json`);
  }

  private async isDelivered(key: string, fingerprint: string): Promise<boolean> {
    const existing = await readReceipt(this.file(key));
    if (!existing) return false;
    if (existing.fingerprint !== fingerprint) throw new Error("agent_request_key_conflict");
    if (existing.state === "completed") return true;
    // A provider may have accepted the message before its receipt was committed.
    throw new Error("agent_request_outcome_unknown");
  }

  private async sendOnce(key: string, input: SendMessageInput): Promise<void> {
    const file = this.file(key);
    const fingerprint = digest(input.request);
    if (await this.isDelivered(key, fingerprint)) return;
    const receipt = { fingerprint, agentId: input.agentId };
    let pending: Promise<void> | null = null;
    const outcome = await input.send(() => {
      pending ??= writeJsonFileAtomic(file, { ...receipt, state: "pending" });
      return pending;
    });
    if (outcome !== "queued") {
      await writeJsonFileAtomic(file, { ...receipt, state: "completed" });
    }
  }
}

// Preserve the existing on-disk identity and shape across daemon upgrades.
function receiptKey(input: { agentId: string; messageId: string }): string {
  return digest(["send", input.agentId, input.messageId]);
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
