import { i18n } from "@/i18n/i18next";
import type { ComposerDeliveryAttempt, ComposerDeliveryOptions } from "@/composer/actions";

export type AgentInputSubmitResult = "noop" | "queued" | "submitted" | "failed";

export class ComposerDraftRetry<TAttachment> {
  private pending?: {
    options: ComposerDeliveryOptions;
    text: string;
    attachments: readonly TAttachment[];
  };
  revision = 0;

  invalidate() {
    this.pending = undefined;
    this.revision++;
  }

  take(text: string, attachments: readonly TAttachment[]): ComposerDeliveryOptions | undefined {
    const pending = this.pending;
    this.invalidate();
    if (
      pending?.text === text &&
      pending.attachments.length === attachments.length &&
      attachments.every((attachment, index) => attachment === pending.attachments[index])
    ) {
      return pending.options;
    }
  }

  remember(options: ComposerDeliveryOptions, text: string, attachments: readonly TAttachment[]) {
    this.pending = { options, text, attachments };
  }
}

export interface AgentInputSubmitActionInput<TAttachment> {
  message: string;
  attachments: TAttachment[];
  hasExternalContent?: boolean;
  allowEmptySubmit?: boolean;
  submitBehavior?: "clear" | "preserve-and-lock";
  forceSend?: boolean;
  isAgentRunning: boolean;
  canSubmit: boolean;
  queueMessage: (input: { message: string; attachments: TAttachment[] }) => void;
  submitMessage: (input: {
    message: string;
    attachments: TAttachment[];
    delivery?: ComposerDeliveryAttempt;
  }) => Promise<void>;
  retry?: ComposerDraftRetry<TAttachment>;
  clearDraft: (lifecycle: "sent" | "abandoned") => void;
  setUserInput: (text: string) => void;
  setAttachments: (attachments: TAttachment[]) => void;
  setSendError: (message: string | null) => void;
  setIsProcessing: (isProcessing: boolean) => void;
  onSubmitError?: (error: unknown) => void;
  failedToSendMessage?: string;
}

export async function submitAgentInput<TAttachment>(
  input: AgentInputSubmitActionInput<TAttachment>,
): Promise<AgentInputSubmitResult> {
  const trimmedMessage = input.message.trim();
  const attachments = input.attachments;
  const shouldClearOnSubmit = input.submitBehavior !== "preserve-and-lock";

  if (
    !trimmedMessage &&
    attachments.length === 0 &&
    !input.hasExternalContent &&
    !input.allowEmptySubmit
  ) {
    return "noop";
  }

  if (!input.canSubmit) {
    return "noop";
  }

  if (input.isAgentRunning && !input.forceSend) {
    input.queueMessage({ message: trimmedMessage, attachments });
    if (shouldClearOnSubmit) {
      input.setUserInput("");
      input.setAttachments([]);
    }
    return "queued";
  }

  return submitDraftMessage(input, trimmedMessage, shouldClearOnSubmit);
}

async function submitDraftMessage<TAttachment>(
  input: AgentInputSubmitActionInput<TAttachment>,
  trimmedMessage: string,
  shouldClearOnSubmit: boolean,
): Promise<AgentInputSubmitResult> {
  const { attachments } = input;

  const retry = input.retry;
  const retryOptions = retry?.take(trimmedMessage, attachments);
  let unknownOptions: ComposerDeliveryOptions | undefined;
  // Clear immediately so the submitted timeline row and composer state stay in sync.
  if (shouldClearOnSubmit) {
    input.setUserInput("");
    input.setAttachments([]);
  }
  input.setSendError(null);
  input.setIsProcessing(true);
  const revision = retry?.revision;

  try {
    await input.submitMessage({
      message: trimmedMessage,
      attachments,
      ...(retry
        ? { delivery: { retry: retryOptions, onUnknown: (options) => (unknownOptions = options) } }
        : {}),
    });
    input.clearDraft("sent");
    input.setIsProcessing(false);
    return "submitted";
  } catch (error) {
    input.onSubmitError?.(error);
    const unchanged = retry?.revision === revision;
    if (shouldClearOnSubmit && unchanged) {
      input.setUserInput(trimmedMessage);
      input.setAttachments(attachments);
    }
    const retryableOptions = unknownOptions ?? retryOptions;
    if (unchanged && retryableOptions)
      retry?.remember(retryableOptions, trimmedMessage, attachments);
    input.setSendError(
      error instanceof Error
        ? error.message
        : (input.failedToSendMessage ?? i18n.t("composer.errors.failedToSend")),
    );
    input.setIsProcessing(false);
    return "failed";
  }
}
