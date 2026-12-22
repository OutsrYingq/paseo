import { createHash } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { afterEach, expect, test } from "vitest";
import { fingerprintMessageRequest, fingerprintRequest, MessageReceipts } from "./index.js";

const directories: string[] = [];
afterEach(async () => {
  await Promise.all(
    directories.splice(0).map((directory) => rm(directory, { recursive: true, force: true })),
  );
});
async function fixture() {
  const directory = await mkdtemp(path.join(tmpdir(), "agent-requests-"));
  directories.push(directory);
  return { directory, requests: new MessageReceipts(directory) };
}

test("message retries survive reconstruction without submitting twice", async () => {
  const { requests, directory } = await fixture();
  let deliveries = 0;
  const input = {
    agentId: "agent",
    messageId: "arrival",
    request: { text: "hello" },
    send: async (beforeDispatch: () => Promise<void>) => {
      await beforeDispatch();
      deliveries++;
    },
  };
  await Promise.all([requests.send(input), requests.send(input)]);
  await new MessageReceipts(directory).send(input);
  expect(deliveries).toBe(1);
  await requests.send({ ...input, agentId: "another" });
  expect(deliveries).toBe(2);
});

test("ambiguous provider delivery is never blindly replayed after restart", async () => {
  const { requests, directory } = await fixture();
  let deliveries = 0;
  const input = {
    agentId: "agent",
    messageId: "arrival",
    request: {},
    send: async (beforeDispatch: () => Promise<void>) => {
      await beforeDispatch();
      deliveries++;
      throw new Error("connection lost");
    },
  };
  await expect(requests.send(input)).rejects.toThrow("connection lost");
  await expect(new MessageReceipts(directory).send(input)).rejects.toThrow(
    "agent_request_outcome_unknown",
  );
  expect(deliveries).toBe(1);
});

test("a send that fails before beforeDispatch can be retried with the same message", async () => {
  const { requests, directory } = await fixture();
  let available = false;
  let sends = 0;
  const input = {
    agentId: "agent",
    messageId: "message",
    request: {},
    send: async (beforeDispatch: () => Promise<void>) => {
      if (!available) throw new Error("mode change failed");
      await beforeDispatch();
      sends++;
    },
  };
  await expect(requests.send(input)).rejects.toThrow("mode change failed");
  available = true;
  await new MessageReceipts(directory).send(input);
  available = false;
  await requests.send(input);
  expect(sends).toBe(1);
});

test("a send that defers to the queue does not write a completed receipt until complete is called", async () => {
  const { requests, directory } = await fixture();
  let attempts = 0;
  const request = { prompt: "edit" };
  const input = {
    agentId: "agent",
    messageId: "deferred",
    request,
    send: async () => {
      attempts++;
      return "queued" as const;
    },
  };
  await requests.send(input);
  // Retrying before delivery completes is not suppressed by a premature completed receipt.
  await new MessageReceipts(directory).send(input);
  expect(attempts).toBe(2);

  // Once the queue completes delivery, retries observe the completed receipt.
  await requests.complete({
    agentId: "agent",
    messageId: "deferred",
    fingerprint: fingerprintRequest(request),
  });
  await new MessageReceipts(directory).send(input);
  expect(attempts).toBe(2);
});

test("an AP message retry keeps the original Run after Central restarts", async () => {
  const { requests, directory } = await fixture();
  let active = "run-1";
  const input = {
    agentId: "agent",
    messageId: "follow-up",
    operation: "send" as const,
    text: "literal @file",
    capture: async () => active,
  };
  expect(await requests.bindConversationRun(input)).toBe("run-1");
  active = "run-2";
  const reopened = new MessageReceipts(directory);
  expect(await reopened.bindConversationRun(input)).toBe("run-1");
  await expect(reopened.bindConversationRun({ ...input, text: "changed" })).rejects.toThrow(
    "agent_request_key_conflict",
  );
  // Stop binding is stored under a distinct key from send binding.
  expect(
    await reopened.bindConversationRun({
      agentId: "agent",
      messageId: "follow-up",
      operation: "stop",
      capture: async () => "run-2",
    }),
  ).toBe("run-2");

  // Verify exact v0.18.2 on-disk filename and JSON format for rollback safety.
  const sendBindingKey = createHash("sha256")
    .update(JSON.stringify(["ap-conversation", "send", "agent", "follow-up"]))
    .digest("hex");
  const raw = JSON.parse(await readFile(path.join(directory, `${sendBindingKey}.json`), "utf8"));
  expect(raw).toEqual({
    fingerprint: fingerprintMessageRequest("literal @file"),
    runId: "run-1",
  });
});

test("markPending, getState, and completed receipts keep v0.18.2 on-disk compatibility", async () => {
  const { requests, directory } = await fixture();
  const fp = fingerprintMessageRequest({ b: 2, a: 1 });
  expect(fp).toBe(fingerprintRequest({ a: 1, b: 2 }));

  expect(await requests.getState("agent-1", "msg-1", fp)).toBe("none");

  await requests.markPending("agent-1", "msg-1", fp);
  expect(await requests.getState("agent-1", "msg-1", fp)).toBe("pending");
  expect(await requests.getState("agent-1", "msg-1", "other-fp")).toBe("conflict");
  await expect(requests.markPending("agent-1", "msg-1", "other-fp")).rejects.toThrow(
    "agent_request_key_conflict",
  );

  const receiptKey = createHash("sha256")
    .update(JSON.stringify(["send", "agent-1", "msg-1"]))
    .digest("hex");
  expect(JSON.parse(await readFile(path.join(directory, `${receiptKey}.json`), "utf8"))).toEqual({
    fingerprint: fp,
    agentId: "agent-1",
    state: "pending",
  });

  await requests.complete({ agentId: "agent-1", messageId: "msg-1", fingerprint: fp });
  expect(await requests.getState("agent-1", "msg-1", fp)).toBe("completed");
  // markPending must never downgrade a completed receipt back to pending.
  await requests.markPending("agent-1", "msg-1", fp);
  expect(await requests.getState("agent-1", "msg-1", fp)).toBe("completed");

  const completedJson = JSON.parse(
    await readFile(path.join(directory, `${receiptKey}.json`), "utf8"),
  );
  expect(completedJson).toEqual({
    fingerprint: fp,
    agentId: "agent-1",
    state: "completed",
  });

  // A freshly constructed instance (simulating rollback/restart) suppresses duplicate send.
  let sends = 0;
  await new MessageReceipts(directory).send({
    agentId: "agent-1",
    messageId: "msg-1",
    request: { a: 1, b: 2 },
    send: async (beforeDispatch) => {
      await beforeDispatch();
      sends++;
    },
  });
  expect(sends).toBe(0);
});
