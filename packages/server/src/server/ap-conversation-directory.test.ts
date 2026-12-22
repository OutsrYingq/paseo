import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import pino from "pino";
import { expect, test, vi } from "vitest";
import { buildStoredAgentPayload } from "./agent/agent-projections.js";
import { AgentDirectory } from "./agent/directory.js";
import { ApConversationDirectory } from "./ap-conversation-directory.js";
import { AP_CONVERSATION_PROVIDER, ApConversations } from "./ap-conversations.js";
import { LogicalHost } from "./logical-hosts.js";

vi.mock("node:timers/promises", async (importOriginal) => ({
  ...(await importOriginal<typeof import("node:timers/promises")>()),
  setTimeout(ms: number, _value: undefined, { signal }: { signal?: AbortSignal } = {}) {
    const { promise, resolve, reject } = Promise.withResolvers<void>();
    const abort = () => {
      clearTimeout(timer);
      reject(signal?.reason);
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", abort);
      resolve();
    }, ms);
    if (signal?.aborted) abort();
    else signal?.addEventListener("abort", abort, { once: true });
    return promise;
  },
}));

test("AP conversations are normal agents inside their background workspace", async () => {
  const home = await mkdtemp(join(tmpdir(), "paseo-ap-directory-"));
  const logger = pino({ level: "silent" });
  const host = new LogicalHost(
    { scope: "worker", serverId: "srv_worker", hostname: "worker" },
    home,
    logger,
  );
  const directory = new ApConversationDirectory(
    new ApConversations(() => {
      throw new Error("Registration should not contact AP");
    }),
    host,
    logger,
  );
  const agents = new AgentDirectory({
    storage: host.agents,
    workspaces: host.workspaces,
    manager: { listAgents: () => [] },
    projectLive: () => {
      throw new Error("No live agent in the directory");
    },
    projectStored: (record) =>
      buildStoredAgentPayload(record, [AP_CONVERSATION_PROVIDER], (_provider, own) => own ?? {}),
    isProviderVisible: (provider) => provider === AP_CONVERSATION_PROVIDER,
    isStoredProviderAvailable: (record) => record.provider === AP_CONVERSATION_PROVIDER,
  });
  try {
    const original = { conversationId: "conversation-a", definitionId: "summarize" };
    const first = await directory.register(original);
    // Simulate a record persisted by the candidate that marked both levels as background.
    await host.agents.upsert({ ...first, background: true });
    const migrated = await directory.register(original);
    const second = await directory.register({ ...original, conversationId: "conversation-b" });
    expect(migrated.id).toBe(first.id);
    expect(migrated.persistence?.sessionId).toBe(original.conversationId);
    expect((await host.workspaces.get(first.workspaceId!))?.background).toBe(true);
    expect(await agents.list()).toEqual([]);
    const tabs = await agents.list({
      workspaceIds: [first.workspaceId!],
      includeBackground: "workspaces",
    });
    expect(tabs.map(({ id }) => id).sort()).toEqual([first.id, second.id].sort());
    expect(tabs.some(({ background }) => background)).toBe(false);
    expect((await host.agents.get(first.id))?.background).toBeUndefined();
  } finally {
    await host.close();
    await rm(home, { recursive: true, force: true });
  }
});

test.each([
  [404, undefined, "AP command unavailable"],
  [405, undefined, "AP command unavailable"],
  [503, { code: "worker_run_commands_unavailable" }, "AP command unavailable"],
  [400, { code: "run_command_not_selected" }, "not selected"],
  [404, { code: "not_found" }, "AP conversation or Run not found"],
  [409, { code: "conflict" }, "conflicts with its current state"],
] as const)(
  "AP command turns fail closed when the transport rejects them (%i)",
  async (status, output, error) => {
    const writes: string[] = [];
    const api = new ApConversations(async (suffix) => {
      writes.push(suffix);
      return suffix === "" || suffix === "/c/runs"
        ? { status: 202, output: { conversationId: "c", runId: "r" } }
        : { status, output };
    });
    const signal = new AbortController().signal;
    const draft = {
      definitionId: "d",
      workspaceId: "w",
      input: "/mcp:mcp-111111111111111111111111:lookup {}",
      messageId: "m",
    };
    for (const input of [
      "/mcp",
      "/mcp lookup",
      "/mcp\ufeff{}",
      "/mcp:",
      "/compact ",
      "/mcp:source:lookup",
      draft.input.replace("{}", "{bad}"),
      "/tool",
      "/tool:",
      "/tool:lookup ",
      "/tool:Lookup now",
      "/tool:lookup-other now",
      `/tool:${"a".repeat(65)} now`,
      "/skill:.",
      "/skill:..",
      "/skill:.hidden",
      "/skill:_lead",
      "/skill:-lead",
      "/skill:Upper",
      `/skill:${"a".repeat(64)} check`,
    ]) {
      await expect(api.start({ ...draft, input }, signal)).rejects.toThrow("Invalid AP command");
      await expect(api.startRun("c", { ...draft, input }, signal)).rejects.toThrow(
        "Invalid AP command",
      );
    }
    expect(writes).toEqual([]);
    for (const input of [draft.input, `/tool:${"a".repeat(64)} now`]) {
      const command = { ...draft, input };
      await expect(api.start(command, signal)).rejects.toThrow(error);
      await expect(api.startRun("c", command, signal)).rejects.toThrow(error);
    }
    expect(writes).toEqual([
      "/command-turns",
      "/c/command-turns",
      "/command-turns",
      "/c/command-turns",
    ]);
    const ordinaryInputs = [
      "Discuss /tool:lookup now",
      "/tool:save_result summary",
      "/tool:save_report legacy",
      "/skill:01-audit check this",
      "/skill:code_review check this",
      "/skill:api.v2 check this",
      "/skill:release-notes check this",
    ];
    for (const input of ordinaryInputs) {
      const ordinary = { ...draft, input };
      await api.start(ordinary, signal);
      await api.startRun("c", ordinary, signal);
    }
    expect(writes.slice(4)).toEqual(ordinaryInputs.flatMap(() => ["", "/c/runs"]));
  },
);

test.each(["double 2", "read README.md"])(
  "AP routes first and continuation tool turns for %s",
  async (command) => {
    const writes: Array<[string, object | undefined]> = [];
    const admission = { conversationId: "c", runId: "r" };
    const api = new ApConversations(async (suffix, _signal, payload) => {
      writes.push([suffix, payload]);
      return { status: 202, output: admission };
    });
    const signal = new AbortController().signal;
    const message = { input: `/tool:${command}`, messageId: "m" };
    const draft = { ...message, definitionId: "d", workspaceId: "w" };
    await expect(api.start(draft, signal)).resolves.toEqual(admission);
    await expect(api.startRun("c", message, signal)).resolves.toEqual(admission);
    expect(writes).toEqual([
      ["/command-turns", draft],
      ["/c/command-turns", message],
    ]);
  },
);

test("ApConversationDirectory.reconcile backs off exponentially on repeated 503 failures and resets on recovery", async () => {
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
  const home = await mkdtemp(join(tmpdir(), "paseo-ap-directory-backoff-"));
  const logger = pino({ level: "silent" });
  const host = new LogicalHost(
    { scope: "worker", serverId: "srv_worker", hostname: "worker" },
    home,
    logger,
  );
  let calls = 0;
  let fail = true;
  const directory = new ApConversationDirectory(
    new ApConversations(async (suffix) => {
      expect(suffix).toBe("");
      calls++;
      if (fail) return { status: 503, output: {} };
      return { status: 200, output: { conversations: [] } };
    }),
    host,
    logger,
  );
  try {
    directory.reconcile(1);
    await vi.advanceTimersByTimeAsync(0);
    expect(calls).toBe(1);

    for (const [expectedDelay, expectedCalls] of [
      [750, 2],
      [1_500, 3],
      [3_000, 4],
      [6_000, 5],
      [10_000, 6],
      [10_000, 7],
    ] as const) {
      await vi.advanceTimersByTimeAsync(expectedDelay - 1);
      expect(calls).toBe(expectedCalls - 1);
      if (expectedCalls === 7) fail = false;
      await vi.advanceTimersByTimeAsync(1);
      expect(calls).toBe(expectedCalls);
    }

    // Once reconciled, no further retries run until a new revision arrives.
    await vi.advanceTimersByTimeAsync(30_000);
    expect(calls).toBe(7);

    // Subsequent failure starts back at 750ms (backoff was reset on recovery).
    fail = true;
    directory.reconcile(2);
    await vi.advanceTimersByTimeAsync(0);
    expect(calls).toBe(8);
    fail = false;
    await vi.advanceTimersByTimeAsync(749);
    expect(calls).toBe(8);
    await vi.advanceTimersByTimeAsync(1);
    expect(calls).toBe(9);
  } finally {
    await host.close();
    vi.useRealTimers();
    await rm(home, { recursive: true, force: true });
  }
});
