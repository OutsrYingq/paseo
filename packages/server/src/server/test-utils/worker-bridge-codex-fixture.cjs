#!/usr/bin/env node
// Deterministic Codex app-server endpoint for the local AP v1 Worker Bridge test.
const fs = require("node:fs");
const { randomUUID } = require("node:crypto");
const { createInterface } = require("node:readline");

const uid = fs.readFileSync("/fixture/pod-uid", "utf8");
const threadFile = (id) => `/workspace/${id}.json`;
const readThread = (id) => JSON.parse(fs.readFileSync(threadFile(id), "utf8"));
const saveThread = (thread) => fs.writeFileSync(threadFile(thread.id), JSON.stringify(thread));
const send = (value) => process.stdout.write(`${JSON.stringify(value)}\n`);
const notify = (method, params) => send({ method, params });
const heldTurns = new Map();

fs.appendFileSync("/workspace/starts", `${uid}\n`);

function startTurn({ threadId, input }) {
  const text = input.filter((block) => block.type === "text").map((block) => block.text).join("\n");
  if (readThread(threadId).archived) throw new Error("Fixture thread is archived");
  const turn = { id: randomUUID(), status: "completed", error: null, items: [] };
  fs.appendFileSync("/workspace/requests", `${uid} ${text}\n`);
  const images = input.filter((block) => block.type === "image");
  if (text === "hold-for-stop") process.title = `paseo-stop-${uid}`;
  if (images.length) fs.appendFileSync("/workspace/image-turns", `${text} ${images.length}\n`);
  notify("turn/started", { threadId, turn });
  const finish = () => {
    const thread = readThread(threadId);
    const reply = text === "recall" ? thread.turns[0].items[0].text : text;
    const item = { type: "agentMessage", id: randomUUID(), text: `${uid}: ${reply}` };
    turn.items.push(item);
    thread.turns.push(turn);
    saveThread(thread);
    notify("item/completed", { threadId, turnId: turn.id, item });
    notify("turn/completed", { threadId, turn });
  };
  if (
    text === "hold" ||
    text === "hold-for-direct" ||
    text === "hold-for-stop" ||
    text === "image-a"
  ) {
    const gate = setInterval(() => {
      if (!fs.existsSync("/workspace/release")) return;
      clearInterval(gate);
      heldTurns.delete(turn.id);
      finish();
    }, 25);
    if (text === "hold-for-direct" || text === "hold-for-stop") {
      heldTurns.set(turn.id, () => {
        clearInterval(gate);
        heldTurns.delete(turn.id);
        turn.status = "interrupted";
        notify("turn/completed", { threadId, turn });
      });
    }
  } else {
    finish();
  }
  return { turn };
}

const handlers = {
  initialize: () => ({ userAgent: "codex/0.150.0" }),
  "model/list": () => ({
    data: [
      {
        id: uid,
        isDefault: true,
        defaultReasoningEffort: "medium",
        inputModalities: ["text", "image"],
      },
      { id: "text-only", defaultReasoningEffort: "medium", inputModalities: ["text"] },
    ],
  }),
  "collaborationMode/list": () => ({ data: [] }),
  "skills/list": () => ({ data: [] }),
  "thread/loaded/list": () => ({ data: [] }),
  "thread/backgroundTerminals/list": () => ({ data: [], nextCursor: null }),
  "thread/start": () => {
    const thread = { id: randomUUID(), turns: [] };
    saveThread(thread);
    return { thread };
  },
  "thread/read": ({ threadId, includeTurns }) => ({
    thread: includeTurns ? readThread(threadId) : { id: readThread(threadId).id },
  }),
  "thread/archive": ({ threadId }) => {
    const thread = readThread(threadId);
    saveThread({ ...thread, archived: true });
    return {};
  },
  "thread/unarchive": ({ threadId }) => {
    const thread = { ...readThread(threadId), archived: false };
    saveThread(thread);
    return { thread };
  },
  "thread/resume": ({ threadId }) => {
    fs.appendFileSync("/workspace/resumes", `${uid} ${threadId}\n`);
    return { thread: readThread(threadId) };
  },
  "turn/start": startTurn,
  "turn/interrupt": ({ turnId }) => {
    fs.appendFileSync("/workspace/interrupts", `${uid}\n`);
    const interrupt = heldTurns.get(turnId);
    if (!interrupt) throw new Error("Fixture hold must finish through the release file");
    interrupt();
    return {};
  },
};

createInterface({ input: process.stdin }).on("line", (line) => {
  const { id, method, params } = JSON.parse(line);
  if (id === undefined) return;
  try {
    send({ id, result: handlers[method](params) });
  } catch (error) {
    send({ id, error: { code: -32000, message: `${method}: ${String(error)}` } });
  }
});
