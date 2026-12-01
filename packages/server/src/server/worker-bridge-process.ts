import { EventEmitter } from "node:events";
import { readFile } from "node:fs/promises";
import { Agent } from "node:https";
import { isIP } from "node:net";
import { Readable, Writable } from "node:stream";
import { checkServerIdentity } from "node:tls";
import { WebSocket, type RawData } from "ws";
import type { WorkerBridgeTarget } from "./logical-host-config.js";

const SUBPROTOCOL = "ap-worker-bridge.v1";
const WINDOW = 32 * 1024;
const CONTROL_LIMIT = 256;
const OPEN_TIMEOUT_MS = 10_000;
const TERMINATE_TIMEOUT_MS = 8_000;
const STDIN_QUEUE_LIMIT = 128 * 1024 * 1024 + WINDOW;
const SERVER_AUTH = "1.3.6.1.5.5.7.3.1";
const START_ERRORS = new Set([
  "invalid_start",
  "target_mismatch",
  "invalid_workspace",
  "invalid_launch",
  "spawn_failed",
]);

export type WorkerLaunch = { cwd: string } & (
  | { launch: "codex-app-server"; codex?: { goals: boolean } }
  | {
      launch: "omp-rpc-ui";
      omp: {
        mode?: "full" | "write" | "ask";
        model?: string;
        thinking?: string;
        smol?: string;
        slow?: string;
        plan?: string;
        sessionFile?: string;
        noSession?: boolean;
        appendSystemPrompt?: string;
      };
    }
);

type ProcessExit = [code: number | null, signal: number | null];
interface PendingWrite {
  data: Buffer;
  offset: number;
  complete(error?: Error): void;
}

export class WorkerBridgeProcess extends EventEmitter<{
  error: [error: Error];
  exit: ProcessExit;
  close: ProcessExit;
}> {
  readonly stdout = new Readable({ highWaterMark: WINDOW, read() {} });
  readonly stderr = new Readable({ highWaterMark: WINDOW, read() {} });
  readonly stdin = new Writable({
    highWaterMark: WINDOW,
    write: (data: Buffer, _encoding, complete) => {
      this.write = { data, offset: 0, complete };
      this.pump();
    },
    final: (complete) => {
      if (!this.terminating && this.state === "streaming") this.sendControl("STDIN_EOF");
      else if (!this.terminating && this.state === "starting") this.eofRequested = true;
      complete();
    },
  });
  private socket?: WebSocket;
  private state: "starting" | "streaming" | "terminal" = "starting";
  private startSent = false;
  private terminationFailure?: Error;
  private stdoutEnded = false;
  private stderrEnded = false;
  private eofRequested = false;
  private terminating = false;
  private resolveClosed!: () => void;
  readonly closed = new Promise<void>((resolve) => {
    this.resolveClosed = resolve;
  });
  private credit = 0;
  private write?: PendingWrite;
  private readonly opening: NodeJS.Timeout;
  private termination?: NodeJS.Timeout;
  private readonly launchKind: WorkerLaunch["launch"];

  constructor(target: WorkerBridgeTarget, launch: WorkerLaunch) {
    super();
    this.launchKind = launch.launch;
    const start = JSON.stringify({ type: "START", podUid: target.podUid, ...launch });
    if (Buffer.byteLength(start) > WINDOW) {
      throw new Error("Worker bridge launch exceeds the 32 KiB START limit");
    }
    this.stdin.on("error", () => {
      this.fail(new Error("Worker bridge native input failed; process outcome may be unknown"));
    });
    this.opening = setTimeout(
      () =>
        this.fail(
          new Error(
            this.startSent
              ? "Worker bridge timed out after START; process outcome may be unknown"
              : "Worker bridge opening timed out",
          ),
        ),
      OPEN_TIMEOUT_MS,
    );
    void this.dial(target, start);
  }

  // The native producer supplies whole JSON lines; credit slices the writes, not the JSON.
  writeNative(text: string): void {
    if (!this.stdin.writable || this.terminating || this.state === "terminal") {
      throw new Error("Worker bridge native input is closed");
    }
    if (this.stdin.writableLength + Buffer.byteLength(text) > STDIN_QUEUE_LIMIT) {
      const error = new Error("Worker bridge native input queue exceeded its limit");
      this.fail(error);
      throw error;
    }
    this.stdin.write(text);
  }

  async terminate(): Promise<void> {
    if (this.state !== "terminal" && !this.terminating) {
      this.terminating = true;
      if (!this.startSent) {
        this.finish(undefined, new Error("Worker bridge launch cancelled"));
      } else if (this.state === "streaming") {
        this.sendTerminate();
      }
      // Once START is sent, TERMINATE is valid only after STARTED.
    }
    await this.closed;
    if (this.terminationFailure) throw this.terminationFailure;
  }

  private sendTerminate(): void {
    this.termination = setTimeout(
      () =>
        this.fail(
          new Error(
            "Worker bridge termination timed out before FINISHED; process outcome may be unknown",
          ),
        ),
      TERMINATE_TIMEOUT_MS,
    );
    this.sendControl("TERMINATE");
  }

  private async dial(target: WorkerBridgeTarget, start: string): Promise<void> {
    try {
      const [ca, cert, key] = await Promise.all([
        readFile(target.workerCaFile),
        readFile(target.clientCertFile),
        readFile(target.clientKeyFile),
      ]);
      if (this.state === "terminal") return;
      const expectedUri = `URI:spiffe://agent-platform/worker-bridge/worker/${target.podUid}`;
      const agent = new Agent({
        maxCachedSessions: 0,
        ca,
        cert,
        key,
        ...(isIP(target.tlsServerName) ? {} : { servername: target.tlsServerName }),
        rejectUnauthorized: true,
        minVersion: "TLSv1.3",
        maxVersion: "TLSv1.3",
        checkServerIdentity: (_hostname, peer) => {
          // AP requires a SAN. Node's verifier would otherwise fall back to the common name.
          if (checkServerIdentity(target.tlsServerName, { ...peer, subject: {} })) {
            return new Error("Worker bridge TLS hostname verification failed");
          }
          // Node escapes commas in SAN values when rendering subjectaltname.
          const uris = peer.subjectaltname?.split(", ").filter((name) => name.startsWith("URI:"));
          if (
            peer.ca ||
            uris?.length !== 1 ||
            uris[0] !== expectedUri ||
            !peer.ext_key_usage?.includes(SERVER_AUTH)
          ) {
            return new Error("Worker bridge TLS identity verification failed");
          }
          return undefined;
        },
      });
      const socket = new WebSocket(target.url, SUBPROTOCOL, {
        agent,
        perMessageDeflate: false,
        handshakeTimeout: OPEN_TIMEOUT_MS,
        maxPayload: WINDOW + 1,
      });
      this.socket = socket;
      socket.on("open", () => {
        if (socket.protocol !== SUBPROTOCOL) {
          this.fail(new Error("Worker bridge did not negotiate v1"));
          return;
        }
        this.startSent = true;
        this.send(start);
      });
      socket.on("message", (data, binary) => this.receive(data, binary));
      socket.on("close", () =>
        this.fail(
          new Error("Worker bridge disconnected before FINISHED; process outcome may be unknown"),
        ),
      );
      socket.on("error", () =>
        this.fail(
          new Error(
            !this.startSent
              ? "Worker bridge TLS or WebSocket opening failed"
              : "Worker bridge link failed; process outcome may be unknown",
          ),
        ),
      );
    } catch {
      this.fail(new Error("Worker bridge credential load or connection setup failed"));
    }
  }

  private receive(raw: RawData, binary: boolean): void {
    if (this.state === "terminal") return;
    // ws uses nodebuffer by default and reassembles all WebSocket fragments first.
    const data = raw as Buffer;
    if (binary) return this.receiveOutput(data);
    if (data.length > CONTROL_LIMIT) return this.invalid();
    let control: Record<string, unknown>;
    try {
      control = JSON.parse(data.toString("utf8"));
    } catch {
      return this.invalid();
    }
    if (!control || typeof control !== "object" || Array.isArray(control)) return this.invalid();
    if (this.state === "starting") return this.receiveStart(control);
    this.receiveStreamingControl(control);
  }

  private receiveOutput(data: Buffer): void {
    if (this.state !== "streaming" || data.length < 2 || data.length > WINDOW + 1) {
      return this.invalid();
    }
    let stream: Readable | undefined;
    if (data[0] === 2 && !this.stdoutEnded) stream = this.stdout;
    else if (data[0] === 3 && !this.stderrEnded) stream = this.stderr;
    if (!stream || stream.readableLength + data.length - 1 > 2 * WINDOW) {
      return this.invalid();
    }
    stream.push(data.subarray(1));
  }

  private receiveStart(control: Record<string, unknown>): void {
    if (
      control.type === "START_FAILED" &&
      typeof control.error === "string" &&
      START_ERRORS.has(control.error)
    ) {
      const guidance =
        control.error === "invalid_launch" && this.launchKind === "omp-rpc-ui"
          ? ". Check the Worker OMP startup parameters and projected background-work extension"
          : "";
      return this.fail(new Error(`Worker bridge START failed: ${control.error}${guidance}`));
    }
    if (control.type !== "STARTED" || control.bytes !== WINDOW) return this.invalid();
    clearTimeout(this.opening);
    this.state = "streaming";
    if (this.terminating) return this.sendTerminate();
    this.pump();
    if (this.eofRequested) this.sendControl("STDIN_EOF");
  }

  private receiveStreamingControl(control: Record<string, unknown>): void {
    switch (control.type) {
      case "STDIN_CREDIT": {
        if (this.credit === 0 || control.bytes !== this.credit || !this.write)
          return this.invalid();
        const write = this.write;
        write.offset += this.credit;
        this.credit = 0;
        if (write.offset === write.data.length) {
          this.write = undefined;
          write.complete();
        }
        this.pump();
        break;
      }
      case "STDOUT_EOF":
        if (this.stdoutEnded) return this.invalid();
        this.stdoutEnded = true;
        this.stdout.push(null);
        break;
      case "STDERR_EOF":
        if (this.stderrEnded) return this.invalid();
        this.stderrEnded = true;
        this.stderr.push(null);
        break;
      case "FINISHED":
        return this.receiveFinished(control);
      default:
        this.invalid();
    }
  }

  private receiveFinished(control: Record<string, unknown>): void {
    if (
      !this.stdoutEnded ||
      !this.stderrEnded ||
      (control.reason !== "exit" && (control.reason !== "terminated" || !this.terminating))
    ) {
      return this.invalid();
    }
    if (
      typeof control.exitCode === "number" &&
      Number.isSafeInteger(control.exitCode) &&
      control.exitCode >= 0 &&
      control.signal === undefined
    ) {
      this.finish([control.exitCode, null]);
    } else if (
      typeof control.signal === "number" &&
      Number.isSafeInteger(control.signal) &&
      control.signal > 0 &&
      control.exitCode === undefined
    ) {
      this.finish([null, control.signal]);
    } else this.invalid();
  }

  private pump(): void {
    const write = this.write;
    if (this.state !== "streaming" || this.terminating || this.credit || !write) return;
    const bytes = Math.min(WINDOW, write.data.length - write.offset);
    if (!bytes) {
      this.write = undefined;
      write.complete();
      return;
    }
    this.credit = bytes;
    const frame = Buffer.allocUnsafe(bytes + 1);
    frame[0] = 1;
    write.data.copy(frame, 1, write.offset, write.offset + bytes);
    this.send(frame);
  }

  private sendControl(type: "TERMINATE" | "STDIN_EOF"): void {
    this.send(JSON.stringify({ type }));
  }

  private send(data: string | Buffer): void {
    const socket = this.socket!;
    socket.send(data, (error) => {
      if (error) this.fail(new Error("Worker bridge write failed; process outcome may be unknown"));
    });
  }

  private invalid(): void {
    this.fail(new Error("Invalid Worker bridge v1 message or stream order"));
  }

  private fail(error: Error): void {
    if (this.state !== "terminal") this.finish(undefined, error);
  }

  private finish(exit?: ProcessExit, error?: Error): void {
    this.state = "terminal";
    if (this.startSent && !exit) this.terminationFailure = error;
    clearTimeout(this.opening);
    clearTimeout(this.termination);
    if (!this.stdoutEnded) this.stdout.push(null);
    if (!this.stderrEnded) this.stderr.push(null);
    if (exit) {
      this.emit("exit", ...exit);
      this.emit("close", ...exit);
    } else if (error && this.listenerCount("error")) this.emit("error", error);
    const write = this.write;
    this.write = undefined;
    write?.complete(error ?? new Error("Worker bridge native input closed"));
    this.stdin.destroy();
    this.socket?.terminate();
    this.resolveClosed();
  }
}
