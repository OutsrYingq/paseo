import { EventEmitter } from "node:events";
import { Readable, Writable } from "node:stream";
import { WebSocket, type RawData } from "ws";
import type { WorkerBridgeTarget } from "./logical-host-config.js";
import { workerAdmission, type WorkerAuthority } from "./paseo-admission.js";
import { workerBridgeAgent } from "./worker-bridge-tls.js";

const SUBPROTOCOL = "ap-worker-bridge.v2";
const WINDOW = 32 * 1024;
const CONTROL_LIMIT = 256;
const OPEN_TIMEOUT_MS = 10_000;
const TERMINATE_TIMEOUT_MS = 8_000;
const STDIN_QUEUE_LIMIT = 128 * 1024 * 1024 + WINDOW;

export type WorkerBridgeStartErrorCode =
  | "invalid_start"
  | "target_mismatch"
  | "invalid_launch"
  | "writer_busy"
  | "invalid_workspace"
  | "spawn_failed";

export class WorkerBridgeStartError extends Error {
  constructor(
    readonly code: WorkerBridgeStartErrorCode,
    message: string,
  ) {
    super(message);
    this.name = "WorkerBridgeStartError";
  }
}

export type WorkerLaunch = { cwd: string; writerKey: string } & (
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
        noSkills?: boolean;
        noTitle?: boolean;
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

function parseStartErrorCode(
  error: unknown,
  preparing: boolean,
): WorkerBridgeStartErrorCode | undefined {
  switch (error) {
    case "invalid_start":
    case "target_mismatch":
    case "invalid_launch":
      return error;
    case "writer_busy":
      return preparing ? error : undefined;
    case "invalid_workspace":
    case "spawn_failed":
      return preparing ? undefined : error;
    default:
      return undefined;
  }
}

function encodeStart(
  target: WorkerBridgeTarget,
  { writerKey: _, ...launch }: WorkerLaunch,
): string {
  const start = JSON.stringify({ type: "START", podUid: target.podUid, ...launch });
  if (Buffer.byteLength(start) > WINDOW) {
    throw new Error("Worker bridge launch exceeds the 32 KiB START limit");
  }
  return start;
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
      else if (!this.terminating && this.state !== "terminal") this.eofRequested = true;
      complete();
    },
  });
  private socket?: WebSocket;
  private state: "preparing" | "starting" | "streaming" | "terminal" = "preparing";
  private startSent = false;
  private pendingStart?: string;
  private terminationFailure?: Error;
  private stdoutEnded = false;
  private stderrEnded = false;
  private eofRequested = false;
  private terminating = false;
  private terminatedByRequest = false;
  private startErrorCode?: WorkerBridgeStartErrorCode;
  private resolveClosed!: () => void;
  readonly closed = new Promise<void>((resolve) => {
    this.resolveClosed = resolve;
  });
  private credit = 0;
  private write?: PendingWrite;
  private readonly opening: NodeJS.Timeout;
  private termination?: NodeJS.Timeout;
  private readonly launchKind: WorkerLaunch["launch"];
  private detachOpeningAuthority?: () => void;

  constructor(target: WorkerBridgeTarget, launch: WorkerLaunch, authority?: WorkerAuthority) {
    super();
    this.launchKind = launch.launch;
    this.pendingStart = encodeStart(target, launch);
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
    if (authority) {
      const cancel = () => void this.terminate().catch(() => undefined);
      authority.signal.addEventListener("abort", cancel, { once: true });
      this.detachOpeningAuthority = () => authority.signal.removeEventListener("abort", cancel);
    }
    void this.dial(target, launch.launch, launch.writerKey, authority);
  }

  get intentionallyTerminated(): boolean {
    return this.terminatedByRequest;
  }

  get bridgeStartErrorCode(): WorkerBridgeStartErrorCode | undefined {
    return this.startErrorCode;
  }

  // The native producer supplies whole JSON lines; credit slices the writes, not the JSON.
  writeNative(text: string): void {
    workerAdmission.getStore()?.assertAllowed();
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

  abandon(): void {
    this.fail(new Error("Worker Pod was replaced before FINISHED; process outcome may be unknown"));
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

  private async dial(
    target: WorkerBridgeTarget,
    launch: WorkerLaunch["launch"],
    writerKey: string,
    authority?: WorkerAuthority,
  ): Promise<void> {
    try {
      const agent = await workerBridgeAgent(target, authority?.signal);
      if (this.state === "terminal") return;
      authority?.assertAllowed();
      const socket = new WebSocket(target.url, SUBPROTOCOL, {
        agent,
        perMessageDeflate: false,
        handshakeTimeout: OPEN_TIMEOUT_MS,
        maxPayload: WINDOW + 1,
      });
      this.socket = socket;
      socket.once("open", () => {
        if (socket.protocol !== SUBPROTOCOL) {
          this.fail(new Error("Worker bridge did not negotiate v2"));
          return;
        }
        try {
          authority?.assertAllowed();
        } catch {
          this.fail(new Error("Worker launch no longer authorized"));
          return;
        }
        this.send(
          JSON.stringify({
            type: "PREPARE_START",
            podUid: target.podUid,
            launch,
            writerKey,
          }),
        );
      });
      socket.on("message", (data, binary) => this.receive(data, binary, authority));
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

  private receive(raw: RawData, binary: boolean, authority: WorkerAuthority | undefined): void {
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
    if (this.state !== "streaming") return this.receiveStart(control, authority);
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

  private receiveStart(
    control: Record<string, unknown>,
    authority: WorkerAuthority | undefined,
  ): void {
    const startCode =
      control.type === "START_FAILED"
        ? parseStartErrorCode(control.error, this.state === "preparing")
        : undefined;
    if (startCode) {
      this.startErrorCode = startCode;
      const guidance =
        startCode === "invalid_launch" && this.launchKind === "omp-rpc-ui"
          ? ". Check the Worker OMP startup parameters and projected background-work extension"
          : "";
      const error = new WorkerBridgeStartError(
        startCode,
        `Worker bridge START failed: ${startCode}${guidance}`,
      );
      return this.finish(undefined, error, true);
    }
    if (this.state === "preparing") {
      if (control.type !== "START_PREPARED") return this.invalid();
      try {
        authority?.assertAllowed();
      } catch {
        return this.fail(new Error("Worker launch no longer authorized"));
      }
      this.state = "starting";
      this.startSent = true;
      const start = this.pendingStart!;
      this.pendingStart = undefined;
      this.send(start);
      return;
    }
    if (control.type !== "STARTED" || control.bytes !== WINDOW) return this.invalid();
    this.detachOpeningAuthority?.();
    this.detachOpeningAuthority = undefined;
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
      this.terminatedByRequest = control.reason === "terminated";
      this.finish([control.exitCode, null]);
    } else if (
      typeof control.signal === "number" &&
      Number.isSafeInteger(control.signal) &&
      control.signal > 0 &&
      control.exitCode === undefined
    ) {
      this.terminatedByRequest = control.reason === "terminated";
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
    this.fail(new Error("Invalid Worker bridge v2 message or stream order"));
  }

  private fail(error: Error): void {
    if (this.state !== "terminal") this.finish(undefined, error);
  }

  private finish(exit?: ProcessExit, error?: Error, startRejected = false): void {
    this.state = "terminal";
    this.pendingStart = undefined;
    this.detachOpeningAuthority?.();
    this.detachOpeningAuthority = undefined;
    if (this.startSent && !exit && !startRejected) this.terminationFailure = error;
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
