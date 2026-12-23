import { createHash } from "node:crypto";
import { posix } from "node:path";
import { setImmediate } from "node:timers/promises";
import type { Logger } from "pino";
import {
  DiffOpcode,
  materializeDiffFile,
  type DiffBody,
  type DiffEntry,
  type DiffFrame,
  type DiffStreamHunk,
} from "@getpaseo/protocol/binary-frames/index";
import type { DiffError, ParsedDiffFile } from "@getpaseo/protocol/messages";
import { CHECKOUT_DIFF_MAX_STRUCTURED_BYTES } from "../../utils/checkout-git.js";
import type {
  CheckoutDiffCompareInput,
  CheckoutDiffSnapshotPayload,
  CheckoutDiffSubscription,
  CheckoutDiffSubscriptionRequest,
} from "../checkout-diff-manager.js";
import { toCheckoutError, type CheckoutErrorPayload } from "../checkout-git-utils.js";
import type { LogicalHost } from "../logical-hosts.js";
import { WorkerAuthority, workerAdmission } from "../paseo-admission.js";
import type { CheckoutDiffSubscriber } from "../session/checkout/checkout-session.js";
import {
  highlightDiffFromHunksWithBudget,
  parseDiff,
  type DiffHunk,
} from "../utils/diff-highlighter.js";
import {
  WorkerWorkspaceGitUnavailableError,
  WorkerWorkspaceReadError,
} from "../worker-workspace-reader.js";
import type { WorkerWorkspaceGit } from "../workspace-worker-git.js";
import { packBodies } from "./batches.js";
import { DiffReadError, validateCompare, type Compare } from "./git.js";
import type { DiffSubscription } from "./index.js";

const DEFAULT_REFRESH_DEBOUNCE_MS = 200;
const PER_FILE_MAX_BYTES = 256 * 1024;
const TOTAL_DIFF_MAX_BYTES = 768 * 1024;
const MAX_UNTRACKED_FILES = 512;
const PATCH_BATCH_FILES = 64;
const PATCH_BATCH_MAX_PATHS = 128;
// Leave comfortable headroom under worker-bridge's 8 KiB POST /v1/workspace/git request cap.
const PATCH_BATCH_MAX_PATH_BYTES = 5 * 1024;
const BINARY_PROBE_BYTES = 8 * 1024;
const textDecoder = new TextDecoder("utf-8");

interface WorkerDiffSpec {
  cwd: string;
  mode: "uncommitted" | "base" | "all";
  base?: string;
  ignoreWhitespace: boolean;
  highlight: boolean;
}
interface TrackedMetaEntry {
  path: string;
  oldPath: string | null;
  change: DiffEntry["change"];
  content: DiffEntry["content"];
  additions: number;
  deletions: number;
}
interface CommittedSnapshot {
  revision: number;
  resolved: { baseSha: string; headSha: string; mergeBaseSha: string };
  entries: DiffEntry[];
  bodies: DiffBody[];
  omitted: string[];
  diffTooLarge: boolean;
  error: DiffError | null;
  fingerprint: string;
}
interface WorkerDiffListener {
  deliver(snapshot: CommittedSnapshot): Promise<void>;
  active: boolean;
  delivery: Promise<void>;
}
interface WorkerDiffTarget {
  spec: WorkerDiffSpec;
  worktreeRoot: string | null;
  listeners: Set<WorkerDiffListener>;
  revision: number;
  committed: CommittedSnapshot | null;
  refresh: Promise<void> | null;
  dirty: boolean;
  closed: boolean;
  timer: ReturnType<typeof setTimeout> | null;
}

export type WorkerDiffGitAdapter = Pick<
  WorkerWorkspaceGit,
  "diffAvailable" | "diffMeta" | "diffPatch" | "readUntrackedFile"
>;

const within = (parent: string, child: string) =>
  child === parent || child.startsWith(`${parent}/`);

function normalizeWorkerCwd(raw: string): string {
  const cwd = posix.normalize(raw).replace(/\/$/, "");
  if (!within("/workspace", cwd) || raw.split("/").includes("..") || raw.includes("\0")) {
    throw new DiffReadError("INVALID_COMPARE", "Invalid Worker workspace path");
  }
  return cwd;
}

function mapCompare(compare: Compare): WorkerDiffSpec {
  validateCompare(compare);
  const cwd = normalizeWorkerCwd(compare.cwd);
  const mergeBase = compare.mergeBase === true;
  const ignoreWhitespace = compare.ignoreWhitespace === true;
  const highlight = compare.highlight !== false;
  if (compare.base.kind !== "rev") {
    throw new DiffReadError("INVALID_COMPARE", "Worker diffs require a revision base");
  }
  if (compare.head.kind === "worktree") {
    if (!mergeBase) {
      if (compare.base.rev !== "HEAD") {
        throw new DiffReadError(
          "INVALID_COMPARE",
          "Worker working-tree diffs without merge-base require HEAD as base",
        );
      }
      return { cwd, mode: "uncommitted", ignoreWhitespace, highlight };
    }
    return { cwd, mode: "all", base: compare.base.rev, ignoreWhitespace, highlight };
  }
  if (compare.head.kind === "rev" && mergeBase && compare.head.rev === "HEAD") {
    return { cwd, mode: "base", base: compare.base.rev, ignoreWhitespace, highlight };
  }
  throw new DiffReadError("INVALID_COMPARE", "Unsupported Worker diff comparison");
}

function parseTrackedMeta(raw: string, numstat: string): TrackedMetaEntry[] {
  if (!raw) return [];
  const stats = new Map<string, { additions: number; deletions: number; binary: boolean }>();
  const statFields = numstat.split("\0");
  for (let i = 0; i < statFields.length - 1; i++) {
    const line = statFields[i];
    const t1 = line.indexOf("\t");
    const t2 = line.indexOf("\t", t1 + 1);
    if (t1 < 0 || t2 < 0) continue;
    const add = line.slice(0, t1);
    const del = line.slice(t1 + 1, t2);
    let path = line.slice(t2 + 1);
    if (!path) {
      i++;
      path = statFields[++i] ?? "";
    }
    if (!path) continue;
    const prev = stats.get(path);
    stats.set(path, {
      additions: (prev?.additions ?? 0) + (Number(add) || 0),
      deletions: (prev?.deletions ?? 0) + (Number(del) || 0),
      binary: add === "-" || prev?.binary === true,
    });
  }

  const fields = raw.split("\0");
  const byPath = new Map<string, TrackedMetaEntry>();
  for (let i = 0; i < fields.length - 1; i++) {
    const code = fields[i].split(" ")[4]?.[0];
    if (!code) continue;
    let path = fields[++i] ?? "";
    let oldPath: string | null = null;
    if (code === "R" || code === "C") {
      oldPath = path;
      path = fields[++i] ?? "";
    }
    const counts = path ? stats.get(path) : undefined;
    if (!counts) continue;
    const change: DiffEntry["change"] =
      code === "A"
        ? "added"
        : code === "D"
          ? "deleted"
          : code === "R" || code === "C"
            ? "renamed"
            : "modified";
    const existing = byPath.get(path);
    if (existing) {
      existing.change = "modified";
      existing.content = counts.binary ? "binary" : "text";
      existing.additions = counts.additions;
      existing.deletions = counts.deletions;
    } else {
      byPath.set(path, {
        path,
        oldPath,
        change,
        content: counts.binary ? "binary" : "text",
        additions: counts.additions,
        deletions: counts.deletions,
      });
    }
  }
  return [...byPath.values()];
}

async function formatHunksToBody(
  entry: Pick<DiffEntry, "path" | "change" | "additions" | "deletions">,
  rawHunks: DiffHunk[],
  highlight: boolean,
  signal: AbortSignal,
): Promise<DiffBody> {
  if (rawHunks.length === 0) return { path: entry.path, hunks: [] };
  const parsed = {
    path: entry.path,
    isNew: entry.change === "added",
    isDeleted: entry.change === "deleted",
    additions: entry.additions,
    deletions: entry.deletions,
    hunks: rawHunks,
  };
  const highlighted = highlight ? await highlightDiffFromHunksWithBudget(parsed, signal) : parsed;
  const hunks: DiffStreamHunk[] = highlighted.hunks.map((hunk) => ({
    oldStart: hunk.oldStart,
    oldCount: hunk.oldCount,
    newStart: hunk.newStart,
    newCount: hunk.newCount,
    lines: hunk.lines.map((line) => {
      if (!line.tokens) return { type: line.type, content: line.content };
      const runs = line.tokens
        .filter((token) => token.text.length > 0)
        .map((token) => ({ style: token.style, length: token.text.length }));
      const covered = runs.reduce((sum, run) => sum + run.length, 0);
      return covered === line.content.length
        ? { type: line.type, content: line.content, runs }
        : { type: line.type, content: line.content };
    }),
  }));
  return { path: entry.path, hunks };
}

function toDiffError(error: unknown): DiffError {
  if (error instanceof DiffReadError) return { code: error.code, message: error.message };
  if (error instanceof WorkerWorkspaceReadError && error.gitErrorCode === "branch_not_found") {
    return { code: "REF_NOT_FOUND", message: error.message };
  }
  return { code: "UNKNOWN", message: error instanceof Error ? error.message : String(error) };
}

function toLegacyCheckoutError(error: unknown): CheckoutErrorPayload {
  if (error instanceof WorkerWorkspaceGitUnavailableError) {
    return { code: "NOT_ALLOWED", message: error.message };
  }
  if (error instanceof DiffReadError && error.code === "NOT_GIT_REPO") {
    return { code: "NOT_GIT_REPO", message: error.message };
  }
  return toCheckoutError(error);
}

function snapshotToLegacyPayload(
  cwd: string,
  snapshot: CommittedSnapshot,
): CheckoutDiffSnapshotPayload {
  if (snapshot.error) {
    return {
      cwd,
      files: [],
      error:
        snapshot.error.code === "NOT_GIT_REPO"
          ? { code: "NOT_GIT_REPO", message: snapshot.error.message }
          : toCheckoutError(new Error(snapshot.error.message)),
      diffTooLarge: snapshot.diffTooLarge,
    };
  }
  const omitted = new Set(snapshot.omitted);
  const bodyByPath = new Map(snapshot.bodies.map((body) => [body.path, body]));
  const files: ParsedDiffFile[] = [];
  let bytes = 2;
  for (let i = 0; i < snapshot.entries.length; i++) {
    const entry = snapshot.entries[i];
    const file = materializeDiffFile(
      entry,
      bodyByPath.get(entry.path) ?? null,
      omitted.has(entry.path),
    );
    bytes += Buffer.byteLength(JSON.stringify(file)) + Number(i > 0);
    if (bytes > CHECKOUT_DIFF_MAX_STRUCTURED_BYTES) {
      return {
        cwd,
        files: [],
        diffTooLarge: true,
        error: toCheckoutError(new Error("Diff too large to display")),
      };
    }
    files.push(file);
  }
  return { cwd, files, error: null, ...(snapshot.diffTooLarge ? { diffTooLarge: true } : {}) };
}

const untrackedPlaceholder = (path: string, content: "text" | "binary"): DiffEntry => ({
  path,
  oldPath: null,
  change: "added",
  content,
  additions: 0,
  deletions: 0,
  body: false,
});

/**
 * Worker-side diff streaming and event-driven refresh engine over the thin
 * diff-meta / diff-patch / workspace-file bridge endpoints.
 * Emits full baseRevision=0 snapshots on changes and never touches Central disk.
 */
export class WorkerDiffSubscriptions {
  private readonly targets = new Map<string, WorkerDiffTarget>();
  private readonly activeRefreshes = new Set<Promise<void>>();
  private readonly readAuthority: WorkerAuthority;
  private readonly debounceMs: number;
  private readonly onHostAbort: () => void;

  constructor(
    private readonly host: LogicalHost,
    private readonly workspaceGit: WorkerDiffGitAdapter,
    private readonly logger?: Pick<Logger, "debug" | "warn">,
    options?: { debounceMs?: number },
  ) {
    this.readAuthority = new WorkerAuthority(host, ["daemon.read", "workspace.read"]);
    this.debounceMs = options?.debounceMs ?? DEFAULT_REFRESH_DEBOUNCE_MS;
    this.onHostAbort = () => {
      for (const target of this.targets.values()) {
        target.closed = true;
        if (target.timer) clearTimeout(target.timer);
        target.timer = null;
      }
      this.targets.clear();
    };
    if (this.host.signal.aborted) this.onHostAbort();
    else this.host.signal.addEventListener("abort", this.onHostAbort, { once: true });
  }

  private assertCallerAdmission(): void {
    this.host.signal.throwIfAborted();
    const authority = workerAdmission.getStore();
    if (authority?.host !== this.host) throw new Error("Worker diff requires a current admission");
    authority.assertAllowed();
  }

  private runWithReadAuthority<T>(fn: () => Promise<T>): Promise<T> {
    this.host.signal.throwIfAborted();
    return this.host.track(workerAdmission.run(this.readAuthority, fn));
  }

  async subscribe(
    compare: Compare,
    emit: (frame: DiffFrame) => Promise<void>,
  ): Promise<DiffSubscription> {
    this.assertCallerAdmission();
    if (!this.workspaceGit.diffAvailable) {
      throw new WorkerWorkspaceGitUnavailableError("Update the Worker image to view diffs");
    }
    return this.subscribeSpec(mapCompare(compare), (target, listener) => async (snapshot) => {
      const stopped = () => !listener.active || target.closed || this.host.signal.aborted;
      if (stopped()) return;
      await emit({
        opcode: DiffOpcode.Begin,
        slot: 0,
        revision: snapshot.revision,
        baseRevision: 0,
        ...snapshot.resolved,
        entries: snapshot.entries,
      });
      for await (const files of packBodies(snapshot.bodies, snapshot.revision)) {
        if (stopped()) return;
        await emit({ opcode: DiffOpcode.Bodies, slot: 0, revision: snapshot.revision, files });
        await setImmediate();
      }
      if (stopped()) return;
      await emit({
        opcode: DiffOpcode.End,
        slot: 0,
        revision: snapshot.revision,
        diffTooLarge: snapshot.diffTooLarge,
        omitted: snapshot.omitted,
        error: snapshot.error,
      });
    });
  }

  async getCheckoutDiff(
    cwd: string,
    compare: CheckoutDiffCompareInput,
  ): Promise<CheckoutDiffSnapshotPayload> {
    const subscription = await this.subscribeCheckoutDiff({ cwd, compare }, () => {});
    subscription.unsubscribe();
    return subscription.initial;
  }

  async subscribeCheckoutDiff(
    params: CheckoutDiffSubscriptionRequest,
    listener: (snapshot: CheckoutDiffSnapshotPayload) => void,
  ): Promise<CheckoutDiffSubscription> {
    const cwd = params.cwd;
    try {
      this.assertCallerAdmission();
      if (!this.workspaceGit.diffAvailable) {
        throw new WorkerWorkspaceGitUnavailableError("Update the Worker image to view diffs");
      }
      const spec: WorkerDiffSpec = {
        cwd: normalizeWorkerCwd(cwd),
        mode: params.compare.mode,
        ...(params.compare.mode !== "uncommitted" && params.compare.baseRef?.trim()
          ? { base: params.compare.baseRef.trim() }
          : {}),
        ignoreWhitespace: params.compare.ignoreWhitespace === true,
        highlight: true,
      };
      let resolveInitial!: (snapshot: CheckoutDiffSnapshotPayload) => void;
      const initial = new Promise<CheckoutDiffSnapshotPayload>((resolve) => {
        resolveInitial = resolve;
      });
      let delivered = false;
      let unsubscribed = false;
      let lastFingerprint = "";

      const subscription = this.subscribeSpec(spec, () => async (snapshot) => {
        if (params.signal?.aborted || this.host.signal.aborted || unsubscribed) return;
        const payload = snapshotToLegacyPayload(cwd, snapshot);
        const fingerprint = JSON.stringify(payload);
        if (fingerprint === lastFingerprint) return;
        lastFingerprint = fingerprint;
        if (delivered) listener(payload);
        else {
          delivered = true;
          resolveInitial(payload);
        }
      });
      const unsubscribe = () => {
        if (unsubscribed) return;
        unsubscribed = true;
        if (!delivered) {
          delivered = true;
          resolveInitial({
            cwd,
            files: [],
            error: toCheckoutError(new Error("Diff subscription cancelled")),
          });
        }
        params.signal?.removeEventListener("abort", unsubscribe);
        this.host.signal.removeEventListener("abort", unsubscribe);
        void subscription.release();
      };
      params.signal?.addEventListener("abort", unsubscribe, { once: true });
      this.host.signal.addEventListener("abort", unsubscribe, { once: true });
      if (params.signal?.aborted || this.host.signal.aborted) {
        unsubscribe();
        throw new Error("Diff subscription cancelled");
      }
      await subscription.start();
      if (!delivered) unsubscribe();
      return { initial: await initial, unsubscribe };
    } catch (error) {
      return { initial: { cwd, files: [], error: toLegacyCheckoutError(error) }, unsubscribe() {} };
    }
  }

  asCheckoutDiffSubscriber(): CheckoutDiffSubscriber {
    return {
      readCommitFile: async () => {
        throw new Error("Commit file diffs are not available on this Worker");
      },
      read: (params) => this.getCheckoutDiff(params.cwd, params.compare),
      subscribe: (params, listener) => this.subscribeCheckoutDiff(params, listener),
      scheduleRefreshForCwd: async (cwd) => {
        this.invalidateForCwd(cwd);
      },
    };
  }

  invalidateForCwd(rawCwd: string): void {
    if (this.host.signal.aborted || this.targets.size === 0) return;
    let normalizedCwd: string;
    try {
      normalizedCwd = normalizeWorkerCwd(rawCwd);
    } catch {
      return;
    }
    for (const target of this.targets.values()) {
      const root = target.worktreeRoot;
      const matches =
        target.spec.cwd === normalizedCwd ||
        (root !== null
          ? root === normalizedCwd ||
            within(root, normalizedCwd) ||
            (normalizedCwd !== "/workspace" && within(normalizedCwd, root))
          : normalizedCwd !== "/workspace" && within(normalizedCwd, target.spec.cwd));
      if (!matches || target.closed || target.listeners.size === 0) continue;
      if (target.timer) clearTimeout(target.timer);
      target.timer = setTimeout(() => {
        target.timer = null;
        if (target.closed || target.listeners.size === 0 || this.host.signal.aborted) return;
        target.dirty = true;
        void this.refresh(target);
      }, this.debounceMs);
      target.timer.unref?.();
    }
  }

  private subscribeSpec(
    spec: WorkerDiffSpec,
    createDeliver: (
      target: WorkerDiffTarget,
      listener: WorkerDiffListener,
    ) => (snapshot: CommittedSnapshot) => Promise<void>,
  ): DiffSubscription {
    const key = JSON.stringify([
      spec.cwd,
      spec.mode,
      spec.base ?? "",
      spec.ignoreWhitespace,
      spec.highlight,
    ]);
    let target = this.targets.get(key);
    if (!target) {
      target = {
        spec,
        worktreeRoot: null,
        listeners: new Set(),
        revision: 0,
        committed: null,
        refresh: null,
        dirty: false,
        closed: false,
        timer: null,
      };
      this.targets.set(key, target);
    }
    const current = target;
    const listener: WorkerDiffListener = {
      deliver: async () => {},
      active: false,
      delivery: Promise.resolve(),
    };
    listener.deliver = createDeliver(current, listener);
    current.listeners.add(listener);
    let released = false;
    return {
      start: async () => {
        while (current.refresh) await current.refresh;
        if (current.closed || released || this.host.signal.aborted) return;
        listener.active = true;
        if (!current.committed) await this.refresh(current);
        else {
          const replay = listener.delivery.then(() => listener.deliver(current.committed!));
          listener.delivery = replay.catch(() => {});
          await replay;
        }
      },
      release: async () => {
        if (released) return;
        released = true;
        listener.active = false;
        current.listeners.delete(listener);
        if (current.listeners.size > 0) return;
        current.closed = true;
        if (current.timer) clearTimeout(current.timer);
        current.timer = null;
        this.targets.delete(key);
        await current.refresh;
      },
    };
  }

  private refresh(target: WorkerDiffTarget): Promise<void> {
    if (target.refresh || target.closed || this.host.signal.aborted) {
      return target.refresh ?? Promise.resolve();
    }
    const running = this.run(target).finally(() => {
      target.refresh = null;
      this.activeRefreshes.delete(running);
    });
    this.activeRefreshes.add(running);
    target.refresh = running;
    return running;
  }

  private async loadPatchBatch(
    spec: WorkerDiffSpec,
    batch: TrackedMetaEntry[],
    rawPatches: Map<string, string>,
    omittedPaths: Set<string>,
  ): Promise<void> {
    if (batch.length === 0 || this.host.signal.aborted) return;
    const paths = [
      ...new Set(batch.flatMap((file) => (file.oldPath ? [file.oldPath, file.path] : [file.path]))),
    ];
    try {
      const { patch } = await this.runWithReadAuthority(() =>
        this.workspaceGit.diffPatch(spec.cwd, {
          mode: spec.mode,
          ...(spec.base !== undefined ? { base: spec.base } : {}),
          ...(spec.ignoreWhitespace ? { ignoreWhitespace: true } : {}),
          paths,
        }),
      );
      for (const section of patch.split(/(?=^diff --git )/m).filter(Boolean)) {
        const hunkStart = section.indexOf("\n@@ ");
        const parsedPath = parseDiff(hunkStart < 0 ? section : section.slice(0, hunkStart))[0]
          ?.path;
        const targetPath = parsedPath ?? (batch.length === 1 ? batch[0].path : undefined);
        if (targetPath) rawPatches.set(targetPath, (rawPatches.get(targetPath) ?? "") + section);
      }
    } catch (error) {
      if (error instanceof WorkerWorkspaceReadError && error.status === 413) {
        if (batch.length === 1) {
          omittedPaths.add(batch[0].path);
          return;
        }
        const mid = Math.ceil(batch.length / 2);
        await this.loadPatchBatch(spec, batch.slice(0, mid), rawPatches, omittedPaths);
        await this.loadPatchBatch(spec, batch.slice(mid), rawPatches, omittedPaths);
        return;
      }
      throw error;
    }
  }

  private async computeSnapshot(
    target: WorkerDiffTarget,
  ): Promise<Omit<CommittedSnapshot, "revision">> {
    const meta = await this.runWithReadAuthority(() =>
      this.workspaceGit.diffMeta(target.spec.cwd, {
        mode: target.spec.mode,
        ...(target.spec.base !== undefined ? { base: target.spec.base } : {}),
        ...(target.spec.ignoreWhitespace ? { ignoreWhitespace: true } : {}),
      }),
    );
    if (!meta.isGit) throw new DiffReadError("NOT_GIT_REPO", "Not a git repository");
    target.worktreeRoot = meta.worktreeRoot;

    const tracked = parseTrackedMeta(meta.diffMeta.raw, meta.diffMeta.numstat);
    const trackedPaths = new Set(tracked.map((file) => file.path));
    const omittedPaths = new Set<string>();
    const rawPatches = new Map<string, string>();
    const bodyByPath = new Map<string, DiffBody>();
    let totalBytes = 0;

    // Prioritize smaller tracked text files so one huge file does not starve normal files.
    const trackedText = tracked
      .filter((file) => file.content === "text")
      .sort((a, b) => a.additions + a.deletions - (b.additions + b.deletions));

    let cursor = 0;
    while (cursor < trackedText.length) {
      if (target.closed || this.host.signal.aborted) break;
      const batch: TrackedMetaEntry[] = [];
      let batchPaths = 0;
      let batchPathBytes = 0;
      while (cursor < trackedText.length && batch.length < PATCH_BATCH_FILES) {
        const file = trackedText[cursor];
        const entryPaths = file.oldPath ? 2 : 1;
        const entryBytes =
          Buffer.byteLength(JSON.stringify(file.path)) +
          (file.oldPath ? Buffer.byteLength(JSON.stringify(file.oldPath)) + 1 : 0) +
          1;
        if (
          batch.length > 0 &&
          (batchPaths + entryPaths > PATCH_BATCH_MAX_PATHS ||
            batchPathBytes + entryBytes > PATCH_BATCH_MAX_PATH_BYTES)
        ) {
          break;
        }
        batch.push(file);
        batchPaths += entryPaths;
        batchPathBytes += entryBytes;
        cursor += 1;
      }
      if (totalBytes >= TOTAL_DIFF_MAX_BYTES) {
        for (const file of batch) omittedPaths.add(file.path);
        continue;
      }
      await this.loadPatchBatch(target.spec, batch, rawPatches, omittedPaths);
      for (const file of batch) {
        if (target.closed || this.host.signal.aborted) break;
        if (omittedPaths.has(file.path)) continue;
        const rawPatch = rawPatches.get(file.path) ?? "";
        const bytes = Buffer.byteLength(rawPatch);
        if (bytes > PER_FILE_MAX_BYTES || totalBytes + bytes > TOTAL_DIFF_MAX_BYTES) {
          omittedPaths.add(file.path);
          continue;
        }
        totalBytes += bytes;
        const sections = rawPatch ? parseDiff(rawPatch) : [];
        const matching = sections.filter((section) => section.path === file.path);
        const hunks = (matching.length > 0 ? matching : sections).flatMap((s) => s.hunks);
        bodyByPath.set(
          file.path,
          await formatHunksToBody(file, hunks, target.spec.highlight, this.host.signal),
        );
      }
    }

    const entries: DiffEntry[] = tracked.map((file) => ({
      ...file,
      body: file.content === "text" && !omittedPaths.has(file.path),
    }));

    const untrackedAll = meta.diffMeta.untracked.filter((path) => path && !trackedPaths.has(path));
    const hitUntrackedCap = untrackedAll.length > MAX_UNTRACKED_FILES;
    for (const path of untrackedAll.slice(0, MAX_UNTRACKED_FILES)) {
      if (target.closed || this.host.signal.aborted) break;
      const read =
        totalBytes >= TOTAL_DIFF_MAX_BYTES
          ? ("too_large" as const)
          : await this.runWithReadAuthority(() =>
              this.workspaceGit.readUntrackedFile(meta.worktreeRoot, path, PER_FILE_MAX_BYTES),
            );
      if (read === null) continue;
      if (read !== "too_large" && read.subarray(0, BINARY_PROBE_BYTES).includes(0)) {
        entries.push(untrackedPlaceholder(path, "binary"));
        continue;
      }
      if (read === "too_large" || totalBytes + read.byteLength > TOTAL_DIFF_MAX_BYTES) {
        omittedPaths.add(path);
        entries.push(untrackedPlaceholder(path, "text"));
        continue;
      }
      totalBytes += read.byteLength;
      const text = textDecoder.decode(read);
      const lines =
        text.length === 0 ? [] : (text.endsWith("\n") ? text.slice(0, -1) : text).split("\n");
      const rawHunks: DiffHunk[] = lines.length
        ? [
            {
              oldStart: 0,
              oldCount: 0,
              newStart: 1,
              newCount: lines.length,
              lines: [
                { type: "header", content: `@@ -0,0 +1,${lines.length} @@` },
                ...lines.map((content) => ({ type: "add" as const, content })),
              ],
            },
          ]
        : [];
      const entry: DiffEntry = {
        path,
        oldPath: null,
        change: "added",
        content: "text",
        additions: lines.length,
        deletions: 0,
        body: true,
      };
      entries.push(entry);
      bodyByPath.set(
        path,
        await formatHunksToBody(entry, rawHunks, target.spec.highlight, this.host.signal),
      );
    }

    entries.sort((a, b) => a.path.localeCompare(b.path));
    const omitted = [...omittedPaths].sort((a, b) => a.localeCompare(b));
    const bodies = entries.flatMap((entry) =>
      entry.body ? [bodyByPath.get(entry.path)!].filter(Boolean) : [],
    );
    const resolved = {
      baseSha: meta.diffMeta.baseSha,
      headSha: meta.diffMeta.headSha,
      mergeBaseSha: meta.diffMeta.mergeBaseSha,
    };
    const diffTooLarge = hitUntrackedCap || omitted.length > 0;
    const fingerprint = createHash("sha256")
      .update(JSON.stringify({ resolved, entries, bodies, omitted, diffTooLarge }))
      .digest("hex");
    return { resolved, entries, bodies, omitted, diffTooLarge, error: null, fingerprint };
  }

  private async run(target: WorkerDiffTarget): Promise<void> {
    do {
      target.dirty = false;
      if (target.closed || this.host.signal.aborted) return;
      let snapshot: CommittedSnapshot;
      try {
        const next = await this.computeSnapshot(target);
        if (target.closed || this.host.signal.aborted) return;
        if (target.committed?.error === null && target.committed.fingerprint === next.fingerprint)
          continue;
        snapshot = { revision: ++target.revision, ...next };
      } catch (error) {
        if (target.closed || this.host.signal.aborted) return;
        this.logger?.debug({ err: error, cwd: target.spec.cwd }, "Worker diff refresh failed");
        snapshot = {
          revision: ++target.revision,
          resolved: { baseSha: "", headSha: "", mergeBaseSha: "" },
          entries: [],
          bodies: [],
          omitted: [],
          diffTooLarge: false,
          error: toDiffError(error),
          fingerprint: "",
        };
      }
      await Promise.all(
        [...target.listeners]
          .filter((listener) => listener.active)
          .map((listener) => {
            const sent = listener.delivery.then(() => listener.deliver(snapshot));
            listener.delivery = sent.catch(() => {});
            return sent;
          }),
      );
      if (target.closed || this.host.signal.aborted) return;
      target.committed = snapshot;
    } while (target.dirty && !target.closed && !this.host.signal.aborted);
  }

  async close(): Promise<void> {
    this.host.signal.removeEventListener("abort", this.onHostAbort);
    const pending = new Set<Promise<void>>(this.activeRefreshes);
    for (const target of this.targets.values()) {
      target.closed = true;
      if (target.timer) clearTimeout(target.timer);
      target.timer = null;
      if (target.refresh) pending.add(target.refresh);
    }
    this.targets.clear();
    await Promise.allSettled(pending);
  }
}
