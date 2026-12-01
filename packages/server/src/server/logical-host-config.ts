import { constants } from "node:fs";
import { open } from "node:fs/promises";
import { isAbsolute, resolve } from "node:path";
import { z } from "zod";
import { hashDaemonPassword } from "./auth.js";

const WorkerBridgeSchema = z.strictObject({
  url: z
    .string()
    .url()
    .regex(/^wss:\/\/[^/?#@\\\s]+\/v1\/process$/),
  podUid: z.string().regex(/^[a-z0-9-]+$/),
  tlsServerName: z.string().regex(/^[A-Za-z0-9.:-]+$/),
  workerCaFile: z.string().min(1),
  clientCertFile: z.string().min(1),
  clientKeyFile: z.string().min(1),
});

export type WorkerBridgeTarget = Readonly<z.infer<typeof WorkerBridgeSchema>>;

const WorkerBridgeTargetFileSchema = z.strictObject({ target: WorkerBridgeSchema.nullable() });
const MAX_TARGET_FILE_BYTES = 32 * 1024;

export async function readWorkerBridgeTarget(file: string): Promise<WorkerBridgeTarget> {
  let text: string;
  try {
    // Read one inode even if the publisher replaces the path during this launch.
    const handle = await open(file, constants.O_RDONLY | (constants.O_NONBLOCK ?? 0));
    try {
      const stat = await handle.stat();
      if (!stat.isFile() || stat.size > MAX_TARGET_FILE_BYTES) throw new Error();
      const bytes = Buffer.allocUnsafe(stat.size);
      for (let offset = 0; offset < bytes.length; ) {
        const { bytesRead: count } = await handle.read(bytes, offset, bytes.length - offset, null);
        if (count === 0) throw new Error();
        offset += count;
      }
      text = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
    } finally {
      await handle.close();
    }
  } catch {
    throw new Error(
      "Worker bridge target unavailable: cannot read target file (expected a regular file up to 32 KiB)",
    );
  }

  let input: unknown;
  try {
    input = JSON.parse(text);
  } catch {
    throw new Error("Worker bridge target unavailable: malformed target file JSON");
  }
  const parsed = WorkerBridgeTargetFileSchema.safeParse(input);
  if (!parsed.success) throw new Error("Worker bridge target unavailable: invalid target file");
  if (parsed.data.target === null) throw new Error("Worker bridge target unavailable: no target");
  return parsed.data.target;
}

const HostEntriesSchema = z
  .array(
    z.strictObject({
      host: z.string().regex(/^[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?(?::[0-9]{1,5})?$/),
      serverId: z.string().min(1).regex(/^\S+$/),
      scope: z.string().regex(/^[a-z0-9][a-z0-9-]{0,62}$/),
      hostname: z.string().trim().min(1),
      passwordEnv: z.string().regex(/^[A-Z_][A-Z0-9_]*$/),
      workerBridge: WorkerBridgeSchema.optional(),
      workerBridgeTargetFile: z.string().refine(isAbsolute).optional(),
    }),
  )
  .min(1);

type HostEntry = z.infer<typeof HostEntriesSchema>[number];
export type LogicalHostConfig = Readonly<Omit<HostEntry, "passwordEnv"> & { passwordHash: string }>;

export function resolveLogicalHostConfigs(env: NodeJS.ProcessEnv): LogicalHostConfig[] | undefined {
  const raw = env.PASEO_LOGICAL_HOSTS;
  if (raw === undefined) return undefined;
  let input: unknown;
  try {
    input = JSON.parse(raw);
  } catch {
    throw new Error("PASEO_LOGICAL_HOSTS must be a JSON array");
  }
  const parsed = HostEntriesSchema.safeParse(input);
  if (!parsed.success) throw new Error("Invalid PASEO_LOGICAL_HOSTS entry");
  for (const key of ["scope", "host", "serverId"] as const) {
    if (new Set(parsed.data.map((entry) => entry[key])).size !== parsed.data.length) {
      throw new Error(`PASEO_LOGICAL_HOSTS requires unique ${key} values`);
    }
  }
  const workers = parsed.data.flatMap((entry) => (entry.workerBridge ? [entry.workerBridge] : []));
  if (
    new Set(workers.map((worker) => worker.podUid)).size !== workers.length ||
    new Set(workers.map((worker) => new URL(worker.url).href)).size !== workers.length
  ) {
    throw new Error("PASEO_LOGICAL_HOSTS requires distinct Worker bridge bindings");
  }
  const targetFiles = new Set<string>();
  for (const { workerBridge, workerBridgeTargetFile } of parsed.data) {
    if (workerBridgeTargetFile === undefined) continue;
    if (!workerBridge) {
      throw new Error("PASEO_LOGICAL_HOSTS workerBridgeTargetFile requires workerBridge");
    }
    const path = resolve(workerBridgeTargetFile);
    const key = process.platform === "win32" ? path.toLowerCase() : path;
    if (targetFiles.has(key)) {
      throw new Error("PASEO_LOGICAL_HOSTS requires distinct Worker bridge target files");
    }
    targetFiles.add(key);
  }
  const passwords = new Set<string>();
  const hosts: LogicalHostConfig[] = [];
  for (const { passwordEnv, ...entry } of parsed.data) {
    const password = env[passwordEnv]?.trim();
    // Bcrypt authenticates at most 72 bytes. A longer value could coincide with another host's.
    if (!password || Buffer.byteLength(password) > 72 || passwords.has(password)) {
      throw new Error(`Missing, duplicate or invalid logical Host credential: ${passwordEnv}`);
    }
    passwords.add(password);
    hosts.push({
      ...entry,
      passwordHash: hashDaemonPassword(password),
    });
  }
  return hosts;
}
