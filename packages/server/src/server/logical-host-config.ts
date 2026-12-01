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

const HostEntriesSchema = z
  .array(
    z.strictObject({
      host: z.string().regex(/^[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?(?::[0-9]{1,5})?$/),
      serverId: z.string().min(1).regex(/^\S+$/),
      scope: z.string().regex(/^[a-z0-9][a-z0-9-]{0,62}$/),
      hostname: z.string().trim().min(1),
      passwordEnv: z.string().regex(/^[A-Z_][A-Z0-9_]*$/),
      workerBridge: WorkerBridgeSchema.optional(),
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
  const passwords = new Set<string>();
  const hosts: LogicalHostConfig[] = [];
  for (const { host, scope, serverId, hostname, passwordEnv, workerBridge } of parsed.data) {
    const password = env[passwordEnv]?.trim();
    // Bcrypt authenticates at most 72 bytes. A longer value could coincide with another host's.
    if (!password || Buffer.byteLength(password) > 72 || passwords.has(password)) {
      throw new Error(`Missing, duplicate or invalid logical Host credential: ${passwordEnv}`);
    }
    passwords.add(password);
    hosts.push({
      host,
      scope,
      serverId,
      hostname,
      passwordHash: hashDaemonPassword(password),
      workerBridge,
    });
  }
  return hosts;
}
