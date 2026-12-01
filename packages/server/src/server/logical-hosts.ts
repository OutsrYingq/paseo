import { join } from "node:path";
import type { Logger } from "pino";
import { z } from "zod";
import type { MutableDaemonConfigPatch } from "@getpaseo/protocol/messages";
import { AgentStorage, type StoredAgentRecord } from "./agent/agent-storage.js";
import type { UpdateAgentResult } from "./agent/lifecycle-command.js";
import { ProviderOverrideSchema } from "./agent/provider-launch-config.js";
import { hashDaemonPassword } from "./auth.js";
import { DaemonConfigStore } from "./daemon-config-store.js";
import { DirectorySyncService } from "./directory-sync/index.js";
import { loadPersistedConfig } from "./persisted-config.js";
import { applyRecordPatch } from "./record-patch.js";
import { resolveStoredAgentUpdatedAt } from "./persistence-hooks.js";
import { FileBackedProjectRegistry, FileBackedWorkspaceRegistry } from "./workspace-registry.js";

const HostEntriesSchema = z
  .array(
    z.strictObject({
      host: z.string().regex(/^[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?(?::[0-9]{1,5})?$/),
      serverId: z.string().min(1).regex(/^\S+$/),
      scope: z.string().regex(/^[a-z0-9][a-z0-9-]{0,62}$/),
      hostname: z.string().trim().min(1),
      passwordEnv: z.string().regex(/^[A-Z_][A-Z0-9_]*$/),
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
  const passwords = new Set<string>();
  return parsed.data.map(({ host, scope, serverId, hostname, passwordEnv }) => {
    const password = env[passwordEnv]?.trim();
    // Bcrypt authenticates at most 72 bytes. A longer value could coincide with another host's.
    if (!password || Buffer.byteLength(password) > 72 || passwords.has(password)) {
      throw new Error(`Missing, duplicate or invalid logical Host credential: ${passwordEnv}`);
    }
    passwords.add(password);
    return { host, scope, serverId, hostname, passwordHash: hashDaemonPassword(password) };
  });
}

const LogicalProviderSchema = ProviderOverrideSchema.omit({ command: true, env: true });

export class LogicalHost {
  readonly home: string;
  readonly configStore: DaemonConfigStore;
  readonly agents: AgentStorage;
  readonly projects: FileBackedProjectRegistry;
  readonly workspaces: FileBackedWorkspaceRegistry;
  readonly directorySync = new DirectorySyncService();
  private readonly agentListeners = new Set<(record: StoredAgentRecord) => void>();

  constructor(
    readonly identity: LogicalHostConfig,
    home: string,
    logger: Logger,
  ) {
    this.home = join(home, "logical-hosts", `host-${identity.scope}`);
    const persisted = loadPersistedConfig(this.home, logger);
    const providers = Object.fromEntries(
      Object.entries(persisted.agents?.providers ?? {}).map(([id, provider]) => [
        id,
        LogicalProviderSchema.parse(provider),
      ]),
    );
    this.configStore = new DaemonConfigStore(
      this.home,
      {
        relay: { enabled: false },
        mcp: { enabled: false, injectIntoAgents: false },
        usage: { enabled: false },
        browserTools: { enabled: false },
        metadataGeneration: { providers: [] },
        autoArchiveAfterMerge: false,
        enableTerminalAgentHooks: false,
        appendSystemPrompt: "",
        providers,
        agentProfiles: persisted.daemon?.agentProfiles ?? [],
      },
      logger,
      { startupPersisted: persisted, relayEnabledMutable: false },
    );
    this.agents = new AgentStorage(join(this.home, "agents"), logger);
    this.projects = new FileBackedProjectRegistry(
      join(this.home, "projects", "projects.json"),
      logger,
    );
    this.workspaces = new FileBackedWorkspaceRegistry(
      join(this.home, "projects", "workspaces.json"),
      logger,
    );
  }

  patchConfig(patch: MutableDaemonConfigPatch) {
    const { agentProfiles, providers, removeProviders, ...unsupported } = patch;
    if (Object.keys(unsupported).length > 0) {
      throw new Error(
        "Only agent profiles and provider settings are configurable on a logical Host",
      );
    }
    return this.configStore.patch({
      agentProfiles,
      removeProviders,
      providers:
        providers &&
        Object.fromEntries(
          Object.entries(providers).map(([id, provider]) => [
            id,
            LogicalProviderSchema.strict().parse(provider),
          ]),
        ),
    });
  }

  onAgentChange(listener: (record: StoredAgentRecord) => void): () => void {
    this.agentListeners.add(listener);
    return () => {
      this.agentListeners.delete(listener);
    };
  }

  async updateAgent(
    id: string,
    name?: string,
    labels?: Record<string, string>,
  ): Promise<UpdateAgentResult> {
    const title = name?.trim();
    const labelPatch = labels && Object.keys(labels).length > 0 ? labels : undefined;
    if (!title && !labelPatch) {
      return { accepted: false, error: "Nothing to update (provide name and/or labels)" };
    }
    const record = await this.agents.update(id, (current) => ({
      ...current,
      ...(title ? { title } : {}),
      ...(labelPatch ? { labels: applyRecordPatch(current.labels, labelPatch) } : {}),
      updatedAt: new Date(
        Math.max(Date.now(), (Date.parse(resolveStoredAgentUpdatedAt(current)) || 0) + 1),
      ).toISOString(),
    }));
    if (!record) return { accepted: false, error: "Agent not found" };
    for (const listener of this.agentListeners) listener(record);
    return { accepted: true, error: null };
  }
}
