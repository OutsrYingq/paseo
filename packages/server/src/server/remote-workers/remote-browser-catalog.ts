import { z } from "zod";
import { isPaseoToolEnabled } from "../agent/paseo-tool-policy.js";
import { PaseoToolInputError, type PaseoToolCatalogFactory, type PaseoToolDefinition } from "../agent/tools/types.js";
import { visitRemoteBrowserTools } from "./remote-browser-tools.js";
import type { RemoteBrowserResult } from "./remote-browser-protocol.js";
import type { ProviderPaseoToolsPolicy } from "@getpaseo/protocol/provider-config";

interface BrowserPolicy {
  enabled: boolean;
  providerPolicy?: ProviderPaseoToolsPolicy;
}

export function createBrowserToolCatalogFactory(options: {
  readPolicy(): Promise<BrowserPolicy>;
  execute(agentId: string, tool: string, input: unknown): Promise<RemoteBrowserResult>;
  orchestration?: PaseoToolCatalogFactory;
  voice: {
    canSpeak(agentId: string): boolean;
    speak(agentId: string, text: string, signal?: AbortSignal): Promise<void>;
  };
}): PaseoToolCatalogFactory {
  return async (runtime) => {
    const { callerAgentId } = runtime;
    const tools = new Map<string, PaseoToolDefinition>();
    if (callerAgentId) {
      if (options.voice.canSpeak(callerAgentId)) {
        const inputSchema = z.object({ text: z.string().trim().min(1).max(4000) });
        tools.set("speak", {
          name: "speak",
          title: "Speak",
          description: "Speak text to the user via daemon-managed voice output. Blocks until playback completes.",
          inputSchema,
          async handler(input, context) {
            await options.voice.speak(callerAgentId, inputSchema.parse(input).text, context.signal);
            return { content: [], structuredContent: { ok: true } };
          },
        });
      }
      const policy = await options.readPolicy();
      if (policy.enabled) {
        visitRemoteBrowserTools((name, config) => {
          if (!isPaseoToolEnabled(policy.providerPolicy, name)) return;
          tools.set(name, {
            ...config,
            name,
            description: config.description ?? name,
            async handler(input) {
              const policy = await options.readPolicy();
              if (!policy.enabled || !isPaseoToolEnabled(policy.providerPolicy, name)) {
                throw new PaseoToolInputError("Browser tool disabled for this provider");
              }
              const result = await options.execute(callerAgentId, name, input);
              if (!result.ok) throw new PaseoToolInputError(result.error);
              return result.value;
            },
          });
        });
      }
    }
    const orchestration = await options.orchestration?.(runtime);
    for (const [name, tool] of orchestration?.tools ?? []) tools.set(name, tool);
    return {
      tools,
      getTool: (name) => tools.get(name),
      async executeTool(name, input, context = {}) {
        const tool = tools.get(name);
        if (!tool) throw new PaseoToolInputError(`Unknown browser tool: ${name}`);
        return tool.handler(input, context);
      },
    };
  };
}
