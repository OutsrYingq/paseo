import type { PaseoToolCatalog } from "../agent/tools/types.js";

/** Worker runtimes receive stock instructions through their native prompt fields. */
export function workerOrchestrationInstructions(
  catalog: PaseoToolCatalog | undefined,
): string | undefined {
  const create = catalog?.getTool("create_agent");
  const result = catalog?.getTool("get_agent_result");
  if (!create && !result) return undefined;
  return [
    "Paseo Worker orchestration",
    create &&
      "Use create_agent for one independent task in this workspace. The child uses your provider and approval settings. Give it a precise task and ask for a concise final result.",
    result &&
      "Use get_agent_result with the returned child ID when you need its result. If it is still running, continue other work instead of polling. If it needs approval, leave the decision to the user.",
  ]
    .filter(Boolean)
    .join("\n\n");
}
